"""FastAPI backend and 15-minute scheduler for Sentinel PK (Phase 3 Incident Desk)."""

from __future__ import annotations

import hmac
import json
import logging
import os
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from apscheduler.schedulers.background import BackgroundScheduler
from dotenv import load_dotenv
from fastapi import FastAPI, Header, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from agents import (
    cleanup_outside_pakistan,
    filter_incidents_by_radius,
    haversine_km,
    process_incidents_pipeline,
    search_pakistan_place,
    sync_usgs_earthquakes,
)
from db import (
    DEFAULT_DB_PATH,
    get_active_events,
    get_incidents,
    get_last_successful_check_utc,
    get_latest_points_with_status,
    get_recent_activity,
    get_source_health,
    init_db,
    log_agent_activity,
    save_observations,
    upsert_points,
)
from fetch_weather import fetch_weather_for_coords, fetch_weather_for_points, load_watch_points
from news import fetch_recent_news, fetch_usgs_earthquakes, load_replay_articles
from rules import classify_point, load_profiles

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("sentinel_pk")

BASE_DIR = Path(__file__).resolve().parent
WATCH_POINTS_CSV = BASE_DIR / "data" / "watch_points.csv"
STATIC_DIR = BASE_DIR / "static"
REFRESH_INTERVAL_MINUTES = 15
MAX_ARTICLES_PER_CYCLE = 40

_last_refresh_utc: str | None = None
_last_refresh_error: str | None = None
_is_updating: bool = False
_last_trigger_monotonic: float = 0.0
_MIN_CYCLE_INTERVAL_SECONDS: float = 30.0
_refresh_lock = threading.Lock()


def refresh_news_and_agents(db_path: Path = DEFAULT_DB_PATH) -> dict[str, Any]:
    """Fetch USGS quakes + 24h RSS news (and replay if REPLAY=1) and run batch pipeline."""
    quakes = fetch_usgs_earthquakes(db_path=db_path)
    usgs_saved = sync_usgs_earthquakes(quakes, db_path=db_path)

    replay_enabled = os.getenv("REPLAY", "0").strip() == "1"
    articles: list[dict[str, Any]] = []
    if replay_enabled:
        replay_items = load_replay_articles(max_articles=4, db_path=db_path)
        articles.extend(replay_items)
        if replay_items:
            log_agent_activity(
                "NewsFetcher",
                "REPLAY=1 mode active",
                f"loaded {len(replay_items)} real past article(s)",
                db_path=db_path,
            )

    live_articles, feed_status = fetch_recent_news(
        max_articles=MAX_ARTICLES_PER_CYCLE,
        hours=24,
        db_path=db_path,
    )
    ok_feeds = [name for name, st in feed_status.items() if st.startswith("ok")]
    log_agent_activity(
        "NewsFetcher",
        f"Polled {len(feed_status)} RSS feeds ({', '.join(ok_feeds) or 'none ok'})",
        f"{len(live_articles)} new 24h article(s)",
        db_path=db_path,
    )

    combined = (articles + live_articles)[:MAX_ARTICLES_PER_CYCLE]
    stats = process_incidents_pipeline(combined, db_path=db_path)
    stats["usgs_saved"] = usgs_saved
    stats["feeds"] = feed_status
    return stats


def refresh_all_points(
    csv_path: Path = WATCH_POINTS_CSV,
    db_path: Path = DEFAULT_DB_PATH,
) -> dict[str, Any]:
    """Fetch live weather + run USGS/RSS/Gemini incident pipeline (non-overlapping)."""
    global _last_refresh_utc, _last_refresh_error, _is_updating
    if not _refresh_lock.acquire(blocking=False):
        return {"skipped": True, "reason": "refresh already in progress", "last_updated": _last_refresh_utc}
    _is_updating = True
    try:
        points = load_watch_points(csv_path)
        upsert_points(points, db_path=db_path)

        config = load_profiles()
        observations = fetch_weather_for_points(points)
        now = datetime.now(timezone.utc)

        rows_to_save: list[dict[str, Any]] = []
        counts = {"green": 0, "amber": 0, "red": 0, "grey": 0}

        for point in points:
            obs = observations.get(point["id"])
            result = classify_point(point, obs, config, now=now)
            counts[result["colour"]] = counts.get(result["colour"], 0) + 1
            if obs:
                rows_to_save.append(
                    {
                        "point_id": point["id"],
                        "observed_at": obs.get("observed_at"),
                        "fetched_at": obs["fetched_at"],
                        "temperature_c": obs.get("temperature_c"),
                        "humidity_pct": obs.get("humidity_pct"),
                        "precipitation_mm": obs.get("precipitation_mm"),
                        "visibility_m": obs.get("visibility_m"),
                        "wind_kmh": obs.get("wind_kmh"),
                        "pm2_5": obs.get("pm2_5"),
                        "source": result["source"],
                        "colour": result["colour"],
                        "reason": result["reason"],
                        "checked_at": result["checked_at"],
                    }
                )

        save_observations(rows_to_save, db_path=db_path)

        agent_stats: dict[str, Any] = {}
        try:
            agent_stats = refresh_news_and_agents(db_path=db_path)
        except Exception as exc:
            logger.warning("Incident cycle failed: %s", exc)
            agent_stats = {"error": str(exc)}

        _last_refresh_utc = now.replace(microsecond=0).isoformat()
        _last_refresh_error = None
        logger.info("Refreshed %d/%d points; agent_stats=%s", len(rows_to_save), len(points), agent_stats)
        return {
            "updated": len(rows_to_save),
            "total": len(points),
            "counts": counts,
            "agents": agent_stats,
            "last_updated": _last_refresh_utc,
            "error": None,
        }
    except Exception as exc:
        _last_refresh_error = str(exc)
        logger.error("Refresh cycle failed with error: %s", exc)
        return {
            "updated": 0,
            "total": 0,
            "counts": {"green": 0, "amber": 0, "red": 0, "grey": 0},
            "agents": {},
            "last_updated": _last_refresh_utc,
            "error": str(exc),
        }
    finally:
        _is_updating = False
        _refresh_lock.release()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    cleanup_outside_pakistan()
    points = load_watch_points(WATCH_POINTS_CSV)
    upsert_points(points)

    is_serverless = os.getenv("VERCEL") == "1" or os.getenv("DISABLE_SCHEDULER", "0").strip() == "1"
    if is_serverless:
        yield
        return

    threading.Thread(target=refresh_all_points, daemon=True).start()

    scheduler = BackgroundScheduler(timezone="UTC")
    scheduler.add_job(
        refresh_all_points,
        "interval",
        minutes=REFRESH_INTERVAL_MINUTES,
        id="weather_and_agents_refresh",
        replace_existing=True,
    )

    if os.getenv("REPLAY", "0").strip() == "1":
        def _retry_pending_replay():
            pending = load_replay_articles(max_articles=4)
            if not pending:
                job = scheduler.get_job("replay_retry")
                if job:
                    job.remove()
                return
            with _refresh_lock:
                refresh_news_and_agents()

        scheduler.add_job(
            _retry_pending_replay,
            "interval",
            minutes=5,
            id="replay_retry",
            replace_existing=True,
        )

    scheduler.start()
    try:
        yield
    finally:
        scheduler.shutdown(wait=False)


app = FastAPI(title="Sentinel PK", version="0.3.0", lifespan=lifespan)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
def index():
    """Serve the OSIRIS-style map HUD."""
    index_file = STATIC_DIR / "index.html"
    if not index_file.exists():
        return JSONResponse({"detail": "Frontend not yet built."}, status_code=404)
    return FileResponse(index_file)


@app.get("/healthz")
def healthz():
    """Lightweight liveness check for Render and container orchestrators."""
    return {"status": "ok"}


@app.get("/api/health")
def health():
    last_checked = _last_refresh_utc or get_last_successful_check_utc()
    return {
        "status": "ok",
        "last_updated": last_checked,
        "is_updating": _is_updating,
        "last_error": _last_refresh_error,
        "replay_mode": os.getenv("REPLAY", "0").strip() == "1",
    }


@app.post("/api/cycle")
def trigger_cycle(x_cron_secret: str | None = Header(default=None, alias="X-Cron-Secret")):
    """Trigger one background cycle when X-Cron-Secret matches CRON_SECRET (rate-limited)."""
    global _last_trigger_monotonic
    expected = os.getenv("CRON_SECRET", "").strip()
    if not expected or not x_cron_secret or not hmac.compare_digest(x_cron_secret, expected):
        return JSONResponse({"detail": "Unauthorized"}, status_code=401)

    import time
    now_m = time.monotonic()
    if now_m - _last_trigger_monotonic < _MIN_CYCLE_INTERVAL_SECONDS:
        return JSONResponse({"status": "rate_limited", "detail": "Cycle request rate limited (30s cooldown)"}, status_code=429)

    if _refresh_lock.locked():
        return JSONResponse({"status": "accepted", "detail": "Cycle already running"}, status_code=202)

    _last_trigger_monotonic = now_m
    threading.Thread(target=refresh_all_points, daemon=True).start()
    return JSONResponse({"status": "accepted", "detail": "Cycle started in background"}, status_code=202)


@app.post("/api/refresh")
def trigger_refresh():
    """Manually trigger an immediate weather + incident refresh cycle (rate-limited)."""
    global _last_trigger_monotonic
    import time
    now_m = time.monotonic()
    if now_m - _last_trigger_monotonic < _MIN_CYCLE_INTERVAL_SECONDS:
        return JSONResponse({"status": "rate_limited", "detail": "Refresh rate limited. Please wait 30 seconds."}, status_code=429)

    _last_trigger_monotonic = now_m
    return refresh_all_points()


@app.get("/api/events")
def api_events():
    """Return legacy Phase 2 events."""
    return {"events": get_active_events()}


@app.get("/api/incidents")
def api_incidents(replay: bool = Query(default=False), hours: int = Query(default=24, ge=1, le=168)):
    """Return active map incidents + national ticker items + top 15 Today's Headlines."""
    rows = get_incidents(include_replay=replay, hours=hours)
    map_items: list[dict[str, Any]] = []
    national_items: list[dict[str, Any]] = []
    sev_counts = {"critical": 0, "serious": 0, "notable": 0, "info": 0}

    for r in rows:
        r["sources"] = json.loads(r.pop("sources_json", "[]"))
        sev_counts[r["severity"]] = sev_counts.get(r["severity"], 0) + 1
        prec = r.get("location_precision") or ("unknown" if r.get("national") else "city")
        r["location_precision"] = prec
        if prec in ("province", "unknown") or r.get("national") or r.get("lat") is None or r.get("lon") is None:
            r["lat"] = None
            r["lon"] = None
            r["national"] = 1
            national_items.append(r)
        else:
            map_items.append(r)

    last_checked = _last_refresh_utc or get_last_successful_check_utc()
    return {
        "incidents": map_items,
        "national": national_items,
        "headlines": rows[:15],
        "counts": sev_counts,
        "total": len(rows),
        "map_count": len(map_items),
        "national_count": len(national_items),
        "few_reports": len(rows) < 5,
        "hours": hours,
        "replay": replay,
        "is_updating": _is_updating,
        "last_checked": last_checked,
        "last_error": _last_refresh_error,
    }


@app.get("/api/sources")
def api_sources():
    """Return RSS & USGS source health status."""
    return {"sources": get_source_health()}


@app.get("/api/activity")
def api_activity():
    """Return the last 50 agent steps, newest first."""
    return {"activity": get_recent_activity(limit=50)}


@app.get("/api/place")
def api_place(
    q: str = Query(..., min_length=1, max_length=80),
    hours: int = Query(default=24, ge=1, le=168),
    replay: bool = Query(default=False),
):
    """Search a place in Pakistan and return Open-Meteo conditions, 3 nearest watch points, and 30km/50km incidents."""
    cleaned = q.strip()
    if not cleaned:
        return JSONResponse({"detail": "Search query cannot be empty."}, status_code=400)

    watch_points = load_watch_points(WATCH_POINTS_CSV)
    place = search_pakistan_place(cleaned, watch_points=watch_points, timeout=8)
    if place is None:
        return JSONResponse({"detail": f"No matching place found inside Pakistan for '{cleaned}'."}, status_code=404)

    plat, plon = float(place["lat"]), float(place["lon"])
    conditions = fetch_weather_for_coords(plat, plon, timeout=8)

    # Nearest 3 watch points (with latest status from DB if available)
    config = load_profiles()
    now = datetime.now(timezone.utc)
    db_pts = get_latest_points_with_status(now_iso=now.replace(microsecond=0).isoformat())
    source_pts = db_pts if db_pts else watch_points
    nearest_wps: list[dict[str, Any]] = []
    for row in source_pts:
        dist = haversine_km(plat, plon, float(row["lat"]), float(row["lon"]))
        if "fetched_at" in row and row["fetched_at"]:
            obs = {
                "fetched_at": row["fetched_at"],
                "observed_at": row["observed_at"],
                "temperature_c": row["temperature_c"],
                "humidity_pct": row["humidity_pct"],
                "precipitation_mm": row["precipitation_mm"],
                "visibility_m": row["visibility_m"],
                "wind_kmh": row["wind_kmh"],
                "pm2_5": row["pm2_5"],
                "source": row["obs_source"],
            }
            st = classify_point(row, obs, config, confirmed_event=None, now=now)
            colour = st["colour"]
            reason = st["reason"]
            temp_c = row["temperature_c"]
            vis_m = row["visibility_m"]
            pm2_5 = row["pm2_5"]
        else:
            colour = "grey"
            reason = "No observation"
            temp_c = vis_m = pm2_5 = None
        nearest_wps.append(
            {
                "id": row["id"],
                "name": row["name"],
                "type": row.get("type", ""),
                "province": row.get("province", ""),
                "distance_km": round(dist, 1),
                "colour": colour,
                "reason": reason,
                "temperature_c": temp_c,
                "visibility_m": vis_m,
                "pm2_5": pm2_5,
            }
        )
    nearest_wps.sort(key=lambda w: w["distance_km"])
    nearest_wps = nearest_wps[:3]

    rows = get_incidents(include_replay=replay, hours=hours)
    for r in rows:
        if "sources_json" in r and isinstance(r["sources_json"], str):
            r["sources"] = json.loads(r.pop("sources_json", "[]"))

    incidents_30km = filter_incidents_by_radius(plat, plon, rows, radius_km=30.0)
    reports_50km = filter_incidents_by_radius(plat, plon, rows, radius_km=50.0)

    if len(incidents_30km) > 0:
        summary = f"{len(incidents_30km)} incident{'s' if len(incidents_30km) != 1 else ''} within 30 km in the last {hours}h"
    elif len(reports_50km) > 0:
        summary = f"0 incidents within 30 km ({len(reports_50km)} within 50 km) in the last {hours}h"
    else:
        summary = "No reports found in our sources. This does not mean the area is safe; check official advice or NHMP 130."

    return {
        "place": place,
        "conditions": conditions,
        "nearest_watch_points": nearest_wps,
        "incidents_30km": incidents_30km,
        "reports_50km": reports_50km,
        "summary": summary,
        "hours": hours,
        "replay": replay,
    }


@app.get("/api/points")
def get_points():
    """Return all watch points (Conditions layer) as a GeoJSON FeatureCollection."""
    config = load_profiles()
    now = datetime.now(timezone.utc)
    rows = get_latest_points_with_status(now_iso=now.replace(microsecond=0).isoformat())

    features: list[dict[str, Any]] = []
    counts = {"green": 0, "amber": 0, "red": 0, "grey": 0}
    latest_checked: str | None = _last_refresh_utc

    for row in rows:
        obs = (
            {
                "fetched_at": row["fetched_at"],
                "observed_at": row["observed_at"],
                "temperature_c": row["temperature_c"],
                "humidity_pct": row["humidity_pct"],
                "precipitation_mm": row["precipitation_mm"],
                "visibility_m": row["visibility_m"],
                "wind_kmh": row["wind_kmh"],
                "pm2_5": row["pm2_5"],
                "source": row["obs_source"],
            }
            if row["fetched_at"]
            else None
        )
        status = classify_point(row, obs, config, confirmed_event=None, now=now)
        counts[status["colour"]] = counts.get(status["colour"], 0) + 1
        if latest_checked is None and row["obs_checked_at"]:
            latest_checked = row["obs_checked_at"]

        features.append(
            {
                "type": "Feature",
                "geometry": {
                    "type": "Point",
                    "coordinates": [row["lon"], row["lat"]],
                },
                "properties": {
                    "id": row["id"],
                    "name": row["name"],
                    "type": row["type"],
                    "region": row["region"],
                    "province": row["province"],
                    "road": row["road"],
                    "profile": row["profile"],
                    "check": row["check_flag"],
                    "colour": status["colour"],
                    "reason": status["reason"],
                    "source": status["source"],
                    "checked_at": status["checked_at"],
                    "temperature_c": row["temperature_c"],
                    "humidity_pct": row["humidity_pct"],
                    "precipitation_mm": row["precipitation_mm"],
                    "visibility_m": row["visibility_m"],
                    "wind_kmh": row["wind_kmh"],
                    "pm2_5": row["pm2_5"],
                },
            }
        )

    return {
        "type": "FeatureCollection",
        "metadata": {
            "season": config.get("season", "winter"),
            "last_updated": latest_checked,
            "total": len(features),
            "counts": counts,
        },
        "features": features,
    }
