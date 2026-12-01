"""FastAPI backend and 15-minute scheduler for Sentinel PK (Phase 1 + Phase 2)."""

from __future__ import annotations

import logging
import os
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from apscheduler.schedulers.background import BackgroundScheduler
from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from agents import process_articles_with_agents
from db import (
    DEFAULT_DB_PATH,
    get_active_events,
    get_latest_points_with_status,
    get_recent_activity,
    init_db,
    log_agent_activity,
    save_observations,
    upsert_points,
)
from fetch_weather import fetch_weather_for_points, load_watch_points
from news import fetch_recent_news, load_replay_articles
from rules import classify_point, load_profiles

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("sentinel_pk")

BASE_DIR = Path(__file__).resolve().parent
WATCH_POINTS_CSV = BASE_DIR / "data" / "watch_points.csv"
STATIC_DIR = BASE_DIR / "static"
REFRESH_INTERVAL_MINUTES = 15
MAX_ARTICLES_PER_CYCLE = 10

_last_refresh_utc: str | None = None
_refresh_lock = threading.Lock()


def refresh_news_and_agents(db_path: Path = DEFAULT_DB_PATH) -> dict[str, Any]:
    """Fetch RSS news (and replay articles if REPLAY=1) and run the 3-agent ADK pipeline."""
    replay_enabled = os.getenv("REPLAY", "").strip() == "1"
    articles: list[dict[str, Any]] = []

    if replay_enabled:
        replay_items = load_replay_articles(max_articles=4, db_path=db_path)
        articles.extend(replay_items)
        log_agent_activity(
            "NewsFetcher",
            "REPLAY=1 mode active",
            f"loaded {len(replay_items)} real past article(s)",
            db_path=db_path,
        )

    live_articles, feed_status = fetch_recent_news(
        max_articles=MAX_ARTICLES_PER_CYCLE,
        db_path=db_path,
    )
    ok_feeds = [name for name, st in feed_status.items() if st.startswith("ok")]
    log_agent_activity(
        "NewsFetcher",
        f"Polled {len(feed_status)} RSS feeds ({', '.join(ok_feeds) or 'none ok'})",
        f"{len(live_articles)} new keyword-matched article(s)",
        db_path=db_path,
    )

    combined = (articles + live_articles)[:MAX_ARTICLES_PER_CYCLE]
    if not combined:
        return {"processed": 0, "events_saved": 0, "reopened": 0, "dropped": 0, "feeds": feed_status}

    stats = process_articles_with_agents(combined, max_articles=MAX_ARTICLES_PER_CYCLE, db_path=db_path)
    stats["feeds"] = feed_status
    return stats


def refresh_all_points(
    csv_path: Path = WATCH_POINTS_CSV,
    db_path: Path = DEFAULT_DB_PATH,
) -> dict[str, Any]:
    """Fetch live weather + run news/agent pipeline, storing all results in SQLite."""
    global _last_refresh_utc
    with _refresh_lock:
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
            logger.warning("Agent cycle failed: %s", exc)
            agent_stats = {"error": str(exc)}

        _last_refresh_utc = now.replace(microsecond=0).isoformat()
        logger.info("Refreshed %d/%d points; agent_stats=%s", len(rows_to_save), len(points), agent_stats)
        return {
            "updated": len(rows_to_save),
            "total": len(points),
            "counts": counts,
            "agents": agent_stats,
            "last_updated": _last_refresh_utc,
        }


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    points = load_watch_points(WATCH_POINTS_CSV)
    upsert_points(points)

    threading.Thread(target=refresh_all_points, daemon=True).start()

    scheduler = BackgroundScheduler(timezone="UTC")
    scheduler.add_job(
        refresh_all_points,
        "interval",
        minutes=REFRESH_INTERVAL_MINUTES,
        id="weather_and_agents_refresh",
        replace_existing=True,
    )

    if os.getenv("REPLAY", "").strip() == "1":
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


app = FastAPI(title="Sentinel PK", version="0.2.0", lifespan=lifespan)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
def index():
    """Serve the OSIRIS-style map HUD."""
    index_file = STATIC_DIR / "index.html"
    if not index_file.exists():
        return JSONResponse({"detail": "Frontend not yet built."}, status_code=404)
    return FileResponse(index_file)


@app.get("/api/health")
def health():
    return {
        "status": "ok",
        "last_updated": _last_refresh_utc,
        "replay_mode": os.getenv("REPLAY", "").strip() == "1",
    }


@app.post("/api/refresh")
def trigger_refresh():
    """Manually trigger an immediate weather + news/agents refresh cycle."""
    return refresh_all_points()


@app.get("/api/events")
def api_events():
    """Return active (non-expired) disruption events."""
    return {"events": get_active_events()}


@app.get("/api/activity")
def api_activity():
    """Return the last 50 agent steps, newest first."""
    return {"activity": get_recent_activity(limit=50)}


@app.get("/api/points")
def get_points():
    """Return all watch points as a GeoJSON FeatureCollection with status and citation."""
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
        event = (
            {
                "id": row["event_id"],
                "type": row["event_type"],
                "status": row["event_status"],
                "confidence": row["event_confidence"],
                "reason_en": row["event_reason_en"],
                "reason_ur": row["event_reason_ur"],
                "source_name": row["event_source_name"],
                "source_url": row["event_source_url"],
                "published_at": row["event_published_at"],
                "is_replay": bool(row["event_is_replay"]),
            }
            if row.get("event_id")
            else None
        )
        status = classify_point(row, obs, config, confirmed_event=event, now=now)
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
                    "reason_ur": event["reason_ur"] if event else None,
                    "confidence": event["confidence"] if event else None,
                    "source": status["source"],
                    "source_url": event["source_url"] if event else None,
                    "is_replay": event["is_replay"] if event else False,
                    "event_published_at": event["published_at"] if event else None,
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
            "replay_mode": os.getenv("REPLAY", "").strip() == "1",
        },
        "features": features,
    }
