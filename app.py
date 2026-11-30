"""FastAPI backend and 15-minute scheduler for Sentinel PK."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from apscheduler.schedulers.background import BackgroundScheduler
from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from db import (
    DEFAULT_DB_PATH,
    get_latest_points_with_status,
    init_db,
    save_observations,
    upsert_points,
)
from fetch_weather import fetch_weather_for_points, load_watch_points
from rules import classify_point, load_profiles

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("sentinel_pk")

BASE_DIR = Path(__file__).resolve().parent
WATCH_POINTS_CSV = BASE_DIR / "data" / "watch_points.csv"
STATIC_DIR = BASE_DIR / "static"
REFRESH_INTERVAL_MINUTES = 15

_last_refresh_utc: str | None = None


def refresh_all_points(
    csv_path: Path = WATCH_POINTS_CSV,
    db_path: Path = DEFAULT_DB_PATH,
) -> dict[str, Any]:
    """Fetch live weather for all points, classify via rules.py, and store in SQLite."""
    global _last_refresh_utc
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
    _last_refresh_utc = now.replace(microsecond=0).isoformat()
    logger.info("Refreshed %d/%d watch points: %s", len(rows_to_save), len(points), counts)
    return {"updated": len(rows_to_save), "total": len(points), "counts": counts, "last_updated": _last_refresh_utc}


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    points = load_watch_points(WATCH_POINTS_CSV)
    upsert_points(points)

    try:
        refresh_all_points()
    except Exception as exc:  # pragma: no cover - startup resilience
        logger.warning("Initial weather refresh failed; starting with cached/grey state: %s", exc)

    scheduler = BackgroundScheduler(timezone="UTC")
    scheduler.add_job(
        refresh_all_points,
        "interval",
        minutes=REFRESH_INTERVAL_MINUTES,
        id="weather_refresh",
        replace_existing=True,
    )
    scheduler.start()
    try:
        yield
    finally:
        scheduler.shutdown(wait=False)


app = FastAPI(title="Sentinel PK", version="0.1.0", lifespan=lifespan)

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
    return {"status": "ok", "last_updated": _last_refresh_utc}


@app.post("/api/refresh")
def trigger_refresh():
    """Manually trigger an immediate weather refresh cycle."""
    return refresh_all_points()


@app.get("/api/points")
def get_points():
    """Return all watch points as a GeoJSON FeatureCollection with status and citation."""
    config = load_profiles()
    rows = get_latest_points_with_status()
    now = datetime.now(timezone.utc)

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
                "summary": row["event_summary"],
                "source": row["event_source"],
                "reported_at": row["event_reported_at"],
            }
            if row["event_source"]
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
