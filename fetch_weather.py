"""Batch weather and air-quality fetcher for Sentinel PK using Open-Meteo."""

from __future__ import annotations

import csv
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

logger = logging.getLogger(__name__)

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
AIR_QUALITY_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
FORECAST_VARS = "temperature_2m,relative_humidity_2m,precipitation,visibility,wind_speed_10m"
DEFAULT_BATCH_SIZE = 50
DEFAULT_TIMEOUT_S = 15


def load_watch_points(csv_path: str | Path = "data/watch_points.csv") -> list[dict[str, Any]]:
    """Load watch points from CSV into a list of dicts with float coordinates."""
    path = Path(csv_path)
    points: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            row["lat"] = float(row["lat"])
            row["lon"] = float(row["lon"])
            points.append(row)
    return points


def _normalize_batch_payload(payload: Any) -> list[dict[str, Any]]:
    """Open-Meteo returns a dict for 1 location and a list of dicts for >1 locations."""
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        return [payload]
    return []


def _fetch_open_meteo_batch(
    session: requests.Session,
    url: str,
    lats: list[float],
    lons: list[float],
    current_vars: str,
    timeout: int,
) -> list[dict[str, Any]] | None:
    """Query an Open-Meteo batch endpoint, returning None on network/API failure."""
    params = {
        "latitude": ",".join(str(v) for v in lats),
        "longitude": ",".join(str(v) for v in lons),
        "current": current_vars,
        "timezone": "UTC",
    }
    try:
        resp = session.get(url, params=params, timeout=timeout)
        resp.raise_for_status()
        data = resp.json()
        if isinstance(data, dict) and data.get("error"):
            logger.warning("Open-Meteo error from %s: %s", url, data.get("reason"))
            return None
        return _normalize_batch_payload(data)
    except (requests.RequestException, ValueError) as exc:
        logger.warning("Open-Meteo request failed (%s): %s", url, exc)
        return None


def fetch_weather_for_points(
    points: list[dict[str, Any]],
    batch_size: int = DEFAULT_BATCH_SIZE,
    timeout: int = DEFAULT_TIMEOUT_S,
) -> dict[str, dict[str, Any]]:
    """Fetch current weather and PM2.5 observations for all points in batches.

    Returns a mapping of point_id -> observation dict. Points whose forecast
    batch failed are omitted so callers treat them as missing/grey.
    """
    observations: dict[str, dict[str, Any]] = {}
    if not points:
        return observations

    now_iso = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    session = requests.Session()
    session.headers.update({"User-Agent": "SentinelPK/0.1"})

    try:
        for start in range(0, len(points), batch_size):
            chunk = points[start : start + batch_size]
            lats = [p["lat"] for p in chunk]
            lons = [p["lon"] for p in chunk]

            forecast_items = _fetch_open_meteo_batch(
                session, FORECAST_URL, lats, lons, FORECAST_VARS, timeout
            )
            if not forecast_items or len(forecast_items) != len(chunk):
                logger.warning(
                    "Skipping forecast batch %d..%d due to missing/mismatched response",
                    start,
                    start + len(chunk) - 1,
                )
                continue

            aq_items = _fetch_open_meteo_batch(
                session, AIR_QUALITY_URL, lats, lons, "pm2_5", timeout
            )
            has_aq_batch = aq_items is not None and len(aq_items) == len(chunk)

            for idx, point in enumerate(chunk):
                cur = forecast_items[idx].get("current") or {}
                if not cur:
                    continue

                pm2_5 = None
                if has_aq_batch:
                    aq_cur = aq_items[idx].get("current") or {}
                    pm2_5 = aq_cur.get("pm2_5")

                source = (
                    "Open-Meteo Forecast + Air Quality API"
                    if pm2_5 is not None
                    else "Open-Meteo Forecast API"
                )
                observations[point["id"]] = {
                    "point_id": point["id"],
                    "observed_at": cur.get("time") or now_iso,
                    "fetched_at": now_iso,
                    "temperature_c": cur.get("temperature_2m"),
                    "humidity_pct": cur.get("relative_humidity_2m"),
                    "precipitation_mm": cur.get("precipitation"),
                    "visibility_m": cur.get("visibility"),
                    "wind_kmh": cur.get("wind_speed_10m"),
                    "pm2_5": pm2_5,
                    "source": source,
                }
    finally:
        session.close()

    return observations


def fetch_weather_for_coords(
    lat: float,
    lon: float,
    timeout: int = 8,
) -> dict[str, Any]:
    """Fetch current Open-Meteo weather and PM2.5 conditions for a single (lat, lon)."""
    now_iso = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    session = requests.Session()
    session.headers.update({"User-Agent": "SentinelPK/0.3"})
    out: dict[str, Any] = {
        "observed_at": now_iso,
        "temperature_c": None,
        "humidity_pct": None,
        "precipitation_mm": None,
        "visibility_m": None,
        "wind_kmh": None,
        "pm2_5": None,
        "source": "Open-Meteo unavailable",
    }
    try:
        fc = _fetch_open_meteo_batch(session, FORECAST_URL, [lat], [lon], FORECAST_VARS, timeout)
        if fc:
            cur = fc[0].get("current") or {}
            if cur:
                out["observed_at"] = cur.get("time") or now_iso
                out["temperature_c"] = cur.get("temperature_2m")
                out["humidity_pct"] = cur.get("relative_humidity_2m")
                out["precipitation_mm"] = cur.get("precipitation")
                out["visibility_m"] = cur.get("visibility")
                out["wind_kmh"] = cur.get("wind_speed_10m")
                out["source"] = "Open-Meteo Forecast API"
        aq = _fetch_open_meteo_batch(session, AIR_QUALITY_URL, [lat], [lon], "pm2_5", timeout)
        if aq:
            aq_cur = aq[0].get("current") or {}
            if aq_cur.get("pm2_5") is not None:
                out["pm2_5"] = aq_cur.get("pm2_5")
                if "Forecast" in out["source"]:
                    out["source"] = "Open-Meteo Forecast + Air Quality API"
                else:
                    out["source"] = "Open-Meteo Air Quality API"
    finally:
        session.close()
    return out


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    pts = load_watch_points()
    obs = fetch_weather_for_points(pts)
    print(f"Fetched observations for {len(obs)}/{len(pts)} points.")
    for sample_id in ("city_lahore", "city_gilgit", "city_karachi", "city_quetta"):
        if sample_id in obs:
            print(sample_id, obs[sample_id])
