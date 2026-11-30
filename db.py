"""SQLite storage layer for Sentinel PK (data/sentinel.db)."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

DEFAULT_DB_PATH = Path(__file__).resolve().parent / "data" / "sentinel.db"


def get_connection(db_path: str | Path = DEFAULT_DB_PATH) -> sqlite3.Connection:
    """Open a SQLite connection with Row factory and foreign keys enabled."""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_db(db_path: str | Path = DEFAULT_DB_PATH) -> None:
    """Create points, observations, and events tables if they do not exist."""
    with get_connection(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS points (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                type TEXT NOT NULL,
                region TEXT NOT NULL,
                province TEXT NOT NULL,
                lat REAL NOT NULL,
                lon REAL NOT NULL,
                road TEXT NOT NULL DEFAULT '',
                profile TEXT NOT NULL,
                check_flag TEXT NOT NULL DEFAULT 'no'
            );

            CREATE TABLE IF NOT EXISTS observations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                point_id TEXT NOT NULL REFERENCES points(id) ON DELETE CASCADE,
                observed_at TEXT,
                fetched_at TEXT NOT NULL,
                temperature_c REAL,
                humidity_pct REAL,
                precipitation_mm REAL,
                visibility_m REAL,
                wind_kmh REAL,
                pm2_5 REAL,
                source TEXT NOT NULL,
                colour TEXT NOT NULL,
                reason TEXT NOT NULL,
                checked_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_obs_point_id
                ON observations(point_id, id DESC);

            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                point_id TEXT NOT NULL REFERENCES points(id) ON DELETE CASCADE,
                severity TEXT NOT NULL,
                summary TEXT NOT NULL,
                source TEXT NOT NULL,
                url TEXT,
                reported_at TEXT NOT NULL,
                active INTEGER NOT NULL DEFAULT 1
            );
            """
        )


def upsert_points(points: list[dict[str, Any]], db_path: str | Path = DEFAULT_DB_PATH) -> None:
    """Seed or update watch points in the points table."""
    with get_connection(db_path) as conn:
        conn.executemany(
            """
            INSERT INTO points (id, name, type, region, province, lat, lon, road, profile, check_flag)
            VALUES (:id, :name, :type, :region, :province, :lat, :lon, :road, :profile, :check_flag)
            ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                type = excluded.type,
                region = excluded.region,
                province = excluded.province,
                lat = excluded.lat,
                lon = excluded.lon,
                road = excluded.road,
                profile = excluded.profile,
                check_flag = excluded.check_flag
            """,
            [
                {
                    "id": p["id"],
                    "name": p["name"],
                    "type": p["type"],
                    "region": p["region"],
                    "province": p["province"],
                    "lat": float(p["lat"]),
                    "lon": float(p["lon"]),
                    "road": p.get("road") or "",
                    "profile": p["profile"],
                    "check_flag": p.get("check") or "no",
                }
                for p in points
            ],
        )


def save_observations(rows: list[dict[str, Any]], db_path: str | Path = DEFAULT_DB_PATH) -> None:
    """Insert a batch of classified observations."""
    if not rows:
        return
    with get_connection(db_path) as conn:
        conn.executemany(
            """
            INSERT INTO observations (
                point_id, observed_at, fetched_at,
                temperature_c, humidity_pct, precipitation_mm,
                visibility_m, wind_kmh, pm2_5,
                source, colour, reason, checked_at
            ) VALUES (
                :point_id, :observed_at, :fetched_at,
                :temperature_c, :humidity_pct, :precipitation_mm,
                :visibility_m, :wind_kmh, :pm2_5,
                :source, :colour, :reason, :checked_at
            )
            """,
            rows,
        )


def get_latest_points_with_status(db_path: str | Path = DEFAULT_DB_PATH) -> list[dict[str, Any]]:
    """Return every point joined with its latest observation and any active event."""
    with get_connection(db_path) as conn:
        rows = conn.execute(
            """
            SELECT
                p.id, p.name, p.type, p.region, p.province,
                p.lat, p.lon, p.road, p.profile, p.check_flag,
                o.observed_at, o.fetched_at, o.temperature_c, o.humidity_pct,
                o.precipitation_mm, o.visibility_m, o.wind_kmh, o.pm2_5,
                o.source AS obs_source, o.colour AS obs_colour,
                o.reason AS obs_reason, o.checked_at AS obs_checked_at,
                e.summary AS event_summary, e.source AS event_source,
                e.reported_at AS event_reported_at
            FROM points p
            LEFT JOIN observations o
                ON o.id = (
                    SELECT o2.id FROM observations o2
                    WHERE o2.point_id = p.id
                    ORDER BY o2.id DESC
                    LIMIT 1
                )
            LEFT JOIN events e
                ON e.id = (
                    SELECT e2.id FROM events e2
                    WHERE e2.point_id = p.id AND e2.active = 1
                    ORDER BY e2.id DESC
                    LIMIT 1
                )
            ORDER BY p.id
            """
        ).fetchall()
    return [dict(r) for r in rows]
