"""SQLite storage layer for Sentinel PK (data/sentinel.db)."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_DB_PATH = Path(__file__).resolve().parent / "data" / "sentinel.db"

PHASE2_EVENT_COLUMNS = {
    "id",
    "point_id",
    "type",
    "status",
    "confidence",
    "reason_en",
    "reason_ur",
    "source_name",
    "source_url",
    "published_at",
    "created_at",
    "expires_at",
    "is_replay",
    "active",
}


def get_connection(db_path: str | Path = DEFAULT_DB_PATH) -> sqlite3.Connection:
    """Open a SQLite connection with Row factory and foreign keys enabled."""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_db(db_path: str | Path = DEFAULT_DB_PATH) -> None:
    """Create/migrate points, observations, events, processed_articles, and agent_activity tables."""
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

            CREATE TABLE IF NOT EXISTS processed_articles (
                url TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                source_name TEXT NOT NULL,
                published_at TEXT NOT NULL,
                processed_at TEXT NOT NULL,
                outcome TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS agent_activity (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                agent_name TEXT NOT NULL,
                action TEXT NOT NULL,
                result TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """
        )

        # Migrate Phase 1 events table if it has old columns
        cols = {
            row["name"]
            for row in conn.execute("PRAGMA table_info(events);").fetchall()
        }
        if cols and not PHASE2_EVENT_COLUMNS.issubset(cols):
            conn.execute("DROP TABLE events;")

        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                point_id TEXT NOT NULL REFERENCES points(id) ON DELETE CASCADE,
                type TEXT NOT NULL,
                status TEXT NOT NULL,
                confidence INTEGER NOT NULL,
                reason_en TEXT NOT NULL,
                reason_ur TEXT NOT NULL,
                source_name TEXT NOT NULL,
                source_url TEXT NOT NULL,
                published_at TEXT NOT NULL,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                is_replay INTEGER NOT NULL DEFAULT 0,
                active INTEGER NOT NULL DEFAULT 1
            );

            CREATE INDEX IF NOT EXISTS idx_events_active_point
                ON events(point_id, active, expires_at);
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


def is_article_processed(url: str, db_path: str | Path = DEFAULT_DB_PATH) -> bool:
    """Check if an article URL was already processed."""
    with get_connection(db_path) as conn:
        row = conn.execute(
            "SELECT 1 FROM processed_articles WHERE url = ?", (url,)
        ).fetchone()
    return row is not None


def mark_article_processed(
    url: str,
    title: str,
    source_name: str,
    published_at: str,
    outcome: str,
    db_path: str | Path = DEFAULT_DB_PATH,
) -> None:
    """Record processed article metadata (never full text)."""
    now_iso = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    with get_connection(db_path) as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO processed_articles (url, title, source_name, published_at, processed_at, outcome)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (url, title, source_name, published_at, now_iso, outcome),
        )


def log_agent_activity(
    agent_name: str,
    action: str,
    result: str,
    db_path: str | Path = DEFAULT_DB_PATH,
) -> None:
    """Append an agent step to agent_activity."""
    now_iso = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    with get_connection(db_path) as conn:
        conn.execute(
            """
            INSERT INTO agent_activity (agent_name, action, result, created_at)
            VALUES (?, ?, ?, ?)
            """,
            (agent_name, action, result, now_iso),
        )


def get_recent_activity(limit: int = 50, db_path: str | Path = DEFAULT_DB_PATH) -> list[dict[str, Any]]:
    """Return the newest agent activity steps."""
    with get_connection(db_path) as conn:
        rows = conn.execute(
            """
            SELECT id, agent_name, action, result, created_at
            FROM agent_activity
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
    return [dict(r) for r in rows]


def save_event(event: dict[str, Any], db_path: str | Path = DEFAULT_DB_PATH) -> int:
    """Insert a verified event into the events table and return its id."""
    with get_connection(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO events (
                point_id, type, status, confidence,
                reason_en, reason_ur, source_name, source_url,
                published_at, created_at, expires_at, is_replay, active
            ) VALUES (
                :point_id, :type, :status, :confidence,
                :reason_en, :reason_ur, :source_name, :source_url,
                :published_at, :created_at, :expires_at, :is_replay, :active
            )
            """,
            {
                "point_id": event["point_id"],
                "type": event["type"],
                "status": event["status"],
                "confidence": int(event["confidence"]),
                "reason_en": event["reason_en"],
                "reason_ur": event["reason_ur"],
                "source_name": event["source_name"],
                "source_url": event["source_url"],
                "published_at": event["published_at"],
                "created_at": event["created_at"],
                "expires_at": event["expires_at"],
                "is_replay": 1 if event.get("is_replay") else 0,
                "active": 1 if event.get("active", True) else 0,
            },
        )
        return int(cur.lastrowid)


def deactivate_expired_events(
    now_iso: str | None = None,
    db_path: str | Path = DEFAULT_DB_PATH,
) -> int:
    """Mark events whose expires_at <= now as inactive."""
    ts = now_iso or datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    with get_connection(db_path) as conn:
        cur = conn.execute(
            "UPDATE events SET active = 0 WHERE active = 1 AND expires_at <= ?",
            (ts,),
        )
        return cur.rowcount


def deactivate_events_for_points(
    point_ids: list[str],
    db_path: str | Path = DEFAULT_DB_PATH,
) -> int:
    """Immediately close active events for reopened road/place points."""
    if not point_ids:
        return 0
    placeholders = ",".join("?" for _ in point_ids)
    with get_connection(db_path) as conn:
        cur = conn.execute(
            f"UPDATE events SET active = 0 WHERE active = 1 AND point_id IN ({placeholders})",
            point_ids,
        )
        return cur.rowcount


def get_active_events(
    now_iso: str | None = None,
    db_path: str | Path = DEFAULT_DB_PATH,
) -> list[dict[str, Any]]:
    """Deactivate expired events first, then return all active events joined with point info."""
    ts = now_iso or datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    deactivate_expired_events(now_iso=ts, db_path=db_path)
    with get_connection(db_path) as conn:
        rows = conn.execute(
            """
            SELECT
                e.*, p.name AS point_name, p.road AS point_road,
                p.province AS point_province, p.lat, p.lon
            FROM events e
            JOIN points p ON p.id = e.point_id
            WHERE e.active = 1 AND e.expires_at > ?
            ORDER BY e.confidence DESC, e.id DESC
            """,
            (ts,),
        ).fetchall()
    return [dict(r) for r in rows]


def get_latest_points_with_status(
    now_iso: str | None = None,
    db_path: str | Path = DEFAULT_DB_PATH,
) -> list[dict[str, Any]]:
    """Return every point joined with its latest observation and highest-confidence active event."""
    ts = now_iso or datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    deactivate_expired_events(now_iso=ts, db_path=db_path)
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
                e.id AS event_id, e.type AS event_type, e.status AS event_status,
                e.confidence AS event_confidence,
                e.reason_en AS event_reason_en, e.reason_ur AS event_reason_ur,
                e.source_name AS event_source_name, e.source_url AS event_source_url,
                e.published_at AS event_published_at, e.expires_at AS event_expires_at,
                e.is_replay AS event_is_replay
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
                    WHERE e2.point_id = p.id AND e2.active = 1 AND e2.expires_at > ?
                    ORDER BY e2.confidence DESC, e2.id DESC
                    LIMIT 1
                )
            ORDER BY p.id
            """,
            (ts,),
        ).fetchall()
    return [dict(r) for r in rows]
