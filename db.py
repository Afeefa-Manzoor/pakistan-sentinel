"""SQLite storage layer for Sentinel PK (data/sentinel.db)."""

from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

PKT_TZ = ZoneInfo("Asia/Karachi")
_BASE_DEFAULT_DB_PATH = (
    Path("/tmp/sentinel.db")
    if os.getenv("VERCEL") == "1"
    else Path(__file__).resolve().parent / "data" / "sentinel.db"
)
DEFAULT_DB_PATH = Path(os.getenv("DB_PATH", "").strip() or _BASE_DEFAULT_DB_PATH)
_INIT_DEFAULT_DB_PATH = DEFAULT_DB_PATH


def resolve_db_path(db_path: str | Path | None = None) -> Path:
    """Resolve SQLite DB path: explicit arg > monkeypatched DEFAULT_DB_PATH > DB_PATH env > default."""
    if db_path is not None and Path(db_path) != _INIT_DEFAULT_DB_PATH:
        return Path(db_path)
    if DEFAULT_DB_PATH != _INIT_DEFAULT_DB_PATH:
        return Path(DEFAULT_DB_PATH)
    env_val = os.getenv("DB_PATH", "").strip()
    if env_val:
        return Path(env_val)
    return Path(db_path) if db_path is not None else Path(DEFAULT_DB_PATH)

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


def get_connection(db_path: str | Path | None = None) -> sqlite3.Connection:
    """Open a SQLite connection with Row factory and foreign keys enabled."""
    path = resolve_db_path(db_path)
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

            CREATE TABLE IF NOT EXISTS incidents (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                dedup_key TEXT NOT NULL UNIQUE,
                title TEXT NOT NULL,
                category TEXT NOT NULL,
                severity TEXT NOT NULL,
                status TEXT NOT NULL,
                location_text TEXT NOT NULL DEFAULT '',
                location_precision TEXT NOT NULL DEFAULT 'unknown',
                lat REAL,
                lon REAL,
                national INTEGER NOT NULL DEFAULT 0,
                nearest_point_id TEXT,
                deaths INTEGER,
                injured INTEGER,
                confirmed INTEGER NOT NULL DEFAULT 0,
                source_count INTEGER NOT NULL DEFAULT 1,
                sources_json TEXT NOT NULL,
                reason_en TEXT NOT NULL,
                reason_ur TEXT NOT NULL,
                published_at TEXT NOT NULL,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                is_replay INTEGER NOT NULL DEFAULT 0,
                active INTEGER NOT NULL DEFAULT 1,
                verification_verdict TEXT NOT NULL DEFAULT 'unverified',
                verification_confidence INTEGER NOT NULL DEFAULT 0,
                verification_evidence TEXT NOT NULL DEFAULT '[]',
                verified_by_tools INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_incidents_active
                ON incidents(active, is_replay, expires_at);

            CREATE TABLE IF NOT EXISTS source_health (
                source_name TEXT PRIMARY KEY,
                feed_url TEXT NOT NULL,
                last_fetch_at TEXT,
                last_success_at TEXT,
                newest_item_at TEXT,
                items_found INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                error_message TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS geocode_cache (
                place_key TEXT PRIMARY KEY,
                lat REAL,
                lon REAL,
                matched_name TEXT NOT NULL DEFAULT '',
                cached_at TEXT NOT NULL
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

        # Migrate incidents table if missing verification columns
        inc_cols = {
            row["name"]
            for row in conn.execute("PRAGMA table_info(incidents);").fetchall()
        }
        if inc_cols:
            if "verification_verdict" not in inc_cols:
                conn.execute("ALTER TABLE incidents ADD COLUMN verification_verdict TEXT NOT NULL DEFAULT 'unverified';")
            if "verification_confidence" not in inc_cols:
                conn.execute("ALTER TABLE incidents ADD COLUMN verification_confidence INTEGER NOT NULL DEFAULT 0;")
            if "verification_evidence" not in inc_cols:
                conn.execute("ALTER TABLE incidents ADD COLUMN verification_evidence TEXT NOT NULL DEFAULT '[]';")
            if "verified_by_tools" not in inc_cols:
                conn.execute("ALTER TABLE incidents ADD COLUMN verified_by_tools INTEGER NOT NULL DEFAULT 0;")
            if "location_precision" not in inc_cols:
                conn.execute("ALTER TABLE incidents ADD COLUMN location_precision TEXT NOT NULL DEFAULT 'unknown';")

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
    """Append an agent step to agent_activity with explicit UTC timezone."""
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


def upsert_source_health(entry: dict[str, Any], db_path: str | Path = DEFAULT_DB_PATH) -> None:
    """Record latest fetch status and newest item timestamp for an RSS/API source."""
    with get_connection(db_path) as conn:
        conn.execute(
            """
            INSERT INTO source_health (
                source_name, feed_url, last_fetch_at, last_success_at,
                newest_item_at, items_found, status, error_message
            ) VALUES (
                :source_name, :feed_url, :last_fetch_at, :last_success_at,
                :newest_item_at, :items_found, :status, :error_message
            )
            ON CONFLICT(source_name) DO UPDATE SET
                feed_url = excluded.feed_url,
                last_fetch_at = excluded.last_fetch_at,
                last_success_at = COALESCE(excluded.last_success_at, source_health.last_success_at),
                newest_item_at = COALESCE(excluded.newest_item_at, source_health.newest_item_at),
                items_found = excluded.items_found,
                status = excluded.status,
                error_message = excluded.error_message
            """,
            entry,
        )


def get_source_health(db_path: str | Path = DEFAULT_DB_PATH) -> list[dict[str, Any]]:
    """Return source health records ordered by source_name."""
    with get_connection(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM source_health ORDER BY source_name"
        ).fetchall()
    return [dict(r) for r in rows]


def get_last_successful_check_utc(db_path: str | Path = DEFAULT_DB_PATH) -> str | None:
    """Return the newest observation check timestamp from the database, if any."""
    try:
        with get_connection(db_path) as conn:
            row = conn.execute("SELECT MAX(checked_at) FROM observations").fetchone()
            if row and row[0]:
                return str(row[0])
            row_act = conn.execute("SELECT MAX(created_at) FROM agent_activity").fetchone()
            if row_act and row_act[0]:
                return str(row_act[0])
    except Exception:
        pass
    return None


def get_cached_geocode(place_key: str, db_path: str | Path = DEFAULT_DB_PATH) -> dict[str, Any] | None:
    """Look up a cached geocoding result by normalized place_key."""
    with get_connection(db_path) as conn:
        row = conn.execute(
            "SELECT place_key, lat, lon, matched_name FROM geocode_cache WHERE place_key = ?",
            (place_key,),
        ).fetchone()
    return dict(row) if row else None


def save_cached_geocode(
    place_key: str,
    lat: float | None,
    lon: float | None,
    matched_name: str = "",
    db_path: str | Path = DEFAULT_DB_PATH,
) -> None:
    """Cache a geocoding lookup result (including negative misses as NULL)."""
    now_iso = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    with get_connection(db_path) as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO geocode_cache (place_key, lat, lon, matched_name, cached_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (place_key, lat, lon, matched_name, now_iso),
        )


def upsert_incident(inc: dict[str, Any], db_path: str | Path = DEFAULT_DB_PATH) -> int:
    """Insert or update a deduplicated incident by dedup_key."""
    ev_val = inc.get("verification_evidence", "[]")
    if not isinstance(ev_val, str):
        import json as _json
        ev_val = _json.dumps(ev_val, ensure_ascii=False)

    sources_val = inc.get("sources_json")
    if sources_val is None:
        import json as _json
        sources_val = _json.dumps(inc.get("sources") or [], ensure_ascii=False)

    pub_at = inc.get("published_at") or datetime.now(timezone.utc).isoformat()
    created_at = inc.get("created_at") or pub_at
    expires_at = inc.get("expires_at") or pub_at
    loc_prec = str(inc.get("location_precision") or ("unknown" if inc.get("national") else "city"))

    with get_connection(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO incidents (
                dedup_key, title, category, severity, status, location_text,
                location_precision, lat, lon, national, nearest_point_id, deaths, injured,
                confirmed, source_count, sources_json, reason_en, reason_ur,
                published_at, created_at, expires_at, is_replay, active,
                verification_verdict, verification_confidence, verification_evidence, verified_by_tools
            ) VALUES (
                :dedup_key, :title, :category, :severity, :status, :location_text,
                :location_precision, :lat, :lon, :national, :nearest_point_id, :deaths, :injured,
                :confirmed, :source_count, :sources_json, :reason_en, :reason_ur,
                :published_at, :created_at, :expires_at, :is_replay, :active,
                :verification_verdict, :verification_confidence, :verification_evidence, :verified_by_tools
            )
            ON CONFLICT(dedup_key) DO UPDATE SET
                severity = excluded.severity,
                status = excluded.status,
                location_text = excluded.location_text,
                location_precision = excluded.location_precision,
                lat = excluded.lat,
                lon = excluded.lon,
                national = excluded.national,
                nearest_point_id = excluded.nearest_point_id,
                deaths = COALESCE(excluded.deaths, incidents.deaths),
                injured = COALESCE(excluded.injured, incidents.injured),
                confirmed = MAX(incidents.confirmed, excluded.confirmed),
                source_count = MAX(incidents.source_count, excluded.source_count),
                sources_json = excluded.sources_json,
                reason_en = excluded.reason_en,
                reason_ur = excluded.reason_ur,
                published_at = MAX(incidents.published_at, excluded.published_at),
                expires_at = MAX(incidents.expires_at, excluded.expires_at),
                active = excluded.active,
                verification_verdict = CASE
                    WHEN excluded.verification_verdict != 'unverified' THEN excluded.verification_verdict
                    ELSE incidents.verification_verdict END,
                verification_confidence = CASE
                    WHEN excluded.verification_confidence > 0 THEN excluded.verification_confidence
                    ELSE incidents.verification_confidence END,
                verification_evidence = CASE
                    WHEN excluded.verification_evidence != '[]' THEN excluded.verification_evidence
                    ELSE incidents.verification_evidence END,
                verified_by_tools = MAX(incidents.verified_by_tools, excluded.verified_by_tools)
            """,
            {
                "dedup_key": inc["dedup_key"],
                "title": inc["title"],
                "category": inc["category"],
                "severity": inc["severity"],
                "status": inc.get("status", "unknown"),
                "location_text": inc.get("location_text") or "",
                "location_precision": loc_prec,
                "lat": inc.get("lat"),
                "lon": inc.get("lon"),
                "national": 1 if inc.get("national") else 0,
                "nearest_point_id": inc.get("nearest_point_id"),
                "deaths": inc.get("deaths"),
                "injured": inc.get("injured"),
                "confirmed": 1 if inc.get("confirmed") else 0,
                "source_count": int(inc.get("source_count", 1)),
                "sources_json": sources_val,
                "reason_en": inc.get("reason_en") or "",
                "reason_ur": inc.get("reason_ur") or "",
                "published_at": pub_at,
                "created_at": created_at,
                "expires_at": expires_at,
                "is_replay": 1 if inc.get("is_replay") else 0,
                "active": 1 if inc.get("active", True) else 0,
                "verification_verdict": str(inc.get("verification_verdict") or "unverified"),
                "verification_confidence": int(inc.get("verification_confidence") or 0),
                "verification_evidence": ev_val,
                "verified_by_tools": 1 if inc.get("verified_by_tools") else 0,
            },
        )
        return int(cur.lastrowid)


def _parse_iso_pkt(raw: str | None) -> datetime | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(PKT_TZ)
    except ValueError:
        return None


def get_incidents(
    include_replay: bool = False,
    hours: int = 24,
    now_iso: str | None = None,
    db_path: str | Path | None = None,
) -> list[dict[str, Any]]:
    """Return active incidents within `hours` (Asia/Karachi time), ranked by severity, confirmation, recency."""
    db_file = db_path if db_path is not None else DEFAULT_DB_PATH
    now_dt = datetime.fromisoformat(now_iso.replace("Z", "+00:00")) if now_iso else datetime.now(timezone.utc)
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=timezone.utc)
    now_pkt = now_dt.astimezone(PKT_TZ)
    ts = now_dt.replace(microsecond=0).isoformat()
    cutoff_pkt = now_pkt - timedelta(hours=hours)
    with get_connection(db_file) as conn:
        conn.execute(
            "UPDATE incidents SET active = 0 WHERE active = 1 AND expires_at <= ?",
            (ts,),
        )
        replay_clause = "" if include_replay else "AND i.is_replay = 0"
        rows = conn.execute(
            f"""
            SELECT i.*, p.name AS nearby_point_name,
                   o.colour AS nearby_colour, o.reason AS nearby_reason,
                   o.temperature_c AS nearby_temp_c, o.visibility_m AS nearby_visibility_m,
                   o.wind_kmh AS nearby_wind_kmh, o.pm2_5 AS nearby_pm2_5
            FROM incidents i
            LEFT JOIN points p ON p.id = i.nearest_point_id
            LEFT JOIN observations o ON o.id = (
                SELECT o2.id FROM observations o2
                WHERE o2.point_id = i.nearest_point_id
                ORDER BY o2.id DESC LIMIT 1
            )
            WHERE i.active = 1 AND i.expires_at > ? {replay_clause}
            ORDER BY
                CASE i.severity
                    WHEN 'critical' THEN 1
                    WHEN 'serious' THEN 2
                    WHEN 'notable' THEN 3
                    ELSE 4
                END,
                i.confirmed DESC,
                i.published_at DESC
            """,
            (ts,),
        ).fetchall()

    out: list[dict[str, Any]] = []
    for r in rows:
        item = dict(r)
        if item.get("is_replay"):
            if include_replay:
                out.append(item)
            continue
        pub_pkt = _parse_iso_pkt(item.get("published_at"))
        if pub_pkt is None:
            continue
        if pub_pkt < cutoff_pkt:
            continue
        out.append(item)
    return out
