"""RSS news fetcher, freshness/source-health tracker, and USGS earthquake feed for Sentinel PK."""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import feedparser
import requests

from db import DEFAULT_DB_PATH, is_article_processed, upsert_source_health

logger = logging.getLogger(__name__)

PKT_TZ = ZoneInfo("Asia/Karachi")

# Verified working Pakistani English & Urdu RSS feeds (checked 2026-12-02)
# Excluded: Express Tribune (403), Samaa (403), VOA Urdu (0 entries).
RSS_FEEDS: dict[str, str] = {
    "Dawn": "https://www.dawn.com/feeds/home",
    "ARY News": "https://arynews.tv/feed/",
    "The News": "https://www.thenews.com.pk/rss/1/7",
    "Geo News": "https://www.geo.tv/rss/1/0",
    "BBC Urdu": "https://feeds.bbci.co.uk/urdu/rss.xml",
}

USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
REPLAY_FILE = Path(__file__).resolve().parent / "data" / "replay_articles.json"

KEYWORD_PATTERN = re.compile(
    r"\b("
    r"fog|smog|motorway|m-?1|m-?2|m-?3|m-?4|m-?5|m-?11|n-?5|nhmp|"
    r"kkh|karakoram\s+highway|babusar|lowari|"
    r"closed|closure|reopened|reopen|accident|pileup|landslide|snow|blocked|"
    r"flood|flooding|rain|rainfall|cloudburst|monsoon|glacier|glof|heatwave|heatstroke|dengue|drought"
    r")\b",
    re.IGNORECASE,
)

HTML_TAG_RE = re.compile(r"<[^>]+>")


def _clean_summary(text: str | None, max_len: int = 350) -> str:
    if not text:
        return ""
    cleaned = HTML_TAG_RE.sub(" ", text)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned[:max_len]


def parse_entry_pkt(entry: dict[str, Any]) -> datetime | None:
    """Parse an RSS entry's published/updated date into Pakistan Time (Asia/Karachi).

    Returns None if missing or unparseable (caller must skip the item in live mode).
    """
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed:
        try:
            dt_utc = datetime(*parsed[:6], tzinfo=timezone.utc)
            return dt_utc.astimezone(PKT_TZ)
        except (TypeError, ValueError):
            pass
    raw = entry.get("published") or entry.get("updated")
    if raw and isinstance(raw, str):
        try:
            dt = parsedate_to_datetime(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(PKT_TZ)
        except (TypeError, ValueError):
            try:
                dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt.astimezone(PKT_TZ)
            except (TypeError, ValueError):
                pass
    return None


def matches_keywords(title: str, summary: str = "") -> bool:
    """Return True if title or summary matches disruption/weather/highway keywords."""
    combined = f"{title} {summary}".strip()
    return bool(KEYWORD_PATTERN.search(combined))


def fetch_recent_news(
    max_articles: int = 40,
    hours: int = 24,
    feeds: dict[str, str] | None = None,
    db_path: str | Path | None = DEFAULT_DB_PATH,
    now: datetime | None = None,
    timeout: int = 12,
    require_keywords: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Fetch RSS feeds, keep items from the last 24h (PKT), and update source_health.

    In Phase 3, nationwide incident headlines are batched to Gemini (so require_keywords
    defaults to False); items with missing/unparseable dates are skipped.
    """
    active_feeds = feeds or RSS_FEEDS
    now_pkt = (now or datetime.now(timezone.utc)).astimezone(PKT_TZ)
    now_utc_iso = now_pkt.astimezone(timezone.utc).replace(microsecond=0).isoformat()
    cutoff_pkt = now_pkt - timedelta(hours=hours)
    stale_cutoff_pkt = now_pkt - timedelta(hours=12)

    collected: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    feed_status: dict[str, str] = {}

    session = requests.Session()
    session.headers.update({"User-Agent": "Mozilla/5.0 SentinelPK/0.3"})

    try:
        for source_name, feed_url in active_feeds.items():
            try:
                resp = session.get(feed_url, timeout=timeout, stream=True)
                resp.raise_for_status()
                # Limit RSS feed download to 2 MB to prevent memory exhaustion
                content_chunks = []
                bytes_read = 0
                for chunk in resp.iter_content(chunk_size=16384):
                    content_chunks.append(chunk)
                    bytes_read += len(chunk)
                    if bytes_read > 2 * 1024 * 1024:
                        break
                raw_bytes = b"".join(content_chunks)
                parsed = feedparser.parse(raw_bytes)
            except Exception as exc:
                logger.warning("RSS fetch failed for %s (%s): %s", source_name, feed_url, exc)
                feed_status[source_name] = f"error: {exc}"
                if db_path is not None:
                    upsert_source_health(
                        {
                            "source_name": source_name,
                            "feed_url": feed_url,
                            "last_fetch_at": now_utc_iso,
                            "last_success_at": None,
                            "newest_item_at": None,
                            "items_found": 0,
                            "status": "error",
                            "error_message": str(exc)[:200],
                        },
                        db_path=db_path,
                    )
                continue

            newest_dt: datetime | None = None
            feed_items_24h = 0

            for entry in parsed.entries:
                url = (entry.get("link") or "").strip()
                title = (entry.get("title") or "").strip()
                if not url or not title or url in seen_urls:
                    continue

                pub_pkt = parse_entry_pkt(entry)
                if pub_pkt is None:
                    continue  # skip missing/unparseable dates

                if newest_dt is None or pub_pkt > newest_dt:
                    newest_dt = pub_pkt

                if pub_pkt < cutoff_pkt:
                    continue

                summary = _clean_summary(entry.get("summary") or entry.get("description"))
                if require_keywords and not matches_keywords(title, summary):
                    continue

                feed_items_24h += 1
                if db_path is not None and is_article_processed(url, db_path=db_path):
                    continue

                seen_urls.add(url)
                collected.append(
                    {
                        "title": title,
                        "url": url,
                        "source_name": source_name,
                        "published_at": pub_pkt.astimezone(timezone.utc).replace(microsecond=0).isoformat(),
                        "summary": summary,
                        "is_replay": False,
                    }
                )

            is_stale = newest_dt is None or newest_dt < stale_cutoff_pkt
            health_status = "stale" if is_stale else "ok"
            feed_status[source_name] = f"{health_status} ({feed_items_24h} in 24h)"
            if db_path is not None:
                upsert_source_health(
                    {
                        "source_name": source_name,
                        "feed_url": feed_url,
                        "last_fetch_at": now_utc_iso,
                        "last_success_at": now_utc_iso,
                        "newest_item_at": (
                            newest_dt.astimezone(timezone.utc).replace(microsecond=0).isoformat()
                            if newest_dt
                            else None
                        ),
                        "items_found": feed_items_24h,
                        "status": health_status,
                        "error_message": "",
                    },
                    db_path=db_path,
                )
    finally:
        session.close()

    collected.sort(key=lambda a: a["published_at"], reverse=True)
    return collected[:max_articles], feed_status


def fetch_usgs_earthquakes(
    days: int = 7,
    min_magnitude: float = 2.5,
    db_path: str | Path | None = DEFAULT_DB_PATH,
    timeout: int = 12,
) -> list[dict[str, Any]]:
    """Fetch M2.5+ earthquakes in Pakistan bounds from USGS (last 7 days, no Gemini)."""
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=days)
    now_utc_iso = end.replace(microsecond=0).isoformat()

    try:
        resp = requests.get(
            USGS_URL,
            params={
                "format": "geojson",
                "starttime": start.strftime("%Y-%m-%dT%H:%M:%S"),
                "endtime": end.strftime("%Y-%m-%dT%H:%M:%S"),
                "minmagnitude": min_magnitude,
                "minlatitude": 23.5,
                "maxlatitude": 37.5,
                "minlongitude": 60.5,
                "maxlongitude": 78.0,
            },
            headers={"User-Agent": "SentinelPK/0.3"},
            timeout=timeout,
            stream=True,
        )
        resp.raise_for_status()
        raw_content = resp.content
        if len(raw_content) > 5 * 1024 * 1024:
            logger.warning("USGS payload exceeds 5MB limit")
            return []
        features = resp.json().get("features") or []
    except Exception as exc:
        logger.warning("USGS earthquake fetch failed: %s", exc)
        if db_path is not None:
            upsert_source_health(
                {
                    "source_name": "USGS Earthquakes",
                    "feed_url": USGS_URL,
                    "last_fetch_at": now_utc_iso,
                    "last_success_at": None,
                    "newest_item_at": None,
                    "items_found": 0,
                    "status": "error",
                    "error_message": str(exc)[:200],
                },
                db_path=db_path,
            )
        return []

    quakes: list[dict[str, Any]] = []
    newest_iso: str | None = None

    for feat in features:
        props = feat.get("properties") or {}
        coords = (feat.get("geometry") or {}).get("coordinates") or []
        if len(coords) < 2:
            continue
        lon, lat = float(coords[0]), float(coords[1])
        mag = props.get("mag")
        place = props.get("place") or "Pakistan region"
        url = props.get("url") or "https://earthquake.usgs.gov/"
        epoch_ms = props.get("time")
        if epoch_ms is None:
            continue
        pub_iso = datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc).replace(microsecond=0).isoformat()
        if newest_iso is None or pub_iso > newest_iso:
            newest_iso = pub_iso

        quakes.append(
            {
                "usgs_id": feat.get("id") or f"usgs_{epoch_ms}",
                "mag": float(mag) if mag is not None else 0.0,
                "place": place,
                "lat": lat,
                "lon": lon,
                "url": url,
                "published_at": pub_iso,
            }
        )

    if db_path is not None:
        upsert_source_health(
            {
                "source_name": "USGS Earthquakes",
                "feed_url": USGS_URL,
                "last_fetch_at": now_utc_iso,
                "last_success_at": now_utc_iso,
                "newest_item_at": newest_iso,
                "items_found": len(quakes),
                "status": "ok",
                "error_message": "",
            },
            db_path=db_path,
        )
    return quakes


def load_replay_articles(
    max_articles: int = 4,
    db_path: str | Path | None = None,
    replay_path: Path = REPLAY_FILE,
) -> list[dict[str, Any]]:
    """Load real past disruption articles for REPLAY=1 demo mode."""
    if not replay_path.exists():
        return []
    with replay_path.open("r", encoding="utf-8") as f:
        items = json.load(f)

    out: list[dict[str, Any]] = []
    for item in items:
        url = item["url"]
        already = (
            is_article_processed(url, db_path=db_path)
            if db_path is not None
            else is_article_processed(url)
        )
        if already:
            continue
        out.append({**item, "is_replay": True})
        if len(out) >= max_articles:
            break
    return out
