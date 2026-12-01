"""RSS news fetcher and keyword filter for Sentinel PK (Phase 2)."""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import feedparser
import requests

from db import is_article_processed

logger = logging.getLogger(__name__)

# Verified working Pakistani RSS feeds (checked 2026-11-30; Express Tribune returned 403)
RSS_FEEDS: dict[str, str] = {
    "Dawn": "https://www.dawn.com/feeds/home",
    "Geo News": "https://www.geo.tv/rss/5/news",
    "ARY News": "https://arynews.tv/feed/",
    "The News": "https://www.thenews.com.pk/rss/1/7",
}

REPLAY_FILE = Path(__file__).resolve().parent / "data" / "replay_articles.json"

KEYWORD_PATTERN = re.compile(
    r"\b("
    r"fog|smog|motorway|m-?1|m-?2|m-?3|m-?4|m-?5|m-?11|n-?5|nhmp|"
    r"kkh|karakoram\s+highway|babusar|lowari|"
    r"closed|closure|reopened|reopen|accident|pileup|landslide|snow|blocked|flood"
    r")\b",
    re.IGNORECASE,
)

HTML_TAG_RE = re.compile(r"<[^>]+>")


def _clean_summary(text: str | None, max_len: int = 400) -> str:
    if not text:
        return ""
    cleaned = HTML_TAG_RE.sub(" ", text)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned[:max_len]


def _parse_entry_dt(entry: dict[str, Any]) -> datetime | None:
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed:
        try:
            return datetime(*parsed[:6], tzinfo=timezone.utc)
        except (TypeError, ValueError):
            pass
    raw = entry.get("published") or entry.get("updated")
    if raw:
        try:
            dt = parsedate_to_datetime(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except (TypeError, ValueError):
            pass
    return None


def matches_keywords(title: str, summary: str = "") -> bool:
    """Return True if title or summary matches disruption/weather/highway keywords."""
    combined = f"{title} {summary}".strip()
    return bool(KEYWORD_PATTERN.search(combined))


def fetch_recent_news(
    max_articles: int = 10,
    hours: int = 48,
    feeds: dict[str, str] | None = None,
    db_path: str | Path | None = None,
    now: datetime | None = None,
    timeout: int = 12,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Fetch RSS feeds, filter to last 48h + disruption keywords, and skip processed URLs.

    Returns (articles_list, feed_status_dict). Stores ONLY title, url, published_at,
    source_name, and short RSS summary (never full article text).
    """
    active_feeds = feeds or RSS_FEEDS
    current_time = now or datetime.now(timezone.utc)
    cutoff = current_time - timedelta(hours=hours)

    collected: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    feed_status: dict[str, str] = {}

    session = requests.Session()
    session.headers.update({"User-Agent": "SentinelPK/0.2"})

    try:
        for source_name, feed_url in active_feeds.items():
            try:
                resp = session.get(feed_url, timeout=timeout)
                resp.raise_for_status()
                parsed = feedparser.parse(resp.text)
                feed_status[source_name] = f"ok ({len(parsed.entries)} entries)"
            except Exception as exc:
                logger.warning("RSS fetch failed for %s (%s): %s", source_name, feed_url, exc)
                feed_status[source_name] = f"error: {exc}"
                continue

            for entry in parsed.entries:
                url = (entry.get("link") or "").strip()
                title = (entry.get("title") or "").strip()
                if not url or not title or url in seen_urls:
                    continue

                pub_dt = _parse_entry_dt(entry)
                if pub_dt is None or pub_dt < cutoff:
                    continue

                summary = _clean_summary(entry.get("summary") or entry.get("description"))
                if not matches_keywords(title, summary):
                    continue

                if db_path is not None:
                    if is_article_processed(url, db_path=db_path):
                        continue
                elif is_article_processed(url):
                    continue

                seen_urls.add(url)
                collected.append(
                    {
                        "title": title,
                        "url": url,
                        "source_name": source_name,
                        "published_at": pub_dt.replace(microsecond=0).isoformat(),
                        "summary": summary,
                        "is_replay": False,
                    }
                )
    finally:
        session.close()

    collected.sort(key=lambda a: a["published_at"], reverse=True)
    return collected[:max_articles], feed_status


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
