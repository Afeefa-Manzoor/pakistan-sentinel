"""Google ADK 3-agent sequential pipeline + plain-code checker for Sentinel PK."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import requests
from dotenv import load_dotenv
from google.adk.agents import LlmAgent, SequentialAgent
from google.adk.runners import InMemoryRunner
from google.genai import types

from db import (
    DEFAULT_DB_PATH,
    deactivate_events_for_points,
    get_latest_points_with_status,
    log_agent_activity,
    mark_article_processed,
    save_event,
)
from fetch_weather import load_watch_points

load_dotenv()

logger = logging.getLogger(__name__)

MODEL_NAME = "gemini-flash-latest"
FALLBACK_MODEL_NAME = "gemini-flash-lite-latest"
RETRY_BACKOFFS = (2, 4, 8, 16, 32)
PRIMARY_ATTEMPTS = 3
GEOCODE_URL = "https://geocoding-api.open-meteo.com/v1/search"
MAX_MATCH_DISTANCE_KM = 30.0
EVENT_TTL_HOURS = 12

ROAD_NORMALIZE_RE = re.compile(r"\b([MN])\s*-?\s*(\d+)\b", re.IGNORECASE)
ROAD_OR_PM_RE = re.compile(r"\b(?:[MN]-?\d+|PM\s*2\.5)\b", re.IGNORECASE)
NUMBER_RE = re.compile(r"-?\d+(?:\.\d+)?")


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two lat/lon points in kilometres."""
    r = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def normalize_road(road: str | None) -> str:
    if not road:
        return ""
    m = ROAD_NORMALIZE_RE.search(road)
    if m:
        return f"{m.group(1).upper()}-{m.group(2)}"
    upper = road.strip().upper()
    if "KKH" in upper or "KARAKORAM" in upper:
        return "KKH"
    return upper


def geocode_pk_place(place_name: str, timeout: int = 10) -> tuple[float, float] | None:
    """Fall back to Open-Meteo Geocoding API for a Pakistan place name."""
    try:
        resp = requests.get(
            GEOCODE_URL,
            params={"name": place_name, "countryCode": "PK", "count": 3, "format": "json"},
            headers={"User-Agent": "SentinelPK/0.2"},
            timeout=timeout,
        )
        resp.raise_for_status()
        results = resp.json().get("results") or []
        if not results:
            return None
        return float(results[0]["latitude"]), float(results[0]["longitude"])
    except Exception as exc:
        logger.warning("Geocoding fallback failed for '%s': %s", place_name, exc)
        return None


def match_event_to_points(
    road: str | None,
    place_names: list[str] | None,
    watch_points: list[dict[str, Any]],
    max_distance_km: float = MAX_MATCH_DISTANCE_KM,
    geocode_fn: Callable[[str], tuple[float, float] | None] | None = geocode_pk_place,
) -> list[dict[str, Any]]:
    """Match an event's road and place_names to watch points (rejecting > 30 km matches)."""
    norm_road = normalize_road(road)
    places = [p.strip().lower() for p in (place_names or []) if p and p.strip()]
    matched_by_id: dict[str, dict[str, Any]] = {}

    # 1. Direct name matching against watch_points.csv
    for wp in watch_points:
        wp_name = wp["name"].lower()
        wp_region = wp.get("region", "").lower()
        for place in places:
            if len(place) >= 3 and (place in wp_name or place in wp_region):
                matched_by_id[wp["id"]] = wp
                break

    # 2. Road matching (if road is specified, include road points or filter to road)
    if norm_road:
        road_points = [wp for wp in watch_points if normalize_road(wp.get("road")) == norm_road]
        if matched_by_id:
            # Prefer points that match both place and road if any exist
            both = {pid: wp for pid, wp in matched_by_id.items() if normalize_road(wp.get("road")) == norm_road}
            if both:
                matched_by_id = both
        elif road_points:
            for wp in road_points[:4]:
                matched_by_id[wp["id"]] = wp

    # 3. Geocoding fallback for unmatched place names within 30 km
    if not matched_by_id and geocode_fn is not None:
        for place in places:
            coords = geocode_fn(place)
            if not coords:
                continue
            plat, plon = coords
            best_wp = None
            best_dist = float("inf")
            for wp in watch_points:
                dist = haversine_km(plat, plon, float(wp["lat"]), float(wp["lon"]))
                if dist < best_dist:
                    best_dist = dist
                    best_wp = wp
            if best_wp is not None and best_dist <= max_distance_km:
                matched_by_id[best_wp["id"]] = best_wp

    return list(matched_by_id.values())


def parse_json_block(raw: Any) -> dict[str, Any] | None:
    """Extract a JSON object from LLM output, returning None for null or invalid JSON."""
    if raw is None:
        return None
    if isinstance(raw, dict):
        return raw
    text = str(raw).strip()
    if not text or text.lower() == "null":
        return None
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    if text.lower() == "null":
        return None
    try:
        data = json.loads(text)
        return data if isinstance(data, dict) else None
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start != -1 and end > start:
            try:
                data = json.loads(text[start : end + 1])
                return data if isinstance(data, dict) else None
            except json.JSONDecodeError:
                return None
        return None


def _extract_allowed_numbers(verified: dict[str, Any]) -> set[str]:
    """Collect all numeric tokens present in verified data so checker can verify card text."""
    blob = json.dumps(verified, ensure_ascii=False)
    cleaned = ROAD_OR_PM_RE.sub(" ", blob)
    nums: set[str] = set()
    for token in NUMBER_RE.findall(cleaned):
        nums.add(token)
        try:
            f = abs(float(token))
            nums.add(str(int(f)) if f.is_integer() else f"{f:.1f}")
            # Also allow visibility in km if visibility_m is present
            if f >= 100:
                nums.add(f"{f / 1000.0:.1f}")
                if (f / 1000.0).is_integer():
                    nums.add(str(int(f / 1000.0)))
        except ValueError:
            pass
    return nums


def check_briefing_card(
    card: dict[str, Any] | None,
    verified: dict[str, Any],
    expected_url: str,
) -> tuple[bool, str]:
    """Plain-code checker: verifies source URL exists and all numbers in text match stored data."""
    if not card or not isinstance(card, dict):
        return False, "Empty briefing card"

    src_url = (card.get("source_url") or "").strip()
    if not src_url or not (src_url.startswith("http://") or src_url.startswith("https://")):
        return False, "Missing or invalid source_url"
    if expected_url and src_url != expected_url:
        return False, "source_url does not match article URL"

    reason_en = (card.get("reason_en") or "").strip()
    reason_ur = (card.get("reason_ur") or "").strip()
    if not reason_en or not reason_ur:
        return False, "Missing English or Urdu card text"

    allowed = _extract_allowed_numbers(verified)
    for field_name, text in (("reason_en", reason_en), ("reason_ur", reason_ur)):
        stripped = ROAD_OR_PM_RE.sub(" ", text)
        for num in NUMBER_RE.findall(stripped):
            norm = num.lstrip("-")
            if num not in allowed and norm not in allowed:
                return False, f"Ungrounded number '{num}' in {field_name}"

    return True, "ok"


def _make_lookup_tool(db_path: Path, watch_points: list[dict[str, Any]]):
    status_by_id = {row["id"]: row for row in get_latest_points_with_status(db_path=db_path)}

    def lookup_watch_points_and_weather(road: str = "", place_names: list[str] | None = None) -> dict[str, Any]:
        """Match road and place names to Pakistan watch points and return latest weather telemetry."""
        matched = match_event_to_points(road, place_names or [], watch_points)
        results = []
        for wp in matched[:6]:
            st = status_by_id.get(wp["id"], {})
            results.append(
                {
                    "point_id": wp["id"],
                    "name": wp["name"],
                    "road": wp.get("road", ""),
                    "province": wp.get("province", ""),
                    "visibility_m": st.get("visibility_m"),
                    "temperature_c": st.get("temperature_c"),
                    "humidity_pct": st.get("humidity_pct"),
                    "precipitation_mm": st.get("precipitation_mm"),
                    "wind_kmh": st.get("wind_kmh"),
                    "pm2_5": st.get("pm2_5"),
                    "weather_colour": st.get("obs_colour"),
                    "weather_checked_at": st.get("obs_checked_at"),
                }
            )
        return {"matched_count": len(results), "matches": results}

    return lookup_watch_points_and_weather


def build_sequential_pipeline(
    db_path: Path = DEFAULT_DB_PATH,
    model_name: str = MODEL_NAME,
) -> SequentialAgent:
    """Build the 3-agent ADK SequentialAgent pipeline using the given Gemini model."""
    watch_points = load_watch_points()
    lookup_tool = _make_lookup_tool(db_path, watch_points)

    parser_agent = LlmAgent(
        name="ParserAgent",
        model=model_name,
        instruction=(
            "You are ParserAgent for Sentinel PK. Given a Pakistani news item (title, summary, source_name, "
            "source_url, published_at), decide if it is a real-time transport, road, motorway, mountain pass, "
            "or weather disruption (fog, smog, closure, reopened, accident, landslide, snow, flood).\n"
            "If NOT a real-time disruption, output ONLY: null\n"
            "Otherwise output ONLY valid JSON (no markdown) with keys:\n"
            '{"event_type": "fog|closure|accident|landslide|snow|flood|smog|weather", '
            '"road": "M-2 or N-5 or KKH or empty string", '
            '"place_names": ["list", "of", "places"], '
            '"status": "closed|reopened|accident|warning", '
            '"start_time": "ISO string from published_at", '
            '"source_url": "exact input source_url", '
            '"source_name": "exact input source_name", '
            '"quote": "verbatim phrase under 15 words from the input title/summary"}'
        ),
        output_key="parsed_json",
    )

    verifier_agent = LlmAgent(
        name="VerifierAgent",
        model=model_name,
        tools=[lookup_tool],
        instruction=(
            "You are VerifierAgent. Read parsed_json from state:\n"
            "{parsed_json}\n\n"
            "If parsed_json is null, output ONLY: null\n"
            "Otherwise, call lookup_watch_points_and_weather(road=..., place_names=...) to find matching "
            "watch points and their latest weather observations.\n"
            "Compare the news claim with the weather observation:\n"
            "- Fog/smog closure with low visibility (<=2000m) or high PM2.5 (>=150) -> high confidence (75-95).\n"
            "- Confirmed road closure/accident/landslide from a named source even with clear weather -> confidence 60-75, "
            "and include 'unverified weather' in reason if weather is clear.\n"
            "- If no watch point matches (matched_count == 0), output ONLY: null\n"
            "Output ONLY valid JSON (no markdown) with keys:\n"
            '{"point_ids": ["matched_point_id"], "type": "event_type", "status": "closed|reopened|accident|warning", '
            '"confidence": 0-100, "weather_note": "short comparison using exact numbers from tool output", '
            '"source_name": "...", "source_url": "...", "published_at": "..."}'
        ),
        output_key="verified_json",
    )

    briefing_agent = LlmAgent(
        name="BriefingAgent",
        model=model_name,
        instruction=(
            "You are BriefingAgent. Read verified_json from state:\n"
            "{verified_json}\n\n"
            "If verified_json is null, output ONLY: null\n"
            "Write a short, factual alert card in English (reason_en) and Urdu (reason_ur) using ONLY "
            "facts and numbers present in verified_json and parsed_json. Do NOT invent any cause, road, or number.\n"
            "Output ONLY valid JSON (no markdown) with keys:\n"
            '{"reason_en": "...", "reason_ur": "...", "source_name": "...", "source_url": "..."}'
        ),
        output_key="briefing_json",
    )

    return SequentialAgent(
        name="SentinelPipeline",
        sub_agents=[parser_agent, verifier_agent, briefing_agent],
        description="Sequential Parser -> Verifier -> Briefing pipeline for Pakistan disruptions.",
    )


async def _run_article_async(
    runner: InMemoryRunner,
    article: dict[str, Any],
) -> dict[str, Any]:
    session = await runner.session_service.create_session(app_name="sentinel_pk", user_id="system")
    prompt = json.dumps(
        {
            "title": article["title"],
            "summary": article.get("summary", ""),
            "source_name": article["source_name"],
            "source_url": article["url"],
            "published_at": article["published_at"],
        },
        ensure_ascii=False,
    )
    msg = types.Content(role="user", parts=[types.Part.from_text(text=prompt)])
    async for _ev in runner.run_async(user_id="system", session_id=session.id, new_message=msg):
        pass
    final = await runner.session_service.get_session(
        app_name="sentinel_pk", user_id="system", session_id=session.id
    )
    return dict(final.state) if final else {}


async def _run_with_retry_async(
    article: dict[str, Any],
    primary_runner: Any,
    get_fallback_runner: Callable[[], Any],
    run_fn: Callable[[Any, dict[str, Any]], Any] = _run_article_async,
    sleep_fn: Callable[[float], Any] = asyncio.sleep,
    backoffs: tuple[int, ...] = RETRY_BACKOFFS,
) -> dict[str, Any]:
    """Retry up to 5 times with exponential backoff; fall back to lite model after 3 failures."""
    last_exc: Exception | None = None
    for attempt, delay in enumerate(backoffs, start=1):
        runner = primary_runner if attempt <= PRIMARY_ATTEMPTS else get_fallback_runner()
        try:
            return await run_fn(runner, article)
        except Exception as exc:
            last_exc = exc
            model_used = MODEL_NAME if attempt <= PRIMARY_ATTEMPTS else FALLBACK_MODEL_NAME
            logger.warning(
                "Attempt %d/%d (%s) failed for '%s': %s",
                attempt,
                len(backoffs),
                model_used,
                article["title"][:50],
                exc,
            )
            if attempt < len(backoffs):
                await sleep_fn(delay)
    assert last_exc is not None
    raise last_exc


def process_articles_with_agents(
    articles: list[dict[str, Any]],
    max_articles: int = 10,
    db_path: Path = DEFAULT_DB_PATH,
    run_fn: Callable[[Any, dict[str, Any]], Any] = _run_article_async,
    sleep_fn: Callable[[float], Any] = asyncio.sleep,
) -> dict[str, Any]:
    """Run the 3-agent ADK pipeline on up to max_articles and persist verified events."""
    batch = articles[:max_articles]
    if not batch:
        return {"processed": 0, "events_saved": 0, "reopened": 0, "dropped": 0, "failed": 0}

    primary_pipeline = build_sequential_pipeline(db_path=db_path, model_name=MODEL_NAME)
    primary_runner = InMemoryRunner(agent=primary_pipeline, app_name="sentinel_pk")
    fallback_runner_box: list[Any] = []

    def get_fallback_runner():
        if not fallback_runner_box:
            fb_pipeline = build_sequential_pipeline(db_path=db_path, model_name=FALLBACK_MODEL_NAME)
            fallback_runner_box.append(InMemoryRunner(agent=fb_pipeline, app_name="sentinel_pk"))
        return fallback_runner_box[0]

    stats = {"processed": 0, "events_saved": 0, "reopened": 0, "dropped": 0, "failed": 0}
    now = datetime.now(timezone.utc)
    now_iso = now.replace(microsecond=0).isoformat()
    expires_iso = (now + timedelta(hours=EVENT_TTL_HOURS)).replace(microsecond=0).isoformat()

    async def _run_batch():
        for article in batch:
            stats["processed"] += 1
            title_short = article["title"][:70]
            try:
                state = await _run_with_retry_async(
                    article,
                    primary_runner,
                    get_fallback_runner,
                    run_fn=run_fn,
                    sleep_fn=sleep_fn,
                )
            except Exception as exc:
                stats["failed"] += 1
                logger.warning("ADK pipeline failed after retries for '%s': %s", title_short, exc)
                log_agent_activity("Pipeline", f"Process: {title_short}", f"failed (will retry): {exc}", db_path=db_path)
                continue

            parsed = parse_json_block(state.get("parsed_json"))
            if not parsed:
                log_agent_activity("ParserAgent", title_short, "ignored (not a disruption)", db_path=db_path)
                mark_article_processed(
                    article["url"], article["title"], article["source_name"], article["published_at"],
                    "ignored", db_path=db_path,
                )
                continue

            log_agent_activity(
                "ParserAgent",
                title_short,
                f"{parsed.get('status')} | {parsed.get('road') or 'no road'} | {parsed.get('place_names')}",
                db_path=db_path,
            )

            verified = parse_json_block(state.get("verified_json"))
            if not verified or not verified.get("point_ids"):
                log_agent_activity("VerifierAgent", title_short, "no matching watch point within 30 km", db_path=db_path)
                mark_article_processed(
                    article["url"], article["title"], article["source_name"], article["published_at"],
                    "no_point_match", db_path=db_path,
                )
                continue

            conf = int(verified.get("confidence", 0))
            log_agent_activity(
                "VerifierAgent",
                f"Matched {len(verified['point_ids'])} point(s)",
                f"confidence={conf}, status={verified.get('status')}",
                db_path=db_path,
            )

            # Handle "reopened" immediately
            if str(verified.get("status", "")).lower() == "reopened":
                closed_count = deactivate_events_for_points(verified["point_ids"], db_path=db_path)
                stats["reopened"] += closed_count
                log_agent_activity(
                    "VerifierAgent",
                    f"Reopened: {verified['point_ids']}",
                    f"cleared {closed_count} active event(s)",
                    db_path=db_path,
                )
                mark_article_processed(
                    article["url"], article["title"], article["source_name"], article["published_at"],
                    "reopened", db_path=db_path,
                )
                continue

            briefing = parse_json_block(state.get("briefing_json"))
            ok, reason = check_briefing_card(briefing, verified, article["url"])
            if not ok:
                stats["dropped"] += 1
                log_agent_activity("Checker", title_short, f"DROPPED: {reason}", db_path=db_path)
                mark_article_processed(
                    article["url"], article["title"], article["source_name"], article["published_at"],
                    f"dropped:{reason}", db_path=db_path,
                )
                continue

            log_agent_activity("BriefingAgent", title_short, "EN/UR card verified by Checker", db_path=db_path)
            for pid in verified["point_ids"]:
                save_event(
                    {
                        "point_id": pid,
                        "type": verified.get("type") or parsed.get("event_type") or "disruption",
                        "status": verified.get("status") or parsed.get("status") or "closed",
                        "confidence": conf,
                        "reason_en": briefing["reason_en"],
                        "reason_ur": briefing["reason_ur"],
                        "source_name": article["source_name"],
                        "source_url": article["url"],
                        "published_at": article["published_at"],
                        "created_at": now_iso,
                        "expires_at": expires_iso,
                        "is_replay": bool(article.get("is_replay")),
                        "active": True,
                    },
                    db_path=db_path,
                )
                stats["events_saved"] += 1

            mark_article_processed(
                article["url"], article["title"], article["source_name"], article["published_at"],
                f"saved:{stats['events_saved']}", db_path=db_path,
            )

    asyncio.run(_run_batch())
    return stats
