"""Phase 3 nationwide incident desk pipeline: batch Gemini classification, dedup, geo, severity & checker."""

from __future__ import annotations

import difflib
import hashlib
import json
import logging
import math
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import requests
from dotenv import load_dotenv
from google import genai
from google.genai import types

from db import (
    DEFAULT_DB_PATH,
    get_cached_geocode,
    log_agent_activity,
    mark_article_processed,
    save_cached_geocode,
    upsert_incident,
)
from fetch_weather import load_watch_points

load_dotenv()

logger = logging.getLogger(__name__)

MODEL_NAME = "gemini-flash-latest"
FALLBACK_MODEL_NAME = "gemini-flash-lite-latest"
RETRY_BACKOFFS = (2, 4, 8, 16, 32)
PRIMARY_ATTEMPTS = 3
BATCH_SIZE = 20
INCIDENT_TTL_HOURS = 24
USGS_TTL_DAYS = 7

GEOCODE_URL = "https://geocoding-api.open-meteo.com/v1/search"
SEVERITY_CONFIG_PATH = Path(__file__).resolve().parent / "config" / "severity.json"
PAKISTAN_OUTLINE_PATH = Path(__file__).resolve().parent / "static" / "pakistan_outline.geojson"
_PK_RINGS_CACHE: list[list[tuple[float, float]]] | None = None


def _load_pakistan_rings() -> list[list[tuple[float, float]]]:
    global _PK_RINGS_CACHE
    if _PK_RINGS_CACHE is not None:
        return _PK_RINGS_CACHE
    with PAKISTAN_OUTLINE_PATH.open("r", encoding="utf-8") as f:
        data = json.load(f)
    rings: list[list[tuple[float, float]]] = []
    for feat in data.get("features") or []:
        geom = feat.get("geometry") or {}
        gtype = geom.get("type")
        coords = geom.get("coordinates") or []
        if gtype == "Polygon" and coords:
            rings.append([(float(x), float(y)) for x, y in coords[0]])
        elif gtype == "MultiPolygon":
            for poly in coords:
                if poly:
                    rings.append([(float(x), float(y)) for x, y in poly[0]])
    _PK_RINGS_CACHE = rings
    return rings


def _point_in_ring(lon: float, lat: float, ring: list[tuple[float, float]]) -> bool:
    inside = False
    n = len(ring)
    j = n - 1
    for i in range(n):
        xi, yi = ring[i]
        xj, yj = ring[j]
        if ((yi > lat) != (yj > lat)) and (lon < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-12) + xi):
            inside = not inside
        j = i
    return inside


def _dist_point_to_segment_km(lon: float, lat: float, x1: float, y1: float, x2: float, y2: float) -> float:
    cos_lat = math.cos(math.radians(lat))
    kx = 111.32 * cos_lat
    ky = 110.574
    px, py = (lon - x1) * kx, (lat - y1) * ky
    dx, dy = (x2 - x1) * kx, (y2 - y1) * ky
    seg_len_sq = dx * dx + dy * dy
    t = max(0.0, min(1.0, (px * dx + py * dy) / seg_len_sq)) if seg_len_sq > 0 else 0.0
    cx, cy = t * dx, t * dy
    return math.hypot(px - cx, py - cy)


def inside_pakistan(lat: float, lon: float, buffer_km: float = 10.0) -> bool:
    """Return True if (lat, lon) is inside Pakistan's outline or within buffer_km of its border."""
    rings = _load_pakistan_rings()
    for ring in rings:
        if _point_in_ring(lon, lat, ring):
            return True
        if buffer_km > 0:
            for i in range(len(ring) - 1):
                x1, y1 = ring[i]
                x2, y2 = ring[i + 1]
                if _dist_point_to_segment_km(lon, lat, x1, y1, x2, y2) <= buffer_km:
                    return True
    return False

DEVANAGARI_RE = re.compile(r"[\u0900-\u097F]")
ROAD_OR_PM_RE = re.compile(r"\b(?:[MN]-?\d+|PM\s*2\.5|M\d+\.\d+)\b", re.IGNORECASE)
NUMBER_RE = re.compile(r"-?\d+(?:\.\d+)?")
NON_ALNUM_RE = re.compile(r"[^a-z0-9\s]+")

EXPLAINER_RE = re.compile(
    r"(?:^\s*(?:what\s+(?:is|are)|why\s+|how\s+|who\s+is\s+|explained\s*:))|"
    r"\b(?:explainer|explained|op-ed|editorial|opinion|health\s+tips)\b",
    re.IGNORECASE,
)

PUBLIC_IMPACT_RE = re.compile(
    r"\b(?:section\s*144|curfew|shutter[\s-]?down|wheel[\s-]?jam|security\s+alert|red\s+alert|evacuat\w+)\b|"
    r"\b(?:roads?|routes?|highways?|motorways?|streets?|bridges?|interchanges?|traffic|trains?|flights?|airports?|metro|markets?|schools?)\b"
    r".*\b(?:closed|closure|closures|blocked|diverted|diversion|suspended|halted|shut|choked|disrupted)\b|"
    r"\b(?:closed|closure|closures|blocked|diverted|diversion|suspended|halted|shut\s+down)\b"
    r".*\b(?:roads?|routes?|highways?|motorways?|streets?|traffic|entry|exit|markets?|transport|services?)\b|"
    r"\b(?:internet|mobile\s+services?|cellular|networks?)\b.*\b(?:shut|shutdown|suspended|blocked|outage|disrupted)\b|"
    r"\b(?:shutdown|suspension)\b.*\b(?:internet|mobile|cellular|transport|markets?)\b",
    re.IGNORECASE,
)

NO_IMPACT_POLITICS_RE = re.compile(
    r"\b(?:slams?|accuses?|blames?|criticis(?:es|ed)|criticiz(?:es|ed)|lashes\s+out|hits\s+back|demands?\s+resignation)\b|"
    r"\b3-?mpo\b|"
    r"\b(?:leader|chief|mna|mpa|senator|minister|ex-pm|former\s+pm|pti|pml-?n|ppp|jui-?f|mqm|anp|jamaat|tlp)\b"
    r".*\b(?:detained|arrested|custody|bail|indicted|remand|disqualified|acquitted|accuses?|slams?)\b|"
    r"\b(?:detained|arrested|custody|bail|indicted|disqualified|accuses?|slams?)\b"
    r".*\b(?:leader|chief|mna|mpa|senator|minister|ex-pm|former\s+pm|pti|pml-?n|ppp|jui-?f|mqm|anp|jamaat|tlp)\b|"
    r"\b(?:by-?polls?|by-?elections?|nomination\s+papers|seat\s+adjustment|cabinet\s+reshuffle|party\s+ticket)\b|"
    r"\b(?:announces?\s+(?:rally|jalsa|march)|to\s+hold\s+(?:rally|jalsa)|addresses?\s+(?:rally|jalsa|workers))\b|"
    r"\b(?:vip|celebrity|actor|actress)\s+visits?\b",
    re.IGNORECASE,
)


def passes_impact_guard(title: str, summary: str = "") -> tuple[bool, str]:
    """Plain-code Part C guard: exclude explainers/opinion and no-impact politics/VIP stories."""
    t = (title or "").strip()
    if EXPLAINER_RE.search(t):
        return False, "explainer_or_opinion"
    combined = f"{t} {(summary or '').strip()}".strip()
    if PUBLIC_IMPACT_RE.search(combined):
        return True, "ok"
    if NO_IMPACT_POLITICS_RE.search(t):
        return False, "political_no_public_impact"
    return True, "ok"

VALID_CATEGORIES = {
    "weather_hazard",
    "road_traffic",
    "earthquake_disaster",
    "accident_fire",
    "security",
    "health",
    "civic",
    "national_milestone",
}

# Built-in Pakistani cities & districts for fast offline geocoding before Open-Meteo fallback
BUILTIN_PK_PLACES: dict[str, tuple[float, float]] = {
    "islamabad": (33.7215, 73.0433),
    "rawalpindi": (33.5973, 73.0479),
    "lahore": (31.5580, 74.3507),
    "karachi": (24.8608, 67.0104),
    "peshawar": (34.0080, 71.5785),
    "quetta": (30.1841, 67.0014),
    "multan": (30.1968, 71.4782),
    "faisalabad": (31.4155, 73.0897),
    "gujranwala": (32.1557, 74.1871),
    "sialkot": (32.4945, 74.5229),
    "hyderabad": (25.3969, 68.3772),
    "sukkur": (27.7032, 68.8589),
    "larkana": (27.5590, 68.2120),
    "bahawalpur": (29.3978, 71.6752),
    "sargodha": (32.0859, 72.6742),
    "abbottabad": (34.1463, 73.2117),
    "mardan": (34.1979, 72.0497),
    "swat": (34.7795, 72.3627),
    "mingora": (34.7795, 72.3627),
    "chitral": (35.8518, 71.7864),
    "gilgit": (35.9187, 74.3125),
    "skardu": (35.2979, 75.6337),
    "muzaffarabad": (34.3700, 73.4708),
    "mirpur": (33.1478, 73.7519),
    "gwadar": (25.1216, 62.3254),
    "turbat": (26.0012, 63.0485),
    "khuzdar": (27.8119, 66.6110),
    "dera ismail khan": (31.8313, 70.9017),
    "dera ghazi khan": (30.0459, 70.6403),
    "rahim yar khan": (28.4199, 70.3035),
    "sahiwal": (30.6660, 73.1019),
    "kasur": (31.1167, 74.4500),
    "sheikhupura": (31.7129, 73.9856),
    "jhelum": (32.9345, 73.7310),
    "attock": (33.7681, 72.3607),
    "chakwal": (32.9328, 72.8630),
    "kohat": (33.5820, 71.4493),
    "bannu": (32.9853, 70.6040),
    "waziristan": (32.9910, 70.0710),
    "kurram": (33.8950, 70.0950),
    "khyber": (34.0950, 71.1500),
    "zhob": (31.3408, 69.4493),
    "sibi": (29.5430, 67.8773),
    "chaman": (30.9210, 66.4597),
    "nawabshah": (26.2394, 68.4037),
    "thatta": (24.7475, 67.9235),
    "badin": (24.6560, 68.8370),
    "jacobabad": (28.2819, 68.4376),
    "kot momin": (32.3076, 73.0318),
    "gojra": (31.1493, 72.6832),
}


def load_severity_config(path: Path = SEVERITY_CONFIG_PATH) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def _strip_json_fences(raw: str) -> str:
    text = (raw or "").strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    return text


def _call_gemini_with_retry(
    prompt: str,
    sleep_fn: Callable[[float], Any] = time.sleep,
    backoffs: tuple[int, ...] = RETRY_BACKOFFS,
    client: Any | None = None,
) -> str:
    """Call Gemini with 5-attempt exponential backoff and flash-lite fallback after 3 failures."""
    api_client = client or genai.Client(http_options=types.HttpOptions(timeout=30000))
    last_exc: Exception | None = None

    for attempt, delay in enumerate(backoffs, start=1):
        model = MODEL_NAME if attempt <= PRIMARY_ATTEMPTS else FALLBACK_MODEL_NAME
        try:
            resp = api_client.models.generate_content(
                model=model,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    temperature=0.1,
                ),
            )
            return resp.text or ""
        except Exception as exc:
            last_exc = exc
            logger.warning("Gemini attempt %d/%d (%s) failed: %s", attempt, len(backoffs), model, exc)
            if attempt < len(backoffs):
                sleep_fn(delay)

    assert last_exc is not None
    raise last_exc


def classify_headlines_batch(
    articles: list[dict[str, Any]],
    call_fn: Callable[[str], str] | None = None,
) -> list[dict[str, Any]]:
    """Classify up to 20 headlines in a single Gemini call."""
    if not articles:
        return []

    items_payload = [
        {
            "index": idx,
            "title": a["title"],
            "summary": a.get("summary", "")[:220],
            "source_name": a["source_name"],
            "published_at": a["published_at"],
        }
        for idx, a in enumerate(articles)
    ]

    prompt = (
        "You are a factual Pakistan incident desk classifier. Judge by PUBLIC IMPACT, not topic. "
        "Given a JSON array of news headlines, return a JSON array with one object per item (same 'index').\n"
        "INCLUDE: disasters/hazards (floods, earthquakes, fog/smog, storms), road/rail/air disruptions, "
        "accidents, fires, collapses, public-safety/security incidents, health alerts, civic disruptions, "
        "and major positive national milestones (science/space).\n"
        "POLITICS / VIP RULE: Include a political or VIP story ONLY if it has a concrete public effect: "
        "roads/routes closed or diverted (protest marches, convoys), Section 144 or curfews, "
        "internet/mobile shutdowns, strikes that stop transport/markets/services, or security alerts "
        "that change what people can do. Treat every party the same with neutral, factual wording.\n"
        "EXCLUDE (set is_incident=false): statements, accusations ('X slams/accuses Y'), arrests or "
        "detentions of party leaders in themselves (e.g. 3-MPO), rally announcements without disruption, "
        "election talk, celebrity/VIP visits, explainers/features ('What is...', 'Why...', 'How...', "
        "'Explained', opinion, general health advice — require a real event that happened), sports, "
        "entertainment, gossip, foreign news.\n"
        "SENSITIVE CONTENT: factual headline-level only; no graphic detail, no speculation, NEVER name suspects.\n"
        "Allowed categories: weather_hazard, road_traffic, earthquake_disaster, accident_fire, "
        "security, health, civic, national_milestone.\n"
        "Allowed status: ongoing, closed, reopened, resolved, unknown.\n"
        "Return ONLY a JSON array of objects with keys:\n"
        '[{"index": 0, "is_incident": true, "country": "Pakistan|other|unknown", '
        '"category": "road_traffic", "location_text": "Lahore", '
        '"status": "closed", "deaths": null, "injured": null, "event_time": "ISO string"}]\n\n'
        f"HEADLINES:\n{json.dumps(items_payload, ensure_ascii=False)}"
    )

    raw = call_fn(prompt) if call_fn is not None else _call_gemini_with_retry(prompt)
    cleaned = _strip_json_fences(raw)
    data = json.loads(cleaned)
    if not isinstance(data, list):
        raise ValueError("Batch classification did not return a JSON list")

    by_idx = {int(item["index"]): item for item in data if isinstance(item, dict) and "index" in item}
    results: list[dict[str, Any]] = []
    for idx, art in enumerate(articles):
        cls = by_idx.get(idx, {})
        cat = str(cls.get("category") or "civic").strip()
        if cat not in VALID_CATEGORIES:
            cat = "civic"
        guard_ok, _ = passes_impact_guard(art["title"], art.get("summary", ""))
        results.append(
            {
                **art,
                "is_incident": bool(cls.get("is_incident")) and guard_ok,
                "country": str(cls.get("country") or "unknown").strip().lower(),
                "category": cat,
                "location_text": (cls.get("location_text") or "").strip(),
                "status": str(cls.get("status") or "unknown").strip().lower(),
                "deaths": cls.get("deaths") if isinstance(cls.get("deaths"), int) else None,
                "injured": cls.get("injured") if isinstance(cls.get("injured"), int) else None,
                "event_time": cls.get("event_time") or art["published_at"],
            }
        )
    return results


def _norm_title(title: str) -> str:
    return NON_ALNUM_RE.sub(" ", title.lower()).strip()


def dedup_incidents(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group items about the same event (difflib title similarity or same location/category within 24h)."""
    groups: list[list[dict[str, Any]]] = []

    for item in items:
        if not item.get("is_incident"):
            continue
        t_norm = _norm_title(item["title"])
        loc_norm = item.get("location_text", "").lower().strip()
        cat = item.get("category", "")
        pub_dt = datetime.fromisoformat(item["published_at"].replace("Z", "+00:00"))

        placed = False
        for grp in groups:
            rep = grp[0]
            rep_dt = datetime.fromisoformat(rep["published_at"].replace("Z", "+00:00"))
            if abs((pub_dt - rep_dt).total_seconds()) > 24 * 3600:
                continue
            sim = difflib.SequenceMatcher(None, t_norm, _norm_title(rep["title"])).ratio()
            rep_loc = rep.get("location_text", "").lower().strip()
            same_loc_cat = bool(loc_norm and rep_loc and loc_norm == rep_loc and cat == rep.get("category"))
            if sim >= 0.55 or (same_loc_cat and sim >= 0.35):
                grp.append(item)
                placed = True
                break
        if not placed:
            groups.append([item])

    merged: list[dict[str, Any]] = []
    for grp in groups:
        rep = grp[0]
        sources = []
        seen_urls = set()
        for g in grp:
            if g["url"] not in seen_urls:
                seen_urls.add(g["url"])
                sources.append(
                    {
                        "name": g["source_name"],
                        "url": g["url"],
                        "published_at": g["published_at"],
                        "title": g["title"],
                    }
                )
        outlets = {s["name"] for s in sources}
        deaths_vals = [g["deaths"] for g in grp if isinstance(g.get("deaths"), int)]
        injured_vals = [g["injured"] for g in grp if isinstance(g.get("injured"), int)]
        key_raw = f"{rep['category']}|{rep.get('location_text', '').lower()}|{_norm_title(rep['title'])[:60]}"
        dedup_key = hashlib.sha1(key_raw.encode("utf-8")).hexdigest()[:20]

        merged.append(
            {
                "dedup_key": dedup_key,
                "title": rep["title"],
                "country": rep.get("country", "unknown"),
                "category": rep["category"],
                "status": rep["status"],
                "location_text": rep.get("location_text", ""),
                "deaths": max(deaths_vals) if deaths_vals else None,
                "injured": max(injured_vals) if injured_vals else None,
                "source_count": len(outlets),
                "confirmed": len(outlets) >= 2,
                "sources": sources,
                "published_at": max(s["published_at"] for s in sources),
                "is_replay": any(g.get("is_replay") for g in grp),
            }
        )
    return merged


def _geocode_open_meteo_pk(place: str, timeout: int = 10) -> tuple[float, float, str] | None:
    try:
        resp = requests.get(
            GEOCODE_URL,
            params={"name": place, "countryCode": "PK", "count": 3, "format": "json"},
            headers={"User-Agent": "SentinelPK/0.3"},
            timeout=timeout,
        )
        resp.raise_for_status()
        results = resp.json().get("results") or []
        if not results:
            return None
        r = results[0]
        return float(r["latitude"]), float(r["longitude"]), str(r.get("name") or place)
    except Exception as exc:
        logger.warning("Open-Meteo geocode failed for '%s': %s", place, exc)
        return None


def geocode_incident_location(
    location_text: str,
    watch_points: list[dict[str, Any]],
    db_path: Path = DEFAULT_DB_PATH,
    geocode_fn: Callable[[str], tuple[float, float, str] | None] | None = _geocode_open_meteo_pk,
) -> dict[str, Any]:
    """Resolve location_text to (lat, lon, national, nearest_point_id)."""
    loc = (location_text or "").strip()
    loc_lower = loc.lower()
    if not loc or loc_lower in {"pakistan", "nationwide", "national", "countrywide", "unknown"}:
        return {"lat": None, "lon": None, "national": True, "nearest_point_id": None}

    lat: float | None = None
    lon: float | None = None

    # 1. Watch points direct match
    for wp in watch_points:
        if loc_lower in wp["name"].lower():
            lat, lon = float(wp["lat"]), float(wp["lon"])
            break

    # 2. Built-in Pakistani cities/districts
    if lat is None:
        for city, coords in BUILTIN_PK_PLACES.items():
            if city in loc_lower or loc_lower in city:
                lat, lon = coords
                break

    # 3. SQLite geocode_cache + Open-Meteo fallback
    if lat is None:
        cached = get_cached_geocode(loc_lower, db_path=db_path)
        if cached is not None:
            lat, lon = cached["lat"], cached["lon"]
        elif geocode_fn is not None:
            res = geocode_fn(loc)
            if res is not None:
                lat, lon, matched = res
                save_cached_geocode(loc_lower, lat, lon, matched, db_path=db_path)
            else:
                save_cached_geocode(loc_lower, None, None, "", db_path=db_path)

    if lat is None or lon is None or not inside_pakistan(lat, lon):
        return {"lat": None, "lon": None, "national": True, "nearest_point_id": None}

    # Find nearest watch point within 50 km for nearby Conditions telemetry
    nearest_id = None
    best_dist = 50.0
    for wp in watch_points:
        d = haversine_km(lat, lon, float(wp["lat"]), float(wp["lon"]))
        if d <= best_dist:
            best_dist = d
            nearest_id = wp["id"]

    return {"lat": lat, "lon": lon, "national": False, "nearest_point_id": nearest_id}


def compute_severity(
    category: str,
    deaths: int | None,
    injured: int | None,
    confirmed: bool,
    status: str = "ongoing",
    mag: float | None = None,
    config: dict[str, Any] | None = None,
) -> str:
    """Deterministic severity mapping from config/severity.json (never model guesswork)."""
    cfg = config or load_severity_config()
    d = deaths or 0
    inj = injured or 0

    crit = cfg.get("critical", {})
    if d >= crit.get("min_deaths", 5) or inj >= crit.get("min_injured", 15):
        return "critical"
    if category == "earthquake_disaster" and mag is not None and mag >= crit.get("earthquake_min_mag", 5.5):
        return "critical"

    if status in cfg.get("resolved_statuses", []) or category in cfg.get("info_categories", []):
        return "info"

    ser = cfg.get("serious", {})
    if d >= ser.get("min_deaths", 1) or inj >= ser.get("min_injured", 1):
        return "serious"
    if category == "earthquake_disaster" and mag is not None and mag >= ser.get("earthquake_min_mag", 4.5):
        return "serious"
    if confirmed and category in ser.get("corroborated_categories", []):
        return "serious"

    return "notable"


def check_incident_card(
    card: dict[str, Any] | None,
    incident: dict[str, Any],
) -> tuple[bool, str]:
    """Plain-code checker: valid source URL, grounded numbers, and NO Devanagari in Urdu text."""
    if not card or not isinstance(card, dict):
        return False, "Empty briefing card"

    reason_en = (card.get("reason_en") or "").strip()
    reason_ur = (card.get("reason_ur") or "").strip()
    if not reason_en or not reason_ur:
        return False, "Missing English or Urdu card text"

    if DEVANAGARI_RE.search(reason_ur):
        return False, "Devanagari script detected in Urdu text"

    sources = incident.get("sources") or []
    if not any((s.get("url") or "").startswith(("http://", "https://")) for s in sources):
        return False, "Missing valid source URL"

    allowed_blob = json.dumps(incident, ensure_ascii=False)
    allowed_nums = set(NUMBER_RE.findall(ROAD_OR_PM_RE.sub(" ", allowed_blob)))
    for field_name, text in (("reason_en", reason_en), ("reason_ur", reason_ur)):
        cleaned = ROAD_OR_PM_RE.sub(" ", text)
        for num in NUMBER_RE.findall(cleaned):
            if num not in allowed_nums and num.lstrip("-") not in allowed_nums:
                return False, f"Ungrounded number '{num}' in {field_name}"

    return True, "ok"


def generate_briefing_batch(
    incidents: list[dict[str, Any]],
    call_fn: Callable[[str], str] | None = None,
) -> dict[str, dict[str, str]]:
    """Generate short English and natural Arabic-script Urdu cards for a batch of incidents."""
    if not incidents:
        return {}

    payload = [
        {
            "dedup_key": inc["dedup_key"],
            "title": inc["title"],
            "category": inc["category"],
            "severity": inc["severity"],
            "status": inc["status"],
            "location_text": inc.get("location_text") or "Pakistan",
            "deaths": inc.get("deaths"),
            "injured": inc.get("injured"),
            "source_count": inc.get("source_count", 1),
        }
        for inc in incidents
    ]

    prompt = (
        "Write neutral, factual 1-sentence alert summaries in English (reason_en) and natural Urdu in Arabic script "
        "(reason_ur, NEVER Devanagari/Hindi) using ONLY the facts and numbers provided. Treat every political party "
        "the same and NEVER name suspects.\n"
        "Return ONLY a JSON array: "
        '[{"dedup_key": "...", "reason_en": "...", "reason_ur": "..."}]\n\n'
        f"INCIDENTS:\n{json.dumps(payload, ensure_ascii=False)}"
    )

    raw = call_fn(prompt) if call_fn is not None else _call_gemini_with_retry(prompt)
    data = json.loads(_strip_json_fences(raw))
    if not isinstance(data, list):
        raise ValueError("Briefing batch did not return a JSON list")
    return {
        str(item["dedup_key"]): {
            "reason_en": str(item.get("reason_en") or ""),
            "reason_ur": str(item.get("reason_ur") or ""),
        }
        for item in data
        if isinstance(item, dict) and "dedup_key" in item
    }


def process_incidents_pipeline(
    articles: list[dict[str, Any]],
    db_path: Path = DEFAULT_DB_PATH,
    classify_fn: Callable[[list[dict[str, Any]]], list[dict[str, Any]]] | None = None,
    brief_fn: Callable[[list[dict[str, Any]]], dict[str, dict[str, str]]] | None = None,
) -> dict[str, Any]:
    """Batch-classify, deduplicate, geocode, score severity, brief, check, and store incidents."""
    stats = {"processed": 0, "incidents_saved": 0, "dropped": 0, "failed_batches": 0}
    drops = {"outside_polygon": 0, "foreign_country": 0, "unknown": 0, "impact_guard": 0}
    if not articles:
        return stats

    watch_points = load_watch_points()
    sev_cfg = load_severity_config()
    now = datetime.now(timezone.utc)
    now_iso = now.replace(microsecond=0).isoformat()
    expires_iso = (now + timedelta(hours=INCIDENT_TTL_HOURS)).replace(microsecond=0).isoformat()

    guarded_articles: list[dict[str, Any]] = []
    for art in articles:
        ok_guard, reason_guard = passes_impact_guard(art["title"], art.get("summary", ""))
        if not ok_guard:
            drops["impact_guard"] += 1
            stats["dropped"] += 1
            stats["processed"] += 1
            mark_article_processed(
                art["url"], art["title"], art["source_name"], art["published_at"],
                reason_guard, db_path=db_path,
            )
        else:
            guarded_articles.append(art)

    classified_incidents: list[dict[str, Any]] = []

    for start in range(0, len(guarded_articles), BATCH_SIZE):
        chunk = guarded_articles[start : start + BATCH_SIZE]
        try:
            cls_items = classify_fn(chunk) if classify_fn is not None else classify_headlines_batch(chunk)
        except Exception as exc:
            stats["failed_batches"] += 1
            logger.warning("Batch classification failed (%d items): %s", len(chunk), exc)
            log_agent_activity(
                "ClassifierBatch",
                f"Batch of {len(chunk)} headlines",
                f"failed (will retry): {exc}",
                db_path=db_path,
            )
            continue

        stats["processed"] += len(chunk)
        inc_count = sum(1 for c in cls_items if c.get("is_incident"))
        log_agent_activity(
            "ClassifierBatch",
            f"Classified {len(chunk)} headlines",
            f"{inc_count} incident(s) in scope",
            db_path=db_path,
        )

        for item in cls_items:
            if not item.get("is_incident"):
                mark_article_processed(
                    item["url"], item["title"], item["source_name"], item["published_at"],
                    "excluded", db_path=db_path,
                )
                continue
            country = str(item.get("country") or "unknown").strip().lower()
            if country == "other":
                drops["foreign_country"] += 1
                stats["dropped"] += 1
                mark_article_processed(
                    item["url"], item["title"], item["source_name"], item["published_at"],
                    "foreign_country", db_path=db_path,
                )
                continue
            classified_incidents.append(item)

    if not classified_incidents:
        total_drops = sum(drops.values())
        if total_drops:
            log_agent_activity(
                "OnlyPakistan",
                f"Filtered {total_drops}",
                f"{drops['foreign_country']} foreign news, {drops['unknown']} unknown, {drops['impact_guard']} impact guard",
                db_path=db_path,
            )
        return stats

    deduped = dedup_incidents(classified_incidents)
    log_agent_activity(
        "Deduplicator",
        f"Grouped {len(classified_incidents)} items",
        f"{len(deduped)} unique incident(s)",
        db_path=db_path,
    )

    geo_kept: list[dict[str, Any]] = []
    for inc in deduped:
        geo = geocode_incident_location(inc["location_text"], watch_points, db_path=db_path)
        country = str(inc.get("country") or "unknown").strip().lower()
        if geo["national"] and country != "pakistan":
            drops["unknown"] += 1
            stats["dropped"] += 1
            for src in inc["sources"]:
                mark_article_processed(
                    src["url"], src["title"], src["name"], src["published_at"],
                    "unknown_location", db_path=db_path,
                )
            continue
        inc.update(geo)
        inc["severity"] = compute_severity(
            inc["category"],
            inc.get("deaths"),
            inc.get("injured"),
            inc["confirmed"],
            status=inc["status"],
            config=sev_cfg,
        )
        geo_kept.append(inc)

    total_drops = sum(drops.values())
    if total_drops:
        log_agent_activity(
            "OnlyPakistan",
            f"Filtered {total_drops}",
            f"{drops['outside_polygon']} outside Pakistan, {drops['foreign_country']} foreign news, "
            f"{drops['unknown']} unknown, {drops['impact_guard']} impact guard",
            db_path=db_path,
        )

    deduped = geo_kept
    if not deduped:
        return stats

    try:
        briefings = brief_fn(deduped) if brief_fn is not None else generate_briefing_batch(deduped)
    except Exception as exc:
        stats["failed_batches"] += 1
        logger.warning("Briefing batch failed: %s", exc)
        log_agent_activity("BriefingAgent", f"Brief {len(deduped)} incidents", f"failed: {exc}", db_path=db_path)
        return stats

    for inc in deduped:
        card = briefings.get(inc["dedup_key"])
        ok, reason = check_incident_card(card, inc)
        if not ok:
            stats["dropped"] += 1
            log_agent_activity("Checker", inc["title"][:60], f"DROPPED: {reason}", db_path=db_path)
            continue

        upsert_incident(
            {
                "dedup_key": inc["dedup_key"],
                "title": inc["title"],
                "category": inc["category"],
                "severity": inc["severity"],
                "status": inc["status"],
                "location_text": inc["location_text"],
                "lat": inc["lat"],
                "lon": inc["lon"],
                "national": inc["national"],
                "nearest_point_id": inc["nearest_point_id"],
                "deaths": inc.get("deaths"),
                "injured": inc.get("injured"),
                "confirmed": inc["confirmed"],
                "source_count": inc["source_count"],
                "sources_json": json.dumps(inc["sources"], ensure_ascii=False),
                "reason_en": card["reason_en"],
                "reason_ur": card["reason_ur"],
                "published_at": inc["published_at"],
                "created_at": now_iso,
                "expires_at": expires_iso,
                "is_replay": inc["is_replay"],
                "active": True,
            },
            db_path=db_path,
        )
        stats["incidents_saved"] += 1
        for src in inc["sources"]:
            mark_article_processed(
                src["url"], src["title"], src["name"], src["published_at"],
                f"saved:{inc['dedup_key']}", db_path=db_path,
            )

    log_agent_activity(
        "Briefing+Checker",
        f"Verified {stats['incidents_saved']}/{len(deduped)} incidents",
        f"dropped={stats['dropped']}",
        db_path=db_path,
    )
    return stats


def sync_usgs_earthquakes(
    quakes: list[dict[str, Any]],
    db_path: Path = DEFAULT_DB_PATH,
) -> int:
    """Persist USGS M2.5+ earthquakes directly as confirmed earthquake_disaster incidents (no Gemini)."""
    if not quakes:
        return 0
    watch_points = load_watch_points()
    sev_cfg = load_severity_config()
    now = datetime.now(timezone.utc)
    now_iso = now.replace(microsecond=0).isoformat()
    expires_iso = (now + timedelta(days=USGS_TTL_DAYS)).replace(microsecond=0).isoformat()

    saved = 0
    outside_drops = 0
    for q in quakes:
        if not inside_pakistan(q["lat"], q["lon"]):
            outside_drops += 1
            continue
        mag = q["mag"]
        sev = compute_severity("earthquake_disaster", None, None, True, mag=mag, config=sev_cfg)
        nearest_id = None
        best_dist = 50.0
        for wp in watch_points:
            d = haversine_km(q["lat"], q["lon"], float(wp["lat"]), float(wp["lon"]))
            if d <= best_dist:
                best_dist = d
                nearest_id = wp["id"]

        upsert_incident(
            {
                "dedup_key": f"usgs_{q['usgs_id']}",
                "title": f"M{mag:.1f} Earthquake — {q['place']}",
                "category": "earthquake_disaster",
                "severity": sev,
                "status": "ongoing",
                "location_text": q["place"],
                "lat": q["lat"],
                "lon": q["lon"],
                "national": False,
                "nearest_point_id": nearest_id,
                "deaths": None,
                "injured": None,
                "confirmed": True,
                "source_count": 1,
                "sources_json": json.dumps(
                    [{"name": "USGS", "url": q["url"], "published_at": q["published_at"], "title": q["place"]}],
                    ensure_ascii=False,
                ),
                "reason_en": f"USGS reported a magnitude {mag:.1f} earthquake near {q['place']}.",
                "reason_ur": f"امریکی جیولوجیکل سروے کے مطابق {q['place']} کے قریب {mag:.1f} شدت کا زلزلہ ریکارڈ کیا گیا۔",
                "published_at": q["published_at"],
                "created_at": now_iso,
                "expires_at": expires_iso,
                "is_replay": False,
                "active": True,
            },
            db_path=db_path,
        )
        saved += 1

    if outside_drops:
        log_agent_activity(
            "OnlyPakistan",
            f"Filtered {outside_drops} USGS quake(s)",
            f"{outside_drops} outside Pakistan",
            db_path=db_path,
        )
    log_agent_activity("USGSFeed", f"Synced {saved} M2.5+ earthquake(s)", "no Gemini used", db_path=db_path)
    return saved


def cleanup_outside_pakistan(db_path: Path = DEFAULT_DB_PATH) -> int:
    """Remove any already-stored incidents outside Pakistan or excluded by the Part C impact guard."""
    from db import get_connection

    removed = 0
    with get_connection(db_path) as conn:
        rows = conn.execute(
            "SELECT id, title, lat, lon FROM incidents"
        ).fetchall()
        bad_ids = [
            r["id"]
            for r in rows
            if (
                (r["lat"] is not None and r["lon"] is not None and not inside_pakistan(float(r["lat"]), float(r["lon"])))
                or not passes_impact_guard(r["title"])[0]
            )
        ]
        if bad_ids:
            placeholders = ",".join("?" for _ in bad_ids)
            conn.execute(f"DELETE FROM incidents WHERE id IN ({placeholders})", bad_ids)
            removed = len(bad_ids)
    return removed
