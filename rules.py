"""Rule-based classification for Sentinel PK watch points.

Weather data alone can NEVER produce 'red' — it caps at 'amber'.
All thresholds live in config/profiles.json (currently PLACEHOLDER values).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "config" / "profiles.json"


def load_profiles(config_path: str | Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Load region profile rules from config/profiles.json."""
    with Path(config_path).open("r", encoding="utf-8") as f:
        return json.load(f)


def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def _is_stale(observation: dict[str, Any], stale_minutes: int, now: datetime) -> bool:
    fetched_dt = _parse_iso(observation.get("fetched_at") or observation.get("observed_at"))
    if fetched_dt is None:
        return True
    age_minutes = (now - fetched_dt).total_seconds() / 60.0
    return age_minutes > stale_minutes


def _format_metrics_summary(obs: dict[str, Any]) -> str:
    parts: list[str] = []
    if obs.get("visibility_m") is not None:
        vis_km = obs["visibility_m"] / 1000.0
        parts.append(f"visibility {vis_km:.1f} km")
    if obs.get("temperature_c") is not None:
        parts.append(f"temp {obs['temperature_c']:.1f}°C")
    if obs.get("humidity_pct") is not None:
        parts.append(f"RH {obs['humidity_pct']:.0f}%")
    if obs.get("wind_kmh") is not None:
        parts.append(f"wind {obs['wind_kmh']:.0f} km/h")
    if obs.get("pm2_5") is not None:
        parts.append(f"PM2.5 {obs['pm2_5']:.0f} µg/m³")
    return ", ".join(parts) if parts else "weather check complete"


def _evaluate_weather_triggers(obs: dict[str, Any], rules: dict[str, Any]) -> list[str]:
    """Check an observation uniformly against a profile's config rules."""
    triggers: list[str] = []
    vis = obs.get("visibility_m")
    hum = obs.get("humidity_pct")
    temp = obs.get("temperature_c")
    precip = obs.get("precipitation_mm")
    wind = obs.get("wind_kmh")
    pm25 = obs.get("pm2_5")

    vis_thresh = rules.get("visibility_amber_m")
    if vis is not None and vis_thresh is not None and vis <= vis_thresh:
        triggers.append(f"low visibility ({vis:.0f} m <= {vis_thresh} m)")

    fog_risk = rules.get("fog_risk")
    if (
        fog_risk
        and vis is not None
        and hum is not None
        and vis <= fog_risk["visibility_m"]
        and hum >= fog_risk["humidity_pct"]
    ):
        triggers.append(
            f"fog risk (visibility {vis:.0f} m, humidity {hum:.0f}%)"
        )

    freeze = rules.get("freezing_precip")
    if (
        freeze
        and temp is not None
        and precip is not None
        and temp <= freeze["max_temp_c"]
        and precip >= freeze["min_precip_mm"]
    ):
        triggers.append(
            f"freezing precipitation ({temp:.1f}°C, {precip:.1f} mm)"
        )

    precip_thresh = rules.get("precip_amber_mm")
    if precip is not None and precip_thresh is not None and precip >= precip_thresh:
        triggers.append(f"precipitation ({precip:.1f} mm >= {precip_thresh} mm)")

    wind_thresh = rules.get("wind_amber_kmh")
    if wind is not None and wind_thresh is not None and wind >= wind_thresh:
        triggers.append(f"high wind ({wind:.0f} km/h >= {wind_thresh} km/h)")

    pm25_thresh = rules.get("pm25_amber_ugm3")
    if pm25 is not None and pm25_thresh is not None and pm25 >= pm25_thresh:
        triggers.append(f"high PM2.5 ({pm25:.0f} µg/m³ >= {pm25_thresh} µg/m³)")

    return triggers


def classify_point(
    point: dict[str, Any],
    observation: dict[str, Any] | None,
    config: dict[str, Any],
    confirmed_event: dict[str, Any] | None = None,
    now: datetime | None = None,
) -> dict[str, str]:
    """Classify a single watch point into green, amber, red, or grey.

    Returns dict with keys: colour, reason, source, checked_at.
    Weather alone caps at 'amber'; 'red' requires a cited confirmed_event.
    """
    current_time = now or datetime.now(timezone.utc)
    checked_at = current_time.replace(microsecond=0).isoformat()

    if confirmed_event:
        confidence = int(confirmed_event.get("confidence", 100))
        source_text = (
            confirmed_event.get("source_name")
            or confirmed_event.get("source")
            or confirmed_event.get("source_url")
            or ""
        ).strip()
        has_source = bool(source_text)
        colour = "red" if (confidence >= 60 and has_source) else "amber"
        return {
            "colour": colour,
            "reason": confirmed_event.get("reason_en") or confirmed_event.get("summary") or "Confirmed disruption reported.",
            "source": source_text or "None",
            "checked_at": confirmed_event.get("published_at") or confirmed_event.get("reported_at") or checked_at,
        }

    stale_minutes = int(config.get("stale_minutes", 45))
    if not observation or _is_stale(observation, stale_minutes, current_time):
        return {
            "colour": "grey",
            "reason": "No recent observation available (missing or stale data).",
            "source": observation.get("source", "None") if observation else "None",
            "checked_at": (observation or {}).get("fetched_at") or checked_at,
        }

    profile_name = point.get("profile", "plains_fog")
    profile_rules = (config.get("profiles") or {}).get(profile_name)
    source = observation.get("source") or "Open-Meteo Forecast API"
    obs_time = observation.get("fetched_at") or checked_at

    if not profile_rules:
        return {
            "colour": "grey",
            "reason": f"Unknown region profile '{profile_name}'.",
            "source": source,
            "checked_at": obs_time,
        }

    triggers = _evaluate_weather_triggers(observation, profile_rules)
    if triggers:
        return {
            "colour": "amber",
            "reason": f"Conditions worsening ({profile_name}): " + "; ".join(triggers) + ".",
            "source": source,
            "checked_at": obs_time,
        }

    summary = _format_metrics_summary(observation)
    return {
        "colour": "green",
        "reason": f"Normal {config.get('season', 'winter')} conditions for {profile_name} ({summary}).",
        "source": source,
        "checked_at": obs_time,
    }
