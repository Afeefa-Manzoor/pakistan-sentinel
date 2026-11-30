"""Unit tests for rules.py regional winter classification."""

from datetime import datetime, timedelta, timezone

from rules import classify_point, load_profiles


NOW = datetime(2026, 11, 30, 6, 0, 0, tzinfo=timezone.utc)


def _obs(**overrides):
    base = {
        "fetched_at": NOW.isoformat(),
        "observed_at": NOW.isoformat(),
        "temperature_c": 18.0,
        "humidity_pct": 55.0,
        "precipitation_mm": 0.0,
        "visibility_m": 10000.0,
        "wind_kmh": 8.0,
        "pm2_5": 35.0,
        "source": "Open-Meteo Forecast + Air Quality API",
    }
    base.update(overrides)
    return base


def test_plains_fog_normal_is_green():
    cfg = load_profiles()
    res = classify_point({"id": "city_lahore", "profile": "plains_fog"}, _obs(), cfg, now=NOW)
    assert res["colour"] == "green"
    assert "plains_fog" in res["reason"]
    assert res["source"] == "Open-Meteo Forecast + Air Quality API"


def test_plains_fog_low_visibility_or_smog_is_amber():
    cfg = load_profiles()
    res_vis = classify_point(
        {"id": "hwy_m2_kot_momin", "profile": "plains_fog"},
        _obs(visibility_m=400.0),
        cfg,
        now=NOW,
    )
    assert res_vis["colour"] == "amber"
    assert "low visibility" in res_vis["reason"]

    res_smog = classify_point(
        {"id": "city_lahore", "profile": "plains_fog"},
        _obs(pm2_5=180.0),
        cfg,
        now=NOW,
    )
    assert res_smog["colour"] == "amber"
    assert "PM2.5" in res_smog["reason"]


def test_plains_fog_risk_combination_is_amber():
    cfg = load_profiles()
    res = classify_point(
        {"id": "hwy_m4_gojra", "profile": "plains_fog"},
        _obs(visibility_m=1500.0, humidity_pct=94.0),
        cfg,
        now=NOW,
    )
    assert res["colour"] == "amber"
    assert "fog risk" in res["reason"]


def test_mountain_cold_dry_stays_green():
    cfg = load_profiles()
    res = classify_point(
        {"id": "city_skardu", "profile": "mountain"},
        _obs(temperature_c=-12.0, precipitation_mm=0.0, visibility_m=25000.0),
        cfg,
        now=NOW,
    )
    assert res["colour"] == "green"


def test_mountain_freezing_precip_is_amber_not_red():
    cfg = load_profiles()
    res = classify_point(
        {"id": "mtn_babusar_pass", "profile": "mountain"},
        _obs(temperature_c=-2.0, precipitation_mm=0.8),
        cfg,
        now=NOW,
    )
    assert res["colour"] == "amber"
    assert "freezing precipitation" in res["reason"]


def test_coastal_and_arid_wind_triggers_amber():
    cfg = load_profiles()
    coastal = classify_point(
        {"id": "city_karachi", "profile": "coastal"},
        _obs(wind_kmh=52.0),
        cfg,
        now=NOW,
    )
    assert coastal["colour"] == "amber"

    arid = classify_point(
        {"id": "city_quetta", "profile": "arid"},
        _obs(wind_kmh=55.0),
        cfg,
        now=NOW,
    )
    assert arid["colour"] == "amber"


def test_weather_alone_never_produces_red():
    cfg = load_profiles()
    extreme = _obs(
        visibility_m=0.0,
        humidity_pct=100.0,
        temperature_c=-30.0,
        precipitation_mm=100.0,
        wind_kmh=200.0,
        pm2_5=999.0,
    )
    for profile in ("plains_fog", "mountain", "coastal", "arid"):
        res = classify_point({"id": "p1", "profile": profile}, extreme, cfg, now=NOW)
        assert res["colour"] == "amber"


def test_missing_or_stale_observation_is_grey():
    cfg = load_profiles()
    missing = classify_point({"id": "p1", "profile": "plains_fog"}, None, cfg, now=NOW)
    assert missing["colour"] == "grey"

    old_time = (NOW - timedelta(minutes=90)).isoformat()
    stale = classify_point(
        {"id": "p1", "profile": "plains_fog"},
        _obs(fetched_at=old_time),
        cfg,
        now=NOW,
    )
    assert stale["colour"] == "grey"


def test_confirmed_event_with_source_makes_red():
    cfg = load_profiles()
    res = classify_point(
        {"id": "hwy_m2_kot_momin", "profile": "plains_fog"},
        _obs(),
        cfg,
        confirmed_event={
            "summary": "M-2 closed at Kot Momin due to dense fog.",
            "source": "NHMP Official Advisory",
            "reported_at": NOW.isoformat(),
        },
        now=NOW,
    )
    assert res["colour"] == "red"
    assert res["source"] == "NHMP Official Advisory"


def test_unknown_profile_is_grey():
    cfg = load_profiles()
    res = classify_point({"id": "p1", "profile": "unknown_zone"}, _obs(), cfg, now=NOW)
    assert res["colour"] == "grey"
