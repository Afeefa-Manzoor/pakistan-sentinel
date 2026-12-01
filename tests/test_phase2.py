"""Phase 2 regression tests updated to Phase 3 incident pipeline API."""

from datetime import datetime, timedelta, timezone

from agents import check_incident_card, geocode_incident_location, process_incidents_pipeline
from db import get_active_events, init_db, is_article_processed, save_event, upsert_points
from news import matches_keywords
from rules import classify_point, load_profiles


NOW = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)


def _sample_watch_points():
    return [
        {
            "id": "hwy_m2_kot_momin",
            "name": "Kot Momin / Salam Interchange (M-2)",
            "type": "highway",
            "region": "Central Punjab",
            "province": "Punjab",
            "lat": 32.30762,
            "lon": 73.03178,
            "road": "M-2",
            "profile": "plains_fog",
            "check": "yes",
        },
        {
            "id": "hwy_m4_gojra",
            "name": "Gojra Interchange (M-4)",
            "type": "highway",
            "region": "Central Punjab",
            "province": "Punjab",
            "lat": 31.14926,
            "lon": 72.68323,
            "road": "M-4",
            "profile": "plains_fog",
            "check": "yes",
        },
    ]


def test_keyword_filter():
    assert matches_keywords("M-2 closed at Kot Momin due to dense fog")
    assert matches_keywords("NHMP warns motorists on N-5 amid smog")
    assert not matches_keywords("Pakistan cricket team announces squad for series")


def test_geocode_matches_watch_point(tmp_path):
    db_file = tmp_path / "geo.db"
    init_db(db_file)
    geo = geocode_incident_location("Kot Momin", _sample_watch_points(), db_path=db_file, geocode_fn=None)
    assert geo["national"] is False
    assert geo["nearest_point_id"] == "hwy_m2_kot_momin"


def test_red_vs_amber_confidence_logic():
    cfg = load_profiles()
    obs = {
        "fetched_at": NOW.isoformat(),
        "visibility_m": 10000.0,
        "temperature_c": 20.0,
        "humidity_pct": 50.0,
        "precipitation_mm": 0.0,
        "wind_kmh": 5.0,
        "pm2_5": 30.0,
        "source": "Open-Meteo Forecast API",
    }
    high_conf = classify_point(
        {"id": "hwy_m2_kot_momin", "profile": "plains_fog"},
        obs,
        cfg,
        confirmed_event={"confidence": 80, "reason_en": "Closed", "source_name": "Dawn", "published_at": NOW.isoformat()},
        now=NOW,
    )
    assert high_conf["colour"] == "red"

    low_conf = classify_point(
        {"id": "hwy_m2_kot_momin", "profile": "plains_fog"},
        obs,
        cfg,
        confirmed_event={"confidence": 45, "reason_en": "Unconfirmed", "source_name": "Dawn", "published_at": NOW.isoformat()},
        now=NOW,
    )
    assert low_conf["colour"] == "amber"


def test_checker_verifies_url_and_numbers():
    url = "https://www.dawn.com/news/999"
    inc = {"sources": [{"name": "Dawn", "url": url}], "deaths": 2}
    ok, _ = check_incident_card(
        {"reason_en": "2 people died on M-2.", "reason_ur": "ایم ٹو پر 2 افراد جاں بحق۔"},
        inc,
    )
    assert ok
    ok_bad, _ = check_incident_card(
        {"reason_en": "47 people died on M-2.", "reason_ur": "ایم ٹو پر 47 افراد جاں بحق۔"},
        inc,
    )
    assert not ok_bad


def test_event_expiry_and_failed_batch(tmp_path):
    db_file = tmp_path / "exp.db"
    init_db(db_file)
    upsert_points(_sample_watch_points(), db_path=db_file)
    save_event(
        {
            "point_id": "hwy_m2_kot_momin",
            "type": "fog",
            "status": "closed",
            "confidence": 85,
            "reason_en": "Expired",
            "reason_ur": "ختم",
            "source_name": "Dawn",
            "source_url": "https://www.dawn.com/1",
            "published_at": NOW.isoformat(),
            "created_at": NOW.isoformat(),
            "expires_at": (NOW - timedelta(hours=1)).isoformat(),
            "is_replay": False,
            "active": True,
        },
        db_path=db_file,
    )
    assert get_active_events(now_iso=NOW.isoformat(), db_path=db_file) == []

    stats = process_incidents_pipeline(
        [{"title": "Fog", "url": "https://www.dawn.com/fail", "source_name": "Dawn", "published_at": NOW.isoformat()}],
        db_path=db_file,
        classify_fn=lambda _c: (_ for _ in ()).throw(RuntimeError("503")),
    )
    assert stats["failed_batches"] == 1
    assert not is_article_processed("https://www.dawn.com/fail", db_path=db_file)
