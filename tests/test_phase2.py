"""Phase 2 pytest suite: keyword filter, geo-matching, red/amber logic, checker, expiry & replay."""

from datetime import datetime, timedelta, timezone

from agents import check_briefing_card, match_event_to_points, process_articles_with_agents
from db import (
    get_active_events,
    get_recent_activity,
    init_db,
    is_article_processed,
    save_event,
    upsert_points,
)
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
        {
            "id": "city_karachi",
            "name": "Karachi",
            "type": "city",
            "region": "Sindh Coast",
            "province": "Sindh",
            "lat": 24.8608,
            "lon": 67.0104,
            "road": "",
            "profile": "coastal",
            "check": "no",
        },
    ]


def test_keyword_filter():
    assert matches_keywords("M-2 closed at Kot Momin due to dense fog")
    assert matches_keywords("NHMP warns motorists on N-5 amid smog")
    assert matches_keywords("Babusar Pass blocked after heavy snow and landslide")
    assert matches_keywords("Motorway M-4 reopened for traffic")
    assert not matches_keywords("Pakistan cricket team announces squad for series")
    assert not matches_keywords("Stock market closes higher on Tuesday")


def test_match_event_to_points_direct_and_distance_limit():
    wps = _sample_watch_points()

    direct = match_event_to_points("M-2", ["Kot Momin"], wps, geocode_fn=None)
    assert [p["id"] for p in direct] == ["hwy_m2_kot_momin"]

    # Fallback within ~30 km of Gojra (31.15, 72.68)
    nearby = match_event_to_points("", ["Toba Road"], wps, geocode_fn=lambda _p: (31.12, 72.65))
    assert [p["id"] for p in nearby] == ["hwy_m4_gojra"]

    # Fallback > 30 km away (e.g., Quetta ~30.18, 67.00) must be rejected
    far = match_event_to_points("", ["Remote Spot"], wps, geocode_fn=lambda _p: (30.18, 67.00))
    assert far == []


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
        confirmed_event={
            "confidence": 80,
            "reason_en": "M-2 closed due to dense fog.",
            "source_name": "Dawn",
            "source_url": "https://www.dawn.com/news/123",
            "published_at": NOW.isoformat(),
        },
        now=NOW,
    )
    assert high_conf["colour"] == "red"

    low_conf = classify_point(
        {"id": "hwy_m2_kot_momin", "profile": "plains_fog"},
        obs,
        cfg,
        confirmed_event={
            "confidence": 45,
            "reason_en": "Unconfirmed closure report.",
            "source_name": "Dawn",
            "source_url": "https://www.dawn.com/news/123",
            "published_at": NOW.isoformat(),
        },
        now=NOW,
    )
    assert low_conf["colour"] == "amber"

    no_source = classify_point(
        {"id": "hwy_m2_kot_momin", "profile": "plains_fog"},
        obs,
        cfg,
        confirmed_event={"confidence": 90, "reason_en": "Closure"},
        now=NOW,
    )
    assert no_source["colour"] == "amber"


def test_checker_verifies_url_and_numbers():
    url = "https://www.dawn.com/news/999"
    verified = {
        "confidence": 85,
        "visibility_m": 200,
        "source_url": url,
    }

    valid_card = {
        "reason_en": "M-2 closed at Kot Momin; visibility 200 m (confidence 85).",
        "reason_ur": "کوٹ مومن پر ایم ٹو دھند کی وجہ سے بند، حدِ نگاہ 200 میٹر ہے۔",
        "source_url": url,
    }
    ok, msg = check_briefing_card(valid_card, verified, url)
    assert ok, msg

    bad_url = {**valid_card, "source_url": "not-a-url"}
    ok_url, _ = check_briefing_card(bad_url, verified, url)
    assert not ok_url

    invented_num = {
        **valid_card,
        "reason_en": "M-2 closed after 47 vehicle pileup.",
    }
    ok_num, msg_num = check_briefing_card(invented_num, verified, url)
    assert not ok_num
    assert "47" in msg_num


def test_event_expiry_and_reopened_clearing(tmp_path):
    db_file = tmp_path / "test.db"
    init_db(db_file)
    upsert_points(_sample_watch_points(), db_path=db_file)

    past_exp = (NOW - timedelta(hours=1)).replace(microsecond=0).isoformat()
    future_exp = (NOW + timedelta(hours=12)).replace(microsecond=0).isoformat()

    save_event(
        {
            "point_id": "hwy_m2_kot_momin",
            "type": "fog",
            "status": "closed",
            "confidence": 85,
            "reason_en": "Expired closure",
            "reason_ur": "ختم شدہ الرٹ",
            "source_name": "Dawn",
            "source_url": "https://www.dawn.com/1",
            "published_at": NOW.isoformat(),
            "created_at": NOW.isoformat(),
            "expires_at": past_exp,
            "is_replay": False,
            "active": True,
        },
        db_path=db_file,
    )
    save_event(
        {
            "point_id": "hwy_m4_gojra",
            "type": "fog",
            "status": "closed",
            "confidence": 80,
            "reason_en": "Active closure",
            "reason_ur": "فعال الرٹ",
            "source_name": "Geo News",
            "source_url": "https://www.geo.tv/2",
            "published_at": NOW.isoformat(),
            "created_at": NOW.isoformat(),
            "expires_at": future_exp,
            "is_replay": True,
            "active": True,
        },
        db_path=db_file,
    )

    active = get_active_events(now_iso=NOW.isoformat(), db_path=db_file)
    assert len(active) == 1
    assert active[0]["point_id"] == "hwy_m4_gojra"
    assert active[0]["is_replay"] == 1


def test_failed_gemini_calls_not_marked_processed_and_fallback_used(tmp_path):
    db_file = tmp_path / "retry_test.db"
    init_db(db_file)
    upsert_points(_sample_watch_points(), db_path=db_file)

    article = {
        "title": "Dense fog closes M-2 at Kot Momin",
        "url": "https://www.dawn.com/news/retry-case",
        "source_name": "Dawn",
        "published_at": NOW.isoformat(),
        "summary": "Dense fog closed M-2 near Kot Momin.",
        "is_replay": True,
    }

    models_seen = []
    sleeps = []

    async def always_503(runner, _art):
        models_seen.append(runner.agent.sub_agents[0].model)
        raise RuntimeError("503 UNAVAILABLE")

    async def fake_sleep(sec):
        sleeps.append(sec)

    stats = process_articles_with_agents(
        [article],
        db_path=db_file,
        run_fn=always_503,
        sleep_fn=fake_sleep,
    )

    assert stats["failed"] == 1
    assert stats["events_saved"] == 0
    assert models_seen == [
        "gemini-flash-latest",
        "gemini-flash-latest",
        "gemini-flash-latest",
        "gemini-flash-lite-latest",
        "gemini-flash-lite-latest",
    ]
    assert sleeps == [2, 4, 8, 16]
    assert not is_article_processed(article["url"], db_path=db_file)
    activity = get_recent_activity(limit=5, db_path=db_file)
    assert any("failed (will retry)" in a["result"] for a in activity)

