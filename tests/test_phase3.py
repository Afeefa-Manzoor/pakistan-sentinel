"""Phase 3 pytest suite: batching, dedup, severity, confirmation, Devanagari check, national ticker."""

import json
from datetime import datetime, timedelta, timezone

from agents import (
    check_incident_card,
    compute_severity,
    dedup_incidents,
    geocode_incident_location,
    inside_pakistan,
    process_incidents_pipeline,
    sync_usgs_earthquakes,
)
from db import get_incidents, init_db, is_article_processed
from fetch_weather import load_watch_points


NOW = datetime(2026, 12, 2, 0, 0, 0, tzinfo=timezone.utc)


def test_batch_failure_does_not_mark_processed(tmp_path):
    db_file = tmp_path / "batch_fail.db"
    init_db(db_file)
    articles = [
        {
            "title": "Dense fog closes M-2 near Lahore",
            "url": "https://www.dawn.com/news/1",
            "source_name": "Dawn",
            "published_at": NOW.isoformat(),
            "summary": "Fog",
            "is_replay": False,
        }
    ]

    def fail_batch(_chunk):
        raise RuntimeError("503 UNAVAILABLE")

    stats = process_incidents_pipeline(articles, db_path=db_file, classify_fn=fail_batch)
    assert stats["failed_batches"] == 1
    assert not is_article_processed("https://www.dawn.com/news/1", db_path=db_file)


def test_dedup_and_confirmation_two_outlets():
    items = [
        {
            "is_incident": True,
            "title": "Dense fog closes M-2 motorway near Lahore",
            "url": "https://www.dawn.com/1",
            "source_name": "Dawn",
            "published_at": NOW.isoformat(),
            "category": "road_traffic",
            "location_text": "Lahore",
            "status": "closed",
            "deaths": None,
            "injured": None,
        },
        {
            "is_incident": True,
            "title": "Dense fog forces closure of M-2 motorway near Lahore",
            "url": "https://www.geo.tv/2",
            "source_name": "Geo News",
            "published_at": (NOW + timedelta(hours=1)).isoformat(),
            "category": "road_traffic",
            "location_text": "Lahore",
            "status": "closed",
            "deaths": None,
            "injured": None,
        },
        {
            "is_incident": True,
            "title": "Fire breaks out in Karachi factory",
            "url": "https://arynews.tv/3",
            "source_name": "ARY News",
            "published_at": NOW.isoformat(),
            "category": "accident_fire",
            "location_text": "Karachi",
            "status": "ongoing",
            "deaths": 1,
            "injured": 3,
        },
    ]
    merged = dedup_incidents(items)
    assert len(merged) == 2
    m2 = [m for m in merged if m["location_text"] == "Lahore"][0]
    khi = [m for m in merged if m["location_text"] == "Karachi"][0]
    assert m2["confirmed"] is True
    assert m2["source_count"] == 2
    assert khi["confirmed"] is False
    assert khi["source_count"] == 1


def test_severity_mapping_from_config():
    assert compute_severity("accident_fire", deaths=6, injured=0, confirmed=True) == "critical"
    assert compute_severity("earthquake_disaster", deaths=0, injured=0, confirmed=True, mag=5.8) == "critical"
    assert compute_severity("road_traffic", deaths=1, injured=2, confirmed=False) == "serious"
    assert compute_severity("weather_hazard", deaths=0, injured=0, confirmed=True) == "serious"
    assert compute_severity("civic", deaths=0, injured=0, confirmed=False) == "notable"
    assert compute_severity("national_milestone", deaths=0, injured=0, confirmed=True) == "info"


def test_checker_rejects_devanagari_in_urdu():
    inc = {"sources": [{"name": "Dawn", "url": "https://www.dawn.com/1"}], "deaths": 2}
    bad_card = {
        "reason_en": "2 people died in a road accident.",
        "reason_ur": "सड़क हादसे में 2 लोगों की मौत हो गई।",
    }
    ok, msg = check_incident_card(bad_card, inc)
    assert not ok
    assert "Devanagari" in msg

    good_card = {
        "reason_en": "2 people died in a road accident.",
        "reason_ur": "ٹریفک حادثے میں 2 افراد جاں بحق ہو گئے۔",
    }
    ok2, _ = check_incident_card(good_card, inc)
    assert ok2


def test_national_ticker_rule(tmp_path):
    db_file = tmp_path / "national.db"
    init_db(db_file)
    geo = geocode_incident_location("Pakistan", [], db_path=db_file, geocode_fn=None)
    assert geo["national"] is True
    assert geo["lat"] is None

    articles = [
        {
            "title": "SUPARCO launches new remote sensing satellite",
            "url": "https://www.dawn.com/sat",
            "source_name": "Dawn",
            "published_at": NOW.isoformat(),
            "summary": "National milestone.",
            "is_replay": False,
        }
    ]
    process_incidents_pipeline(
        articles,
        db_path=db_file,
        classify_fn=lambda items: [
            {
                **items[0],
                "is_incident": True,
                "country": "pakistan",
                "category": "national_milestone",
                "location_text": "Pakistan",
                "status": "ongoing",
                "deaths": None,
                "injured": None,
            }
        ],
        brief_fn=lambda incs: {
            incs[0]["dedup_key"]: {
                "reason_en": "Pakistan launched a new remote sensing satellite.",
                "reason_ur": "پاکستان نے نیا ریموٹ سینسنگ سیٹلائٹ لانچ کر دیا۔",
            }
        },
    )
    rows = get_incidents(include_replay=False, now_iso=NOW.isoformat(), db_path=db_file)
    assert len(rows) == 1
    assert rows[0]["national"] == 1
    assert rows[0]["lat"] is None


def test_only_pakistan_watch_points_and_usgs_filter(tmp_path):
    pts = load_watch_points()
    assert len(pts) == 93
    assert all(inside_pakistan(p["lat"], p["lon"], buffer_km=10.0) for p in pts)

    db_file = tmp_path / "usgs_pk.db"
    init_db(db_file)
    quakes = [
        {
            "usgs_id": "afg1",
            "mag": 4.8,
            "place": "51 km SSE of Jurm, Afghanistan",
            "lat": 36.4207,
            "lon": 71.0020,
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/afg1",
            "published_at": NOW.isoformat(),
        },
        {
            "usgs_id": "pk1",
            "mag": 4.2,
            "place": "15 km N of Quetta, Pakistan",
            "lat": 30.25,
            "lon": 67.00,
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/pk1",
            "published_at": NOW.isoformat(),
        },
    ]
    saved = sync_usgs_earthquakes(quakes, db_path=db_file)
    assert saved == 1
    rows = get_incidents(include_replay=False, now_iso=NOW.isoformat(), db_path=db_file)
    assert len(rows) == 1
    assert "Quetta" in rows[0]["title"]


def test_only_pakistan_drops_foreign_news(tmp_path):
    db_file = tmp_path / "foreign_news.db"
    init_db(db_file)
    articles = [
        {
            "title": "Flooding hits Tehran suburbs",
            "url": "https://www.dawn.com/foreign1",
            "source_name": "Dawn",
            "published_at": NOW.isoformat(),
            "summary": "Foreign flood.",
            "is_replay": False,
        }
    ]
    stats = process_incidents_pipeline(
        articles,
        db_path=db_file,
        classify_fn=lambda items: [
            {
                **items[0],
                "is_incident": True,
                "country": "other",
                "category": "weather_hazard",
                "location_text": "Tehran",
                "status": "ongoing",
                "deaths": None,
                "injured": None,
            }
        ],
    )
    assert stats["incidents_saved"] == 0
    assert stats["dropped"] == 1


def test_ranking_order_and_48h_fallback(tmp_path):
    from db import upsert_incident

    db_file = tmp_path / "rank.db"
    init_db(db_file)
    future_exp = (NOW + timedelta(hours=48)).isoformat()

    # 1: notable, unconfirmed, recent
    upsert_incident(
        {
            "dedup_key": "k1",
            "title": "Notable recent",
            "category": "civic",
            "severity": "notable",
            "status": "ongoing",
            "location_text": "Lahore",
            "lat": 31.55,
            "lon": 74.35,
            "national": False,
            "confirmed": False,
            "source_count": 1,
            "sources_json": "[]",
            "reason_en": "EN",
            "reason_ur": "UR",
            "published_at": (NOW - timedelta(hours=1)).isoformat(),
            "created_at": NOW.isoformat(),
            "expires_at": future_exp,
            "is_replay": False,
            "active": True,
        },
        db_path=db_file,
    )
    # 2: critical, confirmed, older (30h ago -> only in 48h window)
    upsert_incident(
        {
            "dedup_key": "k2",
            "title": "Critical 30h ago",
            "category": "accident_fire",
            "severity": "critical",
            "status": "ongoing",
            "location_text": "Karachi",
            "lat": 24.86,
            "lon": 67.01,
            "national": False,
            "confirmed": True,
            "source_count": 2,
            "sources_json": "[]",
            "reason_en": "EN",
            "reason_ur": "UR",
            "published_at": (NOW - timedelta(hours=30)).isoformat(),
            "created_at": NOW.isoformat(),
            "expires_at": future_exp,
            "is_replay": False,
            "active": True,
        },
        db_path=db_file,
    )

    rows_24 = get_incidents(include_replay=False, hours=24, now_iso=NOW.isoformat(), db_path=db_file)
    assert [r["dedup_key"] for r in rows_24] == ["k1"]

    rows_48 = get_incidents(include_replay=False, hours=48, now_iso=NOW.isoformat(), db_path=db_file)
    assert [r["dedup_key"] for r in rows_48] == ["k2", "k1"]


def test_refresh_lock_prevents_overlap():
    import app as app_mod

    assert app_mod._refresh_lock.acquire(blocking=False)
    try:
        res = app_mod.refresh_all_points()
        assert res["skipped"] is True
    finally:
        app_mod._refresh_lock.release()


def test_part_c_impact_classifier_rules_and_guard(tmp_path):
    from agents import passes_impact_guard

    # 1) Arrest/detention of party leader without public disruption -> excluded
    assert passes_impact_guard("JUI-F leader detained under 3-MPO")[0] is False
    # 2) Political accusation -> excluded
    assert passes_impact_guard("MNA accuses former JUI-F chief")[0] is False
    # 3) Explainer / feature -> excluded
    assert passes_impact_guard("What is rhabdomyolysis? Two young marathon deaths spark renewed warning")[0] is False
    # 4) Protest march that closes roads -> included
    assert passes_impact_guard("Roads closed in Islamabad for protest march")[0] is True

    db_file = tmp_path / "part_c.db"
    init_db(db_file)
    headlines = [
        {"title": "JUI-F leader detained under 3-MPO", "url": "https://dawn.com/c1", "source_name": "Dawn", "published_at": NOW.isoformat()},
        {"title": "MNA accuses former JUI-F chief", "url": "https://dawn.com/c2", "source_name": "Dawn", "published_at": NOW.isoformat()},
        {"title": "What is rhabdomyolysis? Two young marathon deaths spark renewed warning", "url": "https://dawn.com/c3", "source_name": "Dawn", "published_at": NOW.isoformat()},
        {"title": "Roads closed in Islamabad for protest march", "url": "https://dawn.com/c4", "source_name": "Dawn", "published_at": NOW.isoformat()},
    ]

    stats = process_incidents_pipeline(
        headlines,
        db_path=db_file,
        classify_fn=lambda items: [
            {
                **it,
                "is_incident": True,
                "country": "pakistan",
                "category": "road_traffic",
                "location_text": "Islamabad",
                "status": "closed",
                "deaths": None,
                "injured": None,
            }
            for it in items
        ],
        brief_fn=lambda incs: {
            inc["dedup_key"]: {
                "reason_en": "Roads in Islamabad were closed due to a protest march.",
                "reason_ur": "احتجاجی مارچ کے باعث اسلام آباد میں سڑکیں بند رہیں۔",
            }
            for inc in incs
        },
    )
    assert stats["dropped"] == 3
    assert stats["incidents_saved"] == 1
    saved = get_incidents(include_replay=False, hours=24, now_iso=NOW.isoformat(), db_path=db_file)
    assert len(saved) == 1
    assert saved[0]["title"] == "Roads closed in Islamabad for protest march"


def test_flood_and_heat_keywords_kept(tmp_path):
    from news import KEYWORD_PATTERN, load_replay_articles, matches_keywords

    # Verify all required keywords are covered
    required_keywords = [
        "flood", "flooding", "rain", "rainfall", "cloudburst", "monsoon",
        "glacier", "GLOF", "landslide", "heatwave", "heatstroke", "dengue", "drought",
    ]
    for kw in required_keywords:
        assert KEYWORD_PATTERN.search(f"Alert regarding {kw} across region") is not None, f"Failed keyword: {kw}"

    # 3 real past flood headlines from replay data
    real_flood_headlines = [
        "Record rain, flash floods and landslides kill dozens across Pakistan",
        "PMD warns of urban flooding as fresh monsoon rains batter major cities",
        "Heavy rain, thunderstorms forecast across Punjab & KP; flood, landslide alert",
    ]
    for title in real_flood_headlines:
        assert matches_keywords(title) is True, f"Real headline not kept: {title}"

    # Verify presence in replay dataset with fresh DB
    test_db = tmp_path / "replay_test.db"
    init_db(test_db)
    replay_items = load_replay_articles(max_articles=20, db_path=test_db)
    matched_replay = [r for r in replay_items if r["title"] in real_flood_headlines]
    assert len(matched_replay) == 3


def test_verifier_tool_selection_by_category():
    from agents import decide_tools_for_incident

    # Earthquake claim -> check_usgs
    eq_inc = {"category": "earthquake_disaster", "title": "M5.2 Earthquake hits Swat"}
    assert decide_tools_for_incident(eq_inc) == ["check_usgs"]

    # Weather claim -> check_weather
    w_inc = {"category": "weather_hazard", "title": "Dense fog shuts down M-2 Motorway"}
    assert decide_tools_for_incident(w_inc) == ["check_weather"]

    # Road / traffic / civic claim -> find_corroboration
    r_inc = {"category": "road_traffic", "title": "Roads blocked in Rawalpindi"}
    assert decide_tools_for_incident(r_inc) == ["find_corroboration"]


def test_verifier_downgrade_on_contradiction(tmp_path):
    from agents import verify_incident_agent

    db_file = tmp_path / "verifier_contra.db"
    init_db(db_file)

    inc = {
        "dedup_key": "fake_quake_1",
        "title": "Severe M7.2 Earthquake destroys city center in Lahore",
        "category": "earthquake_disaster",
        "severity": "critical",
        "location_text": "Lahore",
        "lat": 31.55,
        "lon": 74.35,
        "sources": [{"name": "RumorNews", "url": "https://fake.news/1"}],
    }

    mock_tools = {
        "check_usgs": lambda: {"tool": "check_usgs", "found": False, "evidence": "No USGS M2.5+ earthquake detected within 250 km"}
    }

    def mock_eval_fn(prompt):
        return json.dumps({
            "verdict": "contradicted",
            "confidence": 95,
            "evidence": ["No USGS M2.5+ earthquake detected within 250 km", "Contradicted by data"]
        })

    res = verify_incident_agent(inc, db_path=db_file, call_fn=mock_eval_fn, tools_override=mock_tools)
    assert res["verdict"] == "contradicted"
    assert res["downgraded"] is True
    # Critical should be downgraded to serious
    assert res["new_severity"] == "serious"
    assert any("contradicted" in e.lower() for e in res["evidence"])


def test_verifier_failure_defaults_to_unverified(tmp_path):
    from agents import verify_incident_agent

    db_file = tmp_path / "verifier_fail.db"
    init_db(db_file)

    inc = {
        "dedup_key": "storm_1",
        "title": "Severe storm batters coastal areas",
        "category": "weather_hazard",
        "severity": "serious",
        "location_text": "Karachi",
        "lat": 24.86,
        "lon": 67.01,
        "sources": [{"name": "DailyNews", "url": "https://news.pk/storm"}],
    }

    def failing_fn(prompt):
        raise TimeoutError("Gemini API call timed out after 30000ms")

    mock_tools = {
        "check_weather": lambda: {"tool": "check_weather", "available": True, "evidence": "Weather data check completed"}
    }

    res = verify_incident_agent(inc, db_path=db_file, call_fn=failing_fn, tools_override=mock_tools)
    assert res["verdict"] == "unverified"
    assert res["downgraded"] is False
    assert res["new_severity"] == "serious"


def test_verifier_ispr_official_statement_bypass(tmp_path):
    from agents import verify_incident_agent

    db_file = tmp_path / "verifier_ispr.db"
    init_db(db_file)

    inc = {
        "dedup_key": "sec_1",
        "title": "Security forces conduct IBO in North Waziristan: ISPR",
        "category": "security",
        "severity": "serious",
        "location_text": "North Waziristan",
        "sources": [{"name": "Dawn", "url": "https://dawn.com/ibo"}],
    }

    res = verify_incident_agent(inc, db_path=db_file)
    assert res["verdict"] == "supported"
    assert res["ispr_statement"] is True
    assert "ISPR" in res["evidence"][0]


def test_private_crime_excluded():
    from agents import classify_headlines_batch, passes_impact_guard

    # Real headline example: woman's mysterious death in an insurance (86 lakh rupees) case
    insurance_case = "Woman's mysterious death in an insurance (86 lakh rupees) case"
    ok, reason = passes_impact_guard(insurance_case)
    assert ok is False
    assert reason == "private_crime"

    # Other private disputes
    prop_dispute = "Man shoots brother over property dispute in Multan"
    ok2, reason2 = passes_impact_guard(prop_dispute)
    assert ok2 is False
    assert reason2 == "private_crime"

    # Public-safety alert is kept
    alert_story = "Public-safety alert issued after armed group takes hostages in hospital"
    ok3, _ = passes_impact_guard(alert_story)
    assert ok3 is True

    # Classifier batch verifies guard overrides model is_incident=true
    articles = [
        {
            "title": insurance_case,
            "url": "https://example.com/insurance-case",
            "source_name": "Dawn",
            "published_at": NOW.isoformat(),
            "summary": "Police investigating mysterious death over 86 lakh rupees insurance claim.",
        }
    ]

    def mock_eval(_prompt):
        return json.dumps([{
            "index": 0,
            "is_incident": True,
            "country": "Pakistan",
            "category": "security",
            "location_text": "Lahore",
            "status": "ongoing",
            "deaths": 1,
            "injured": None,
            "event_time": NOW.isoformat(),
        }])

    res = classify_headlines_batch(articles, call_fn=mock_eval)
    assert len(res) == 1
    assert res[0]["is_incident"] is False


def test_counts_consistent(tmp_path):
    from fastapi.testclient import TestClient

    import db
    from app import app
    from db import upsert_incident

    db_file = tmp_path / "counts_test.db"
    init_db(db_file)

    curr_now = datetime.now(timezone.utc)
    base_inc = {
        "title": "Incident",
        "category": "road_traffic",
        "severity": "serious",
        "status": "ongoing",
        "deaths": None,
        "injured": None,
        "source_count": 2,
        "confirmed": 1,
        "sources": [{"name": "Dawn", "url": "https://dawn.com"}],
        "reason_en": "Road closed",
        "reason_ur": "سڑک بند ہے",
        "checker_passed": 1,
        "is_replay": 0,
        "published_at": curr_now.isoformat(),
        "expires_at": (curr_now + timedelta(hours=24)).isoformat(),
    }

    # 3 on map
    for i in range(3):
        upsert_incident({
            **base_inc,
            "dedup_key": f"map_{i}",
            "title": f"Map Incident {i}",
            "lat": 31.5 + i * 0.1,
            "lon": 74.3 + i * 0.1,
            "location_text": f"City {i}",
            "national": 0,
        }, db_path=db_file)

    # 2 national
    for j in range(2):
        upsert_incident({
            **base_inc,
            "dedup_key": f"nat_{j}",
            "title": f"National Incident {j}",
            "lat": None,
            "lon": None,
            "location_text": "Pakistan",
            "national": 1,
            "severity": "notable",
        }, db_path=db_file)

    orig_db = db.DEFAULT_DB_PATH
    try:
        db.DEFAULT_DB_PATH = db_file
        client = TestClient(app)
        resp = client.get("/api/incidents?replay=false&hours=24")
        assert resp.status_code == 200
        data = resp.json()

        assert data["map_count"] == 3
        assert data["national_count"] == 2
        assert data["total"] == 5
        assert len(data["incidents"]) == 3
        assert len(data["national"]) == 2
        assert data["map_count"] + data["national_count"] == data["total"]
        assert sum(data["counts"].values()) == data["total"]
        assert len(data["headlines"]) == 5
    finally:
        db.DEFAULT_DB_PATH = orig_db





