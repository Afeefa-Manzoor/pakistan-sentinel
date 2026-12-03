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


def test_location_precision_rules(tmp_path):
    from fastapi.testclient import TestClient

    import db
    from app import app
    from db import upsert_incident

    db_file = tmp_path / "precision.db"
    init_db(db_file)
    wps = load_watch_points()

    # Province-level MUST never pin to a city even if geocoder would return a bad match
    prov_geo = geocode_incident_location(
        "Punjab",
        wps,
        db_path=db_file,
        geocode_fn=lambda _: (26.14366, 68.96088, "Punjab"),
    )
    assert prov_geo["location_precision"] == "province"
    assert prov_geo["national"] is True
    assert prov_geo["lat"] is None

    # District-level resolves with district precision
    dist_geo = geocode_incident_location("Washuk district, Balochistan", wps, db_path=db_file, geocode_fn=None)
    assert dist_geo["location_precision"] == "district"
    assert dist_geo["national"] is False
    assert dist_geo["lat"] is not None

    # City-level resolves as city
    city_geo = geocode_incident_location("Lahore", wps, db_path=db_file, geocode_fn=None)
    assert city_geo["location_precision"] == "city"
    assert city_geo["national"] is False

    # Highway / interchange resolves as exact
    exact_geo = geocode_incident_location("Kot Momin", wps, db_path=db_file, geocode_fn=None)
    assert exact_geo["location_precision"] == "exact"
    assert exact_geo["national"] is False

    # API keeps province/unknown unpinned in national_items even if lat/lon were stored
    curr_now = datetime.now(timezone.utc)
    upsert_incident(
        {
            "dedup_key": "prov_bug",
            "title": "Fog closes motorways across Punjab",
            "category": "weather_hazard",
            "severity": "serious",
            "status": "ongoing",
            "location_text": "Punjab",
            "location_precision": "province",
            "lat": 26.14,
            "lon": 68.96,
            "national": 0,
            "sources": [{"name": "Dawn", "url": "https://dawn.com/p1"}],
            "reason_en": "Fog",
            "reason_ur": "دھند",
            "published_at": curr_now.isoformat(),
            "expires_at": (curr_now + timedelta(hours=24)).isoformat(),
        },
        db_path=db_file,
    )
    orig_db = db.DEFAULT_DB_PATH
    try:
        db.DEFAULT_DB_PATH = db_file
        data = TestClient(app).get("/api/incidents").json()
        assert data["map_count"] == 0
        assert data["national_count"] == 1
        assert data["national"][0]["lat"] is None
        assert data["national"][0]["location_precision"] == "province"
    finally:
        db.DEFAULT_DB_PATH = orig_db


def test_ambiguous_name_handling_and_wrong_match_guards(tmp_path):
    db_file = tmp_path / "ambig.db"
    init_db(db_file)
    wps = load_watch_points()

    # Ambiguous geocoder candidates in two provinces, NO province hint in headline -> unlocated
    ambiguous_candidates = [
        {"name": "Fatehpur", "latitude": 31.18, "longitude": 71.21, "admin1": "Punjab", "feature_code": "PPL"},
        {"name": "Fatehpur", "latitude": 28.44, "longitude": 67.61, "admin1": "Balochistan", "feature_code": "PPL"},
    ]
    geo_ambig = geocode_incident_location(
        "Fatehpur",
        wps,
        db_path=db_file,
        geocode_fn=lambda _: ambiguous_candidates,
        headline="Flash flood damages bridge in Fatehpur",
    )
    assert geo_ambig["national"] is True
    assert geo_ambig["lat"] is None
    assert geo_ambig["location_precision"] == "unknown"

    # Same ambiguous candidates, WITH province hint in headline -> picks Balochistan candidate
    geo_disambig = geocode_incident_location(
        "Fatehpur",
        wps,
        db_path=db_file,
        geocode_fn=lambda _: ambiguous_candidates,
        headline="Flash flood damages bridge in Balochistan's Fatehpur",
    )
    assert geo_disambig["national"] is False
    assert geo_disambig["lat"] == 28.44
    assert geo_disambig["lon"] == 67.61

    # Geocoder candidate outside Pakistan must be rejected
    outside_only = [
        {"name": "Kabul", "latitude": 34.55, "longitude": 69.20, "admin1": "Kabul", "feature_code": "PPLC"},
    ]
    geo_out = geocode_incident_location("Kabul", wps, db_path=db_file, geocode_fn=lambda _: outside_only)
    assert geo_out["national"] is True
    assert geo_out["lat"] is None

    # Built-in places / watch points preferred over geocoder (geocoder not called)
    called = False

    def fail_if_called(_):
        nonlocal called
        called = True
        return []

    geo_builtin = geocode_incident_location("Multan", wps, db_path=db_file, geocode_fn=fail_if_called)
    assert called is False
    assert geo_builtin["national"] is False
    assert geo_builtin["location_precision"] == "city"


def test_window_filter_asia_karachi_and_unparseable_dates(tmp_path):
    from db import upsert_incident
    from news import parse_entry_pkt

    # Unparseable / missing date must return None
    assert parse_entry_pkt({}) is None
    assert parse_entry_pkt({"published": "not-a-real-date"}) is None
    assert parse_entry_pkt({"published": "Thu, 03 Dec 2026 08:00:00 +0000"}) is not None

    db_file = tmp_path / "window_pkt.db"
    init_db(db_file)
    # 13:00 PKT = 08:00 UTC
    now_iso = "2026-12-03T13:00:00+05:00"
    future_exp = "2026-12-05T13:00:00+05:00"

    upsert_incident(
        {
            "dedup_key": "recent_4h",
            "title": "Recent 4h incident",
            "category": "road_traffic",
            "severity": "notable",
            "status": "closed",
            "location_text": "Lahore",
            "location_precision": "city",
            "lat": 31.55,
            "lon": 74.35,
            "national": 0,
            "sources": [{"name": "Dawn", "url": "https://dawn.com/r4"}],
            "reason_en": "Closed",
            "reason_ur": "بند",
            "published_at": "2026-12-03T09:00:00+05:00",
            "expires_at": future_exp,
        },
        db_path=db_file,
    )
    upsert_incident(
        {
            "dedup_key": "older_10h",
            "title": "Older 10h incident",
            "category": "road_traffic",
            "severity": "notable",
            "status": "closed",
            "location_text": "Multan",
            "location_precision": "city",
            "lat": 30.19,
            "lon": 71.47,
            "national": 0,
            "sources": [{"name": "Dawn", "url": "https://dawn.com/r10"}],
            "reason_en": "Closed",
            "reason_ur": "بند",
            "published_at": "2026-12-03T03:00:00+05:00",
            "expires_at": future_exp,
        },
        db_path=db_file,
    )
    upsert_incident(
        {
            "dedup_key": "bad_date",
            "title": "Corrupt date incident",
            "category": "road_traffic",
            "severity": "notable",
            "status": "closed",
            "location_text": "Karachi",
            "location_precision": "city",
            "lat": 24.86,
            "lon": 67.01,
            "national": 0,
            "sources": [{"name": "Dawn", "url": "https://dawn.com/bad"}],
            "reason_en": "Closed",
            "reason_ur": "بند",
            "published_at": "not-a-date",
            "expires_at": future_exp,
        },
        db_path=db_file,
    )

    rows_6h = get_incidents(include_replay=False, hours=6, now_iso=now_iso, db_path=db_file)
    assert [r["dedup_key"] for r in rows_6h] == ["recent_4h"]

    rows_24h = get_incidents(include_replay=False, hours=24, now_iso=now_iso, db_path=db_file)
    assert [r["dedup_key"] for r in rows_24h] == ["recent_4h", "older_10h"]


def test_replay_off_by_default(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    import db
    from app import app
    from db import upsert_incident

    monkeypatch.delenv("REPLAY", raising=False)
    db_file = tmp_path / "replay_default.db"
    init_db(db_file)

    curr_now = datetime.now(timezone.utc)
    upsert_incident(
        {
            "dedup_key": "replay_only",
            "title": "Past 2022 flood",
            "category": "weather_hazard",
            "severity": "critical",
            "status": "ongoing",
            "location_text": "Pakistan",
            "location_precision": "unknown",
            "national": 1,
            "sources": [{"name": "Dawn", "url": "https://dawn.com/old"}],
            "reason_en": "Past flood",
            "reason_ur": "پرانا سیلاب",
            "published_at": "2022-08-26T12:00:00+00:00",
            "expires_at": (curr_now + timedelta(hours=24)).isoformat(),
            "is_replay": 1,
        },
        db_path=db_file,
    )

    orig_db = db.DEFAULT_DB_PATH
    try:
        db.DEFAULT_DB_PATH = db_file
        client = TestClient(app)
        assert client.get("/api/health").json()["replay_mode"] is False
        live_res = client.get("/api/incidents").json()
        assert live_res["replay"] is False
        assert live_res["total"] == 0

        rep_res = client.get("/api/incidents?replay=true").json()
        assert rep_res["replay"] is True
        assert rep_res["total"] == 1
    finally:
        db.DEFAULT_DB_PATH = orig_db


def test_place_radius_filters_and_time_filter(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    import app as app_mod
    import db
    from agents import filter_incidents_by_radius
    from app import app
    from db import upsert_incident

    db_file = tmp_path / "place_radius.db"
    init_db(db_file)
    curr_now = datetime.now(timezone.utc)
    future_exp = (curr_now + timedelta(hours=72)).isoformat()

    # Center: Lahore (31.5580, 74.3507)
    # 1) ~0 km away, 2h ago
    upsert_incident(
        {
            "dedup_key": "lhr_near",
            "title": "Lahore smog closure 2h ago",
            "category": "weather_hazard",
            "severity": "serious",
            "status": "ongoing",
            "location_text": "Lahore",
            "location_precision": "city",
            "lat": 31.5580,
            "lon": 74.3507,
            "national": 0,
            "sources": [{"name": "Dawn", "url": "https://dawn.com/l1"}],
            "reason_en": "Smog in Lahore",
            "reason_ur": "لاہور میں اسموگ",
            "published_at": (curr_now - timedelta(hours=2)).isoformat(),
            "expires_at": future_exp,
        },
        db_path=db_file,
    )
    # 2) ~36 km away (Sheikhupura: 31.7129, 73.9856) -> outside 30km, inside 50km, 10h ago
    upsert_incident(
        {
            "dedup_key": "skp_40km",
            "title": "Sheikhupura fog 10h ago",
            "category": "road_traffic",
            "severity": "notable",
            "status": "closed",
            "location_text": "Sheikhupura",
            "location_precision": "city",
            "lat": 31.7129,
            "lon": 73.9856,
            "national": 0,
            "sources": [{"name": "Geo News", "url": "https://geo.tv/s1"}],
            "reason_en": "Fog near Sheikhupura",
            "reason_ur": "شیخوپورہ کے قریب دھند",
            "published_at": (curr_now - timedelta(hours=10)).isoformat(),
            "expires_at": future_exp,
        },
        db_path=db_file,
    )
    # 3) ~18 km away (Kasur? Actually ~49km, let's use Muridke 31.8026, 74.2577 -> ~28.6km), 36h ago (48h window only)
    upsert_incident(
        {
            "dedup_key": "mrd_36h",
            "title": "Muridke traffic 36h ago",
            "category": "road_traffic",
            "severity": "notable",
            "status": "ongoing",
            "location_text": "Muridke",
            "location_precision": "city",
            "lat": 31.8026,
            "lon": 74.2577,
            "national": 0,
            "sources": [{"name": "ARY News", "url": "https://arynews.tv/m1"}],
            "reason_en": "Traffic at Muridke",
            "reason_ur": "مریدکے میں ٹریفک",
            "published_at": (curr_now - timedelta(hours=36)).isoformat(),
            "expires_at": future_exp,
        },
        db_path=db_file,
    )

    all_24 = get_incidents(hours=24, db_path=db_file)
    r30 = filter_incidents_by_radius(31.5580, 74.3507, all_24, radius_km=30.0)
    r50 = filter_incidents_by_radius(31.5580, 74.3507, all_24, radius_km=50.0)
    assert [x["dedup_key"] for x in r30] == ["lhr_near"]
    assert {x["dedup_key"] for x in r50} == {"lhr_near", "skp_40km"}

    monkeypatch.setattr(
        app_mod,
        "fetch_weather_for_coords",
        lambda lat, lon, timeout=8: {
            "temperature_c": 18.0,
            "precipitation_mm": 0.0,
            "visibility_m": 6000.0,
            "pm2_5": 165.0,
            "source": "mock",
        },
    )

    orig_db = db.DEFAULT_DB_PATH
    try:
        db.DEFAULT_DB_PATH = db_file
        client = TestClient(app)

        # 6h window: only lhr_near
        res_6 = client.get("/api/place?q=Lahore&hours=6").json()
        assert len(res_6["incidents_30km"]) == 1
        assert len(res_6["reports_50km"]) == 1
        assert "1 incident within 30 km in the last 6h" == res_6["summary"]

        # 24h window: 1 in 30km, 2 in 50km
        res_24 = client.get("/api/place?q=Lahore&hours=24").json()
        assert len(res_24["incidents_30km"]) == 1
        assert len(res_24["reports_50km"]) == 2
        assert len(res_24["nearest_watch_points"]) == 3

        # 48h window: 2 in 30km (lhr_near + mrd_36h), 3 in 50km
        res_48 = client.get("/api/place?q=Lahore&hours=48").json()
        assert len(res_48["incidents_30km"]) == 2
        assert len(res_48["reports_50km"]) == 3

        # Remote place with no incidents (Gwadar) -> empty disclaimer
        res_gwd = client.get("/api/place?q=Gwadar&hours=24").json()
        assert len(res_gwd["incidents_30km"]) == 0
        assert len(res_gwd["reports_50km"]) == 0
        assert "No reports found in our sources." in res_gwd["summary"]
    finally:
        db.DEFAULT_DB_PATH = orig_db


def test_healthz_cron_cycle_and_env_db_path(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    import app as app_mod
    import db
    from app import app

    custom_db = tmp_path / "env_configured.db"
    monkeypatch.setenv("DB_PATH", str(custom_db))
    assert db.resolve_db_path() == custom_db
    init_db()
    assert custom_db.exists()

    client = TestClient(app)
    hz = client.get("/healthz")
    assert hz.status_code == 200
    assert hz.json()["status"] == "ok"

    # Search query length validation (> 80 chars rejected with 422)
    long_q = "a" * 85
    assert client.get(f"/api/place?q={long_q}").status_code == 422

    # /api/cycle rejects when CRON_SECRET missing or mismatched
    monkeypatch.setenv("CRON_SECRET", "top-secret-token")
    assert client.post("/api/cycle").status_code == 401
    assert client.post("/api/cycle", headers={"X-Cron-Secret": "wrong"}).status_code == 401

    called = {"count": 0}
    monkeypatch.setattr(app_mod, "refresh_all_points", lambda: called.__setitem__("count", called["count"] + 1))

    res_ok = client.post("/api/cycle", headers={"X-Cron-Secret": "top-secret-token"})
    assert res_ok.status_code == 202
    assert res_ok.json()["status"] == "accepted"


def test_timezone_consistency_and_hours_ago(tmp_path):
    """Test backend zoneinfo and ISO string parsing for consistent Asia/Karachi time."""
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo
    from db import PKT_TZ, _parse_iso_pkt, log_agent_activity, get_recent_activity

    test_db = tmp_path / "tz_test.db"
    init_db(test_db)

    # UTC to PKT conversion (+5)
    utc_dt = datetime(2026, 12, 3, 10, 30, 0, tzinfo=timezone.utc)
    pkt_dt = utc_dt.astimezone(PKT_TZ)
    assert pkt_dt.hour == 15
    assert pkt_dt.minute == 30

    # Parse ISO with and without Z
    parsed_z = _parse_iso_pkt("2026-12-03T10:30:00Z")
    assert parsed_z is not None and parsed_z.hour == 15 and parsed_z.minute == 30

    parsed_offset = _parse_iso_pkt("2026-12-03T10:30:00+00:00")
    assert parsed_offset is not None and parsed_offset.hour == 15 and parsed_offset.minute == 30

    log_agent_activity("TestAgent", "Test action", "Test result", db_path=test_db)
    activity = get_recent_activity(1, db_path=test_db)
    assert len(activity) == 1
    # created_at is valid ISO with UTC (+00:00 or valid ISO)
    created_str = activity[0]["created_at"]
    dt = datetime.fromisoformat(created_str.replace("Z", "+00:00"))
    assert dt.astimezone(ZoneInfo("Asia/Karachi")).tzinfo.key == "Asia/Karachi"









