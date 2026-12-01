# PROGRESS.md — Sentinel PK

## Done
- [x] Phase 1: Repo hygiene, 93 Open-Meteo watch points, batch weather fetcher, regional winter rules, SQLite storage, FastAPI `/api/points`, OpenFreeMap Dark HUD
- [x] Phase 2: Google ADK pipeline, `REPLAY=1` mode, 5-attempt backoff + `gemini-flash-lite-latest` fallback, English-only basemap labels
- [x] Phase 3 — `config/severity.json` + `db.py`: Added `incidents`, `source_health`, and `geocode_cache` tables + placeholder severity rules
- [x] Phase 3 — `news.py`: 5 verified RSS feeds (`Dawn`, `ARY News`, `The News`, `Geo News`, `BBC Urdu`), 24h PKT freshness filter, `source_health` tracking, and USGS M2.5+ 7-day earthquake feed (no Gemini)
- [x] Phase 3 — `agents.py`: 20-headline batch classification, `difflib` deduplication, Pakistan geocoding + cache, deterministic severity, 2+ outlet confirmation, EN + Arabic-script Urdu briefing, and Devanagari/URL/number checker
- [x] Phase 3 — `app.py` + `static/index.html`: `/api/incidents`, `/api/sources`, Incidents vs secondary Conditions layer, category/severity filters, National ticker, Source Health panel, Latest Incidents feed, and Live vs Replay Demo toggle
- [x] Phase 3 — `eval/` + `tests/test_phase3.py`: 40-headline labeling CSV (`eval/headlines_to_label.csv`), `eval/run_eval.py`, and full `pytest` suite

## Next
- [ ] Label `eval/headlines_to_label.csv` and run `python eval/run_eval.py`
- [ ] Calibrate thresholds in `config/profiles.json` and `config/severity.json`
- [ ] Deploy & prepare DevFest Pakistan 2026 submission
