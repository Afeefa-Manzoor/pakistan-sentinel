# PROGRESS.md — Sentinel PK

## Done
- [x] Phase 1: Repo hygiene, 93 Open-Meteo watch points, batch weather fetcher, regional winter rules, SQLite storage, FastAPI `/api/points`, OpenFreeMap Dark HUD
- [x] Phase 2: Google ADK pipeline, `REPLAY=1` mode, 5-attempt backoff + `gemini-flash-lite-latest` fallback, English-only basemap labels
- [x] Phase 3: Nationwide incident desk (`config/severity.json`, `incidents` / `source_health` / `geocode_cache`, 5 verified RSS feeds + USGS M2.5+ quakes, 20-headline batch classification, `difflib` dedup, Devanagari checker, `eval/headlines_to_label.csv` + `eval/run_eval.py`)
- [x] Part A ("Only Pakistan filter"): `inside_pakistan` polygon + 10 km buffer check (all 93 watch points pass), classifier `country` filter, USGS outside-Pakistan filter, DB cleanup
- [x] Part B ("Default view and headlines"): Cached 24h default load, non-overlapping `_refresh_lock`, top-15 Today's Headlines with Urdu toggle, `<5` incidents 48h fallback, responsive mobile layout, fixed `tests/test_phase2.py`
- [x] Part C ("Impact classifier rules"): Impact-based politics/VIP rules + explainer exclusion in classifier prompt and plain-code `passes_impact_guard`, full-Pakistan fit on map open, 25 `pytest` tests passing

## Next
- [ ] Label `eval/headlines_to_label.csv` and run `python eval/run_eval.py`
- [ ] Calibrate thresholds in `config/profiles.json` and `config/severity.json`
- [ ] Deploy & prepare DevFest Pakistan 2026 submission
