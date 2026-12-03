# PROGRESS.md — Sentinel PK

## Done
- [x] Phase 1: Repo hygiene, 93 Open-Meteo watch points, batch weather fetcher, regional winter rules, SQLite storage, FastAPI `/api/points`, OpenFreeMap Dark HUD
- [x] Phase 2: Google ADK pipeline, `REPLAY=1` mode, 5-attempt backoff + `gemini-flash-lite-latest` fallback, English-only basemap labels
- [x] Phase 3: Nationwide incident desk (`config/severity.json`, `incidents` / `source_health` / `geocode_cache`, 5 verified RSS feeds + USGS M2.5+ quakes, 20-headline batch classification, `difflib` dedup, Devanagari checker, `eval/headlines_to_label.csv` + `eval/run_eval.py`)
- [x] Part A ("Only Pakistan filter"): `inside_pakistan` polygon + 10 km buffer check (all 93 watch points pass), classifier `country` filter, USGS outside-Pakistan filter, DB cleanup
- [x] Part B ("Default view and headlines"): Cached 24h default load, non-overlapping `_refresh_lock`, top-15 Today's Headlines with Urdu toggle, `<5` incidents 48h fallback, responsive mobile layout, fixed `tests/test_phase2.py`
- [x] Part C ("Impact classifier rules"): Impact-based politics/VIP rules + explainer exclusion in classifier prompt and plain-code `passes_impact_guard`, full-Pakistan fit on map open, 25 `pytest` tests passing
- [x] Flood & Heat Keywords: Pre-filter expanded with flood, flooding, rain, rainfall, cloudburst, monsoon, glacier, GLOF, landslide, heatwave, heatstroke, dengue, drought + 3 real Dawn flood replay records
- [x] Verification Agent with Tools: Tool-deciding agent (`check_usgs`, `check_weather`, `find_corroboration`), ISPR official statement bypass, downgrade on contradiction ("Contradicted by data"), failure defaulting to unverified, verification card section with evidence
- [x] Polish: Consistent counts ("X on map, Y national" across topbar, incidents layer, headlines), "Reported by 2+ outlets" wording, private crime exclusion guard & classifier prompt rule, informational footer notice, 32 pytest tests passing, pushed to GitHub
- [x] Accuracy & Freshness: `location_precision` (`exact`/`city`/`district`/`province`/`unknown`), province-pinning prevention, ambiguous-place disambiguation, `scripts/audit_locations.py` audit & DB cleanup, PKT window filtering (`6h`/`24h`/`48h`), `REPLAY=0` default everywhere
- [x] UI Upgrade: Pakistan Place Search (`/api/place` with Open-Meteo conditions, 3 nearest watch points, 30 km incidents, 50 km reports), `6h`/`24h`/`48h` segmented control, compact left icon bar + drawer, OpenFreeMap `dark`/`positron` light-map toggle, mobile bottom sheets
- [x] Deploy Prep: `Dockerfile` (python:3.12-slim, non-root `appuser`, `$PORT`), `.dockerignore`, `requirements.txt`, env-only config (`DB_PATH`, `REPLAY`, `CRON_SECRET`), `/healthz`, `POST /api/cycle` (`X-Cron-Secret` -> `202`), `DEPLOY.md`
- [x] Docs: Comprehensive `README.md` (agentic architecture, tool verifier, data sources, evaluation method, honest limitations, OSIRIS MIT attribution, disclaimer), updated `AGENTS.md` and `PROGRESS.md`

## Next
- [ ] Human-label `eval/headlines_to_label.csv` and run `python eval/run_eval.py`
- [ ] Calibrate placeholder thresholds in `config/profiles.json` and `config/severity.json`
- [x] Deploy to Render web service following `DEPLOY.md` & record DevFest Pakistan 2026 demo video
