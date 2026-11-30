# PROGRESS.md — Sentinel PK

## Done
- [x] STEP 0: Verified `.git` remote (`https://github.com/Afeefah-Ace/pakistan-sentinel.git`) and created local Python 3.13.1 `venv/`
- [x] Task 1: Repo hygiene (`.gitignore`, `.env.example`, `AGENTS.md`, `PROGRESS.md`)

## Next
- [ ] Task 2: `data/watch_points.csv` via Open-Meteo Geocoding API
- [ ] Task 3: `fetch_weather.py` (Open-Meteo Forecast + Air Quality APIs)
- [ ] Task 4: `rules.py` + `config/profiles.json`
- [ ] Task 5: SQLite storage (`data/sentinel.db`)
- [ ] Task 6: FastAPI app (`app.py`) with 15-minute scheduler
- [ ] Task 7: `static/index.html` OSIRIS-style dark MapLibre HUD
- [ ] Task 8: `README.md` + `pytest` tests for `rules.py`
