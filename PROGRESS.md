# PROGRESS.md — Sentinel PK

## Done
- [x] Phase 1 (Tasks 1–8): Repo hygiene, 93 Open-Meteo watch points, batch weather fetcher, regional winter rules, SQLite storage, FastAPI `/api/points`, OpenFreeMap Dark HUD, and 10 `pytest` tests
- [x] Phase 2 — `db.py`: Extended `events` table (`type`, `status`, `confidence`, `reason_en`, `reason_ur`, `source_name`, `source_url`, `published_at`, `created_at`, `expires_at`, `is_replay`, `active`), added `processed_articles` and `agent_activity`
- [x] Phase 2 — `news.py`: Verified RSS feeds (Dawn, Geo News, ARY News, The News), 48h + keyword filter, deduplication, and `REPLAY=1` real past articles (`data/replay_articles.json`)
- [x] Phase 2 — `agents.py`: Google ADK `SequentialAgent` (`ParserAgent` -> `VerifierAgent` -> `BriefingAgent`) on `gemini-flash-latest` + plain-code `Checker`
- [x] Phase 2 — `app.py` + `rules.py`: 15-minute scheduler running weather + agents (max 10 articles/cycle), `/api/events`, `/api/activity`, red (`confidence >= 60` + source) / amber logic, 12h expiry & reopened clearing
- [x] Phase 2 — `static/index.html`: Red pulsing event dots, EN/UR detail card, confidence & source link, `REPLAY` badge, live `Agent Activity` panel (20s refresh) + 60s map auto-refresh
- [x] Phase 2 — `tests/test_phase2.py`: Unit tests for keyword filter, geo-matcher, red/amber rules, checker, and expiry/replay (15/15 `pytest` tests passing)

## Phase 2 Checkpoint Status
- Phase 2 complete and tested locally; committed on `main` (not pushed).
- Waiting for user confirmation before deployment / push.

## Next
- [ ] Calibrate thresholds in `config/profiles.json` on historical closure days
- [ ] Verify/refine `check=yes` coordinates in `data/watch_points.csv`
- [ ] Deploy & prepare DevFest Pakistan 2026 submission
