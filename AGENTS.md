# AGENTS.md — Sentinel PK

## CONTEXT
Buildathon: DevFest Pakistan 2026 "Agents of Change" (GDG Live Pakistan). Rules: agents must be at the core; must use Google Cloud credits (Gemini API, deployment) with proof; submit project description, public GitHub repo, deployed link, credits proof, demo video. Judged on idea/uniqueness, end-to-end functionality, UI/UX, shippability (deployed, database, backend), use of agents.
Register by 1 Dec 2026; submit by Fri 4 Dec 2026, 11:59 PM PKT.
No working billing/credits right now. On the free Antigravity plan with weekly limits, so be efficient: no repeated rewrites, no unnecessary files.

## WHAT WE ARE BUILDING (Sentinel PK)
A live Pakistan-only, OSIRIS-style dark map with ~85 watch points:
divisional HQs of all provinces/AJK/GB/Islamabad, ~30 highway points on M-1, M-2, M-3, M-4, M-5, M-11, N-5 (including Gojra and Kot Momin), ~10 mountain-route points on KKH/Babusar/Lowari, and airports at Lahore, Islamabad, Karachi, Multan, Peshawar, Quetta.
Agents check each point on a schedule and set its colour with a written reason and a source:
- GREEN: normal for this region and season
- AMBER: conditions worsening or a warning exists
- RED: confirmed disruption (closure, accident, hazard) backed by a cited source (news/official). Weather data ALONE can never make a dot red; it caps at amber. This stops the north being always red.
- GREY: no data or stale
Winter profile first (fog, smog, road closures, mountain hazards).
Region profiles: plains_fog (Punjab, north Sindh), mountain (GB, north KP), coastal (Karachi, Gwadar), arid (Balochistan). Rules differ per profile and live in a config file, not in code.

Planned agents (implemented across Phases 2–3):
- Watcher (`fetch_weather.py` + `rules.py`): scheduled Open-Meteo telemetry + regional winter rules
- ClassifierBatch (`agents.py`): 20-headline Gemini batch classifier with impact/private-crime guards, retry, and `gemini-flash-lite-latest` fallback
- Precision Geocoder & Deduplicator (`agents.py`): `difflib` cross-outlet dedup, `inside_pakistan` polygon check, province disambiguation, and `location_precision` (`exact`/`city`/`district`/`province`/`unknown`)
- VerifierAgent (`agents.py`): tool-using agent (`check_usgs`, `check_weather`, `find_corroboration`) with contradiction downgrade and ISPR official-statement handling
- BriefingAgent + Checker (`agents.py`): English + Arabic-script Urdu cards verified by plain-code grounding/script checks

## RULES
- Never print, log, or commit API keys or secrets. Configure via environment variables (`GOOGLE_API_KEY`, `DB_PATH`, `REPLAY`, `CRON_SECRET`); local keys only in `.env`.
- Never invent data, coordinates, thresholds-as-facts, accuracy numbers, or persistence claims.
- Every alert must cite its source. Mark single-source and approximate/unverified items clearly.
- Ask before installing new packages or deleting files.
- Do not touch any other project on this computer.
- Commit locally with clear messages. Push only when requested and after git hygiene + pytest checks pass.
