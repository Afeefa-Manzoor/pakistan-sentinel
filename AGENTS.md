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

Planned agents (later phases): Watcher (plain scheduled code), News agent, Verifier agent, Briefing agent + checker (Google ADK + Gemini).
Phase 1 uses NO Gemini and NO paid services.

## RULES
- Never print, log, or commit API keys. Keys only in .env.
- Never invent data, coordinates, thresholds-as-facts, or sources.
- Every alert must cite its source. Mark anything uncertain.
- Ask before installing anything beyond fastapi, uvicorn, requests, python-dotenv, pytest, apscheduler; ask before deleting files.
- Do not touch any other project on this computer.
- Commit locally with clear messages. Do NOT push; the user will say when.
