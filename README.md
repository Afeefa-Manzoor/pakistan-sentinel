# Sentinel PK — Nationwide Pakistan Incident Desk

Sentinel PK is a live, Pakistan-only situational awareness map and agentic incident desk built for **DevFest Pakistan 2026 ("Agents of Change")**. It monitors Pakistani English and Urdu news feeds, official USGS seismic data, and Open-Meteo weather/air-quality telemetry across 93 highway, city, airport, and mountain-pass watch points—filtering out noise, deduplicating multi-outlet reports, cross-checking claims with live sensor data, and presenting bilingual (English + Urdu) cards on an interactive map.

> **Disclaimer:** Sentinel PK is **informational only** and does not issue emergency warnings. Always follow official advisories (e.g., National Highways & Motorway Police helpline **NHMP 130**, PMD, and NDMA).

---

## Why It Is Agentic

Agents sit at the core of the incident pipeline rather than acting as a thin chat wrapper:

1. **Impact-First Batch Classifier (`ClassifierBatch`)**: Evaluates up to 20 headlines per Gemini call with exponential backoff and automatic fallback to `gemini-flash-lite-latest`. Combined with deterministic guards, it keeps public-impact events (floods, fog closures, earthquakes, accidents, security alerts, health recalls, national milestones) while excluding party rhetoric, explainers, and private disputes.
2. **Cross-Outlet Deduplicator & Precision Geocoder**: Merges coverage of the same event across outlets (`Reported by 2+ outlets` vs `Single source`), enforces a strict `inside_pakistan` polygon boundary, disambiguates multi-province town names using headline context, and tags `location_precision` (`exact`, `city`, `district`, `province`, `unknown`) so province-wide stories are never falsely pinned to a city.
3. **Tool-Using Verification Agent (`VerifierAgent`)**: For `critical` and `serious` incidents (capped at 5 per cycle for quota safety), the agent dynamically selects and executes verification tools:
   - `check_usgs(lat, lon, event_time)` — queries USGS seismic sensors within 250 km and ±3 hours.
   - `check_weather(lat, lon)` — checks Open-Meteo precipitation, visibility, and wind for weather/fog/flood claims.
   - `find_corroboration(title, place)` — searches stored headlines from independent outlets via `difflib`.
   - Emits grounded evidence lines and a verdict (`supported`, `unverified`, or `contradicted`). Contradicted claims automatically downgrade one severity level (`Contradicted by data`); official single-source security statements (e.g., ISPR) are explicitly labelled `Per ISPR (official statement)`.
4. **Bilingual Briefing Agent + Deterministic Checker (`BriefingAgent` + `Checker`)**: Generates concise English and natural Arabic-script Urdu summaries strictly from structured fields. A plain-code checker rejects hallucinated numbers, missing URLs, or Devanagari characters before storage.

---

## Architecture

```text
  [Pakistani RSS Feeds]      [USGS M2.5+ API]       [Open-Meteo Weather & AQ]
  (Dawn, ARY, Geo,           (Seismic sensors)      (93 Watch Points + Search)
   The News, BBC Urdu)               |                          |
           |                         |                          v
           v                         |               [Regional Winter Rules]
  [Freshness & Impact Guard]         |               (config/profiles.json)
           |                         |                          |
           v                         v                          |
  [Gemini Batch Classifier]   [inside_pakistan]                 |
           |                         |                          |
           v                         |                          |
  [Cross-Outlet Deduplicator]        |                          |
           |                         |                          |
           v                         |                          |
  [Precision Geocoder +              |                          |
   Deterministic Severity]           |                          |
           |                         |                          |
           v                         |                          |
  [Bilingual Briefing + Checker]     |                          |
           |                         |                          |
           v                         |                          |
  [Tool-Using Verifier Agent]        |                          |
  (check_usgs / check_weather /      |                          |
   find_corroboration)               |                          |
           |                         |                          |
           +------------+------------+-------------+------------+
                        |                          |
                        v                          v
                 [SQLite Storage] --------> [FastAPI + MapLibre HUD]
                 (data/sentinel.db)         (6h/24h/48h, Place Search,
                                             EN/UR Cards, Dark/Light Map)
```

---

## Data Sources

- **News RSS Feeds (verified working):** Dawn, ARY News, The News International, Geo News, and BBC Urdu. Only headline, URL, outlet name, publication timestamp, and short summary are stored—never full article bodies.
- **Earthquakes:** USGS Earthquake Hazards Program GeoJSON API (`M2.5+`, filtered strictly inside Pakistan's border polygon).
- **Weather, Visibility, Air Quality & Place Search:** Open-Meteo Forecast API, Air Quality API (`PM2.5`), and Geocoding API (`countryCode=PK`).
- **Basemap Tiles:** OpenFreeMap (`dark` and `positron` MapLibre styles).

---

## Run Locally

```bash
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# Linux / macOS:
# source venv/bin/activate

pip install -r requirements.txt
cp .env.example .env   # Set GOOGLE_API_KEY in .env
uvicorn app:app --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000` in your browser.
- By default (`REPLAY=0`), **LIVE** mode shows only real incidents published within the selected Asia/Karachi time window (`6h` / `24h` / `48h`). Use the **REPLAY DEMO** toggle in the top bar (or set `REPLAY=1` when seeding) to inspect real historical flood/fog disruption cases.
- For deployment instructions (`Dockerfile`, environment variables, and `POST /api/cycle`), see [DEPLOY.md](DEPLOY.md).

---

## Tests & Location Audit

Run the automated test suite (`pytest`):

```bash
pytest
```

Audit resolved incident coordinates and location precision against headline text:

```bash
python scripts/audit_locations.py
```

---

## Evaluation Method (`eval/run_eval.py`)

`eval/headlines_to_label.csv` holds real Pakistani headlines with columns for human ground-truth labels (`category`, `location`, `severity`). Once human labels are filled in, run:

```bash
python eval/run_eval.py
```

to compute category, location, and severity agreement percentages against the live pipeline. **Note:** No accuracy percentage is claimed until `eval/headlines_to_label.csv` is human-labelled and evaluated.

---

## Honest Limitations

- **Placeholder thresholds:** Weather/air-quality thresholds in `config/profiles.json` and incident severity cutoffs in `config/severity.json` are clearly marked engineering placeholders awaiting domain calibration.
- **Winter rules first:** The Watch Point Conditions layer currently applies winter regional profiles (`plains_fog`, `mountain`, `coastal`, `arid`); weather telemetry alone caps at `AMBER` and never turns a point `RED` without a cited disruption source.
- **Single Gemini API key & quota:** Running on one free-tier key means bursts can hit rate limits; batches are capped at 20 headlines and tool verification is capped at 5 critical/serious incidents per cycle.
- **Simplified border polygon:** `static/pakistan_outline.geojson` is a simplified outline, so `inside_pakistan` applies a 10 km border buffer (verified across all 93 watch points).
- **Single-source reports:** Uncorroborated stories from a single outlet can still appear if in scope, but are visually distinguished with a dashed hollow ring and labelled `Single source`.
- **Ephemeral SQLite on Render:** SQLite (`DB_PATH`) does not persist across container restarts or sleep cycles on Render's free tier; incidents and observations rebuild automatically during the startup fetch cycle.
- **Buildathon Event Credits:** The DevFest Buildathon event credit was claimed and used for Gemini API and Antigravity usage during development. Per the organizers, the app is deployed outside Google Cloud.

---

## Attribution

- Visual HUD aesthetic inspired by [OSIRIS](https://github.com/simplifaisoul/osiris) (MIT License).
