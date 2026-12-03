# Deploying Sentinel PK to Render

This guide documents how to deploy Sentinel PK as a Python Web Service on Render directly from your GitHub repository.

---

## 1. Web Service Configuration

On your [Render Dashboard](https://dashboard.render.com), click **New +** -> **Web Service** and connect your GitHub repository (`https://github.com/Afeefa-Manzoor/pakistan-sentinel.git`).

Use these service settings:

| Setting | Value |
| :--- | :--- |
| **Name** | `sentinel-pk` |
| **Language / Runtime** | `Python 3` |
| **Branch** | `main` |
| **Region** | Singapore (`ap-southeast-1`) or Frankfurt (`eu-central-1`) |
| **Build Command** | `pip install -r requirements.txt` |
| **Start Command** | `uvicorn app:app --host 0.0.0.0 --port $PORT` |
| **Health Check Path** | `/healthz` |

---

## 2. Environment Variables

In the Render Web Service dashboard, go to the **Environment** tab and add the following keys:

| Key | Value | Purpose |
| :--- | :--- | :--- |
| `GOOGLE_API_KEY` | *(Your Gemini API key)* | Required for classifier, verification agent, and bilingual briefings |
| `REPLAY` | `0` | Keeps live mode active by default; Replay items only appear when user toggles Replay Demo |
| `CRON_SECRET` | *(Random secret string, e.g. `openssl rand -hex 24`)* | Shared secret for securing `POST /api/cycle` calls |

> [!CAUTION]
> Never commit your `.env` or paste your `GOOGLE_API_KEY` directly into code or commit messages. Configure it strictly via the Render Environment dashboard.

---

## 3. How the Pipeline Runs on Render

1. **Automatic Startup Fetch Cycle:**  
   When the service spins up, the lifespan handler in `app.py` runs one complete initial fetch cycle in a background thread. This immediately populates watch points, conditions, and the last 24h of incidents into the database.
2. **In-App 15-Minute Scheduler:**  
   APScheduler runs in the background of the FastAPI process, refreshing Open-Meteo weather, USGS earthquakes, and RSS news feeds every 15 minutes.
3. **Safe Concurrency:**  
   A non-blocking refresh lock (`_refresh_lock`) ensures that manual refreshes, background cron jobs, and scheduler ticks never run concurrently.

---

## 4. Free Tier Sleep & SQLite Persistence

- **Instance Sleep:** On the Render free tier, web services spin down after 15 minutes of inactivity. When a new user requests the page, Render wakes the container.
- **Ephemeral Disk:** Because free web services use an ephemeral filesystem, SQLite (`data/sentinel.db`) does not persist across container restarts or redeploys.
- **Graceful Rebuild:** Sentinel PK is built specifically to handle this: on startup, the application runs one initial cycle to fetch fresh conditions and recent 24h incidents from RSS feeds and USGS. The UI displays previously stored cache or "Updating..." until the startup cycle finishes, ensuring the map is ready within seconds.

---

## 5. Alternative: Hugging Face Spaces (No Credit Card Required)

If Render asks for a credit card, you can deploy Sentinel PK on **Hugging Face Spaces** using the included `Dockerfile` (port `7860`) with no credit card:

1. Create a free account on [Hugging Face](https://huggingface.co) and click **New Space**.
2. Choose **Space SDK: Docker** -> **Blank**, visibility **Public** (free, no card required).
3. Push this repository to your Space's Git remote (or upload the files / sync from GitHub).
4. In your Space **Settings -> Variables and secrets**, add:
   - **Secret:** `GOOGLE_API_KEY` = *(your Gemini API key)*
   - **Secret:** `CRON_SECRET` = *(random secret string)*
   - **Variable:** `REPLAY` = `0`
5. Hugging Face will automatically build the `Dockerfile` and serve the app on `https://<your-username>-<space-name>.hf.space`.
