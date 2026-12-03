# Deploying Sentinel PK to Google Cloud Run

This guide documents how to containerize and deploy Sentinel PK to Google Cloud Run using the `gcloud` CLI, Secret Manager, and Cloud Scheduler.

## 1. Environment Variables & Secrets

Sentinel PK is configured purely via environment variables:

| Variable | Required | Default | Purpose |
| :--- | :--- | :--- | :--- |
| `GOOGLE_API_KEY` | Yes | — | Gemini API key for classification, verification, and briefings |
| `CRON_SECRET` | Yes (on Cloud Run) | — | Shared secret verified against the `X-Cron-Secret` header on `POST /api/cycle` |
| `DB_PATH` | No | `data/sentinel.db` | Path to SQLite database (use `/tmp/sentinel.db` or `data/sentinel.db` in container) |
| `REPLAY` | No | `0` | Keep `0` in production so Replay Demo stays off unless toggled |
| `PORT` | Managed by Cloud Run | `8080` | Port `uvicorn` binds to |

## 2. Store Secrets in Google Secret Manager

Set your GCP project and region first:

```bash
export PROJECT_ID="your-gcp-project-id"
export REGION="asia-south1"
gcloud config set project "$PROJECT_ID"
```

Enable required APIs:

```bash
gcloud services enable \
  run.googleapis.com \
  cloudbuild.googleapis.com \
  secretmanager.googleapis.com \
  cloudscheduler.googleapis.com
```

Create secrets (replace placeholder values safely from stdin without committing them):

```bash
printf '%s' "YOUR_GEMINI_API_KEY" | gcloud secrets create google-api-key --data-file=-
printf '%s' "$(openssl rand -hex 24)" | gcloud secrets create cron-secret --data-file=-
```

Grant the Cloud Run runtime service account access to both secrets:

```bash
PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

gcloud secrets add-iam-policy-binding google-api-key \
  --member="serviceAccount:${SA}" \
  --role="roles/secretmanager.secretAccessor"

gcloud secrets add-iam-policy-binding cron-secret \
  --member="serviceAccount:${SA}" \
  --role="roles/secretmanager.secretAccessor"
```

## 3. Deploy to Cloud Run

Deploy directly from source using the included `Dockerfile`:

```bash
gcloud run deploy sentinel-pk \
  --source . \
  --region "$REGION" \
  --platform managed \
  --allow-unauthenticated \
  --memory 512Mi \
  --cpu 1 \
  --min-instances 0 \
  --max-instances 2 \
  --set-env-vars "REPLAY=0,DB_PATH=/tmp/sentinel.db" \
  --set-secrets "GOOGLE_API_KEY=google-api-key:latest,CRON_SECRET=cron-secret:latest"
```

Verify the deployment health check:

```bash
SERVICE_URL=$(gcloud run services describe sentinel-pk --region "$REGION" --format='value(status.url)')
curl "${SERVICE_URL}/healthz"
# Expected: {"status":"ok"}
```

## 4. Schedule Periodic Refresh via Cloud Scheduler

Because Cloud Run instances can scale to zero when idle, use Cloud Scheduler to trigger `POST /api/cycle` every 15 minutes (the endpoint runs the refresh in the background and returns `202 Accepted`):

```bash
CRON_VALUE=$(gcloud secrets versions access latest --secret="cron-secret")

gcloud scheduler jobs create http sentinel-pk-cycle \
  --location "$REGION" \
  --schedule "*/15 * * * *" \
  --uri "${SERVICE_URL}/api/cycle" \
  --http-method POST \
  --headers "X-Cron-Secret=${CRON_VALUE}"
```

## 5. Persistence & Known Deployment Limits

- **No persistence across restarts:** Cloud Run container filesystems (including `/tmp` and `data/sentinel.db`) are ephemeral. Whenever a container restarts or scales down to zero and back up, the SQLite database starts empty and active incidents, watch point observations, and geocoding cache are rebuilt on the next refresh cycle (startup + `/api/cycle`).
- **Future work:** Migrating storage from SQLite to Cloud Firestore (or Cloud SQL) is planned to preserve historical incident timelines and `geocode_cache` across instance restarts.
- **Single-key quota:** Using one free-tier `GOOGLE_API_KEY` means heavy refresh frequency can hit rate limits; keep the 15-minute schedule and batch cap of 20 headlines / max 5 verifications per cycle.
