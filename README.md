# Sentinel PK

Live Pakistan-only tactical situation map (Phase 1: scheduled Open-Meteo telemetry + regional winter rules).

## Run Locally (5 lines)

```bash
python -m venv venv && source venv/Scripts/activate   # PowerShell: .\venv\Scripts\Activate.ps1
pip install fastapi uvicorn requests python-dotenv pytest apscheduler
cp .env.example .env
uvicorn app:app --reload
# Open http://127.0.0.1:8000 (tests: pytest)
```
