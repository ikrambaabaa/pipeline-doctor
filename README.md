# Pipeline Doctor

Health-data pipeline (Airflow + PostgreSQL + Docker) that diagnoses its own failures with an LLM.

When a task fails, Airflow notifies the **Doctor** service (FastAPI). The Doctor reads the task log,
the pipeline code and the database schema, asks an LLM (Gemini or Claude, set with `LLM_PROVIDER`) for a diagnosis
(cause, fix, recommended action, severity, confidence), stores it in an `incidents` table and shows it on a small dashboard.

![Architecture](docs/architecture.png)

```
Airflow task fails ──callback──► Doctor (FastAPI) ──► LLM (Gemini / Claude)
                                    │                    │
                       logs + code + DB schema      diagnosis JSON
                                    ▼
                          PostgreSQL `incidents`  ──►  http://127.0.0.1:8000
```

## Stack

Airflow 2.10 · FastAPI · PostgreSQL 16 · Docker Compose · Gemini API or Claude API

## Run

```bash
copy .env.example .env      # Windows   (Linux/Mac: cp .env.example .env)
# open .env and paste your API key (Gemini free tier or Anthropic)
docker compose up -d --build
```

- Airflow: http://localhost:8080 (`admin` / `admin`, demo credentials only)
- Doctor dashboard: http://127.0.0.1:8000

On Windows, prefer `127.0.0.1` over `localhost` if the connection gets reset.

Check the LLM connection without Airflow:

```bash
curl http://127.0.0.1:8000/test-llm
```

## Break it on purpose

```bash
docker compose exec airflow-scheduler airflow variables set INJECT_BAD_DATA true
docker compose exec airflow-scheduler airflow dags trigger health_pipeline
```

`load_to_postgres` fails (duplicate primary key on `cis`). After ~20 seconds the diagnosis appears on the dashboard:
root cause, suggested fix (e.g. deduplicate before the load), recommended action (`fix_data`, `fix_code`, `retry`, `escalate`),
severity and confidence.

Back to normal:

```bash
docker compose exec airflow-scheduler airflow variables set INJECT_BAD_DATA false
docker compose exec airflow-scheduler airflow dags trigger health_pipeline
```

## Doctor API

| Method | Route | Purpose |
|---|---|---|
| POST | `/incidents` | Receives an Airflow failure (processed in the background) |
| GET | `/incidents` | Lists incidents (JSON) |
| GET | `/` | HTML dashboard |
| GET | `/health` | Service status and model in use |
| GET | `/test-llm` | Tests the LLM connection |

## Design choices

- **Rich context**: the LLM gets the error, the log tail, the pipeline code and the table schema, not just the error message.
- **Structured output**: validated JSON with safe defaults if the model drifts.
- **Defensive prompt**: logs are treated as data, never as instructions; destructive fixes are forbidden.
- **Resilience**: retries with backoff on 429/500/503 from Gemini; an incident is still stored if the LLM is down.
- **Human in the loop**: the Doctor only diagnoses, it never changes code or data.

## Limitations

- Tested on one failure type so far (duplicate primary key).
- No notifications and no automatic retry yet.
- Demo setup: default passwords, no authentication on the Doctor API. Do not expose as is in production.

## Roadmap
- [x] Phase 1: pipeline + failure switch
- [x] Phase 2: Doctor service (FastAPI + LLM) diagnoses failures
- [ ] Phase 3: data-quality anomalies reported as incidents
- [ ] Phase 4: PySpark transform, incident memory, demo GIF

## Security

Never commit `.env` (excluded by `.gitignore`). Use `.env.example` as a template.
