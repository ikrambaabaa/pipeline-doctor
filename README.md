# Pipeline Doctor

Health-data pipeline (Airflow + PostgreSQL + Docker) that diagnoses its own failures with an LLM.

When a task fails, Airflow notifies the **Doctor** service (FastAPI). The Doctor reads the task log,
the pipeline code and the database schema, asks an LLM (Claude or Gemini, set with `LLM_PROVIDER`) for a diagnosis (cause, fix, severity,
confidence), stores it in an `incidents` table and shows it on a small dashboard.

```
Airflow task fails ──callback──► Doctor (FastAPI) ──► Claude
                                    │                    │
                       logs + code + DB schema      diagnosis JSON
                                    ▼
                          PostgreSQL `incidents`  ──►  http://localhost:8000
```

## Run

```bash
copy env.example .env      # Windows   (Linux/Mac: cp env.example .env)
# open .env and paste your API key (Gemini free tier or Anthropic)
docker compose up -d --build
```

- Airflow: http://localhost:8080 (`admin` / `admin`)
- Doctor dashboard: http://localhost:8000

## Break it on purpose

```bash
docker compose exec airflow-scheduler airflow variables set INJECT_BAD_DATA true
docker compose exec airflow-scheduler airflow dags trigger health_pipeline
```

`load_to_postgres` fails (duplicate primary keys). After ~10 seconds the diagnosis appears on the dashboard.

Back to normal:

```bash
docker compose exec airflow-scheduler airflow variables set INJECT_BAD_DATA false
```

## Roadmap
- [x] Phase 1: pipeline + failure switch
- [x] Phase 2: Doctor service (FastAPI + Claude) diagnoses failures
- [ ] Phase 3: data-quality anomalies reported as incidents
- [ ] Phase 4: PySpark transform, incident memory, demo GIF
