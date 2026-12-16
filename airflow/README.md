# Airflow (local)

Airflow 3.4.0, LocalExecutor, its own compose project (`finance-airflow`) and its own metadata Postgres. It reaches the finance warehouse over one network link, as the **SELECT-only** role `airflow_reader`. Based on the [official compose file](https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml); every change is marked `CHANGED` in `docker-compose.yml`.

| Task | Command (from repo root) |
|---|---|
| First time | `cp airflow/.env.example airflow/.env`, fill it in, then the reader password step below |
| Start | `docker compose up -d postgres` then `docker compose -f airflow/docker-compose.yml up -d --build` |
| Stop | `docker compose -f airflow/docker-compose.yml stop` (never `down -v`: it deletes Airflow's run history) |
| UI | <http://127.0.0.1:8080>, login from `_AIRFLOW_WWW_USER_*` in `airflow/.env` |
| CLI | `docker compose -f airflow/docker-compose.yml exec airflow-scheduler airflow dags list` |
| Logs | `airflow/logs/` (gitignored), or a task's Logs tab in the UI |

**One-time: set the reader password.** Migration `009_add_airflow_reader_role.sql` creates the role without a password, so no secret ends up in a file. Set it from `airflow/.env` (bash, repo root). The value goes in via stdin, so it never shows up in shell history or process lists:

```bash
PU=$(grep '^POSTGRES_USER=' .env | cut -d= -f2-); RP=$(grep '^AIRFLOW_READER_PASSWORD=' airflow/.env | cut -d= -f2-)
printf '%s\n' "\\set pw '$RP'" "ALTER ROLE airflow_reader WITH PASSWORD :'pw';" | docker exec -i postgres_container psql -q -U "$PU" -d finance_warehouse
```

**Where things run.** Tasks run inside `airflow-scheduler`, the only service on the warehouse network and the only one that sees the repo, mounted read-only at `/opt/finance`. Warehouse host = `postgres_container`, not `postgres`: that name could clash with Airflow's own DB service.
