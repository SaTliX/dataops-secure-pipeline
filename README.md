# dataops-secure-pipeline

[![CI](https://github.com/SaTliX/dataops-secure-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/SaTliX/dataops-secure-pipeline/actions/workflows/ci.yml)

A small batch data pipeline built to show DataOps practice with security
built in: Azure Blob Storage (emulated by Azurite) as the raw zone, SQLite as
the warehouse, dbt for transformations and tests, Airflow 3 for
orchestration, and quality and security gates that actually stop the
pipeline.

> It started as a course project. Before publishing it I reviewed it and
> found 12 issues, among them a secret check that was red on every run
> because of false positives, default credentials on the Airflow stack, data
> silently dropped on load, and a DAG that never loaded fresh data. See
> **[docs/design-review.md](docs/design-review.md)**.

## Pipeline

```mermaid
flowchart LR
    P[Producers] -->|"pipeline.ingest<br/>contract checked before upload"| R[("Azurite<br/>raw/&lt;source&gt;/year=/month=/day=")]
    subgraph DAG["Airflow DAG: dataops_pipeline"]
        S[security_scan] --> L[load_raw_to_staging]
        L --> DR[dbt_run] --> DT[dbt_test] --> QR[quality_report] --> QG{quality_gate}
    end
    R --> L
    L -->|valid| ST[(stg_blob_files)]
    L -->|invalid / too large| Q[(quarantine_blob_files)]
    ST --> DR
    DR --> A[(analytics_messages)]
    QR --> J[reports/quality_report.json]
```

| Step | What it guarantees |
|------|--------------------|
| `security_scan` | Runs first: if a secret value is committed in the project, nothing touches data. It detects values (account keys, SAS signatures, private keys, tokens, high-entropy literals), not keywords, so it does not cry wolf. |
| `load_raw_to_staging` | Every file is checked against the record contract. Valid files are upserted by content hash, so a corrected file replaces the old row. Invalid or oversized files go to quarantine with a reason instead of crashing the load or vanishing. |
| `dbt_run` / `dbt_test` | Models read staging through `source()`. Tests cover uniqueness, nulls and blank messages, on both the sources and the model. |
| `quality_report` | Machine-readable JSON plus a text version: staging not empty, no blank messages, **no quarantined file**, model consistent with staging. |
| `quality_gate` | Fails the DAG unless the report's `status` field is `PASS`. |

## Security choices

- **No secret in the code or the repository.** The connection string comes
  from the environment. `.env.example` documents every variable, and
  `docker compose` refuses to start while a required one is missing. CI runs
  gitleaks on the whole history, as well as the project's own scanner.
- **No default credentials.** The Airflow admin, PostgreSQL, Fernet key and
  JWT secret are all required. The init container rejects the example values,
  and ports are bound to `127.0.0.1`.
- **Pinned, isolated dependencies.** `airflow/Dockerfile` installs the pinned
  `requirements.txt` into its own virtual environment. Nothing is installed
  when the container starts.
- **Untrusted input is validated twice.** Files are checked before upload,
  and again before load, because other producers can write to the raw zone.
  Blob paths only accept `[a-z0-9_-]` names.
- **No shell.** Every subprocess call uses an argument list. Ruff's security
  rules and Bandit run in CI.

## Run it

Locally, without Docker (Azurite comes from npm):

```bash
python -m venv .venv && . .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
npx azurite-blob --location .azurite --skipApiVersionCheck &
export AZURE_STORAGE_CONNECTION_STRING="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=<Azurite dev key, see .env.example>;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
export DATAOPS_DB=$PWD/database/dataops.db DATAOPS_DB_DIR=$PWD/database
python -m pipeline.run --ingest data/samples/*.json --source demo
cat reports/quality_report.txt
```

With the full Airflow stack:

```bash
cp .env.example .env      # set every CHANGE_ME value
cd airflow && docker compose --env-file ../.env up -d --build
# UI on http://127.0.0.1:8080, user "admin"; trigger the dataops_pipeline DAG
```

## Tests

```bash
pytest                      # 49 unit tests; the end-to-end test runs when Azurite is reachable
ruff check . && bandit -r pipeline airflow && python -m pipeline.secrets_scan
```

CI runs three jobs:

1. Lint, SAST, the secret scan and every test, including the end-to-end run
   against Azurite and dbt.
2. A build of the Airflow image, followed by `airflow dags test
   dataops_pipeline` against Azurite. The job checks that every task
   succeeded and that the quality gate passed.
3. gitleaks.

## Layout

```
pipeline/     ingest, load, quality, secrets_scan, run (local orchestrator)
dbt/          sources, model and tests (dbt-sqlite)
airflow/      DAG, Dockerfile, docker-compose.yaml
data/samples/ demo records
tests/        unit and end-to-end tests
docs/         design review
```

## License

[MIT](LICENSE)
