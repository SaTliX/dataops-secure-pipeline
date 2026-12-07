# Design review

The starting point was the pipeline built during a DataOps course: JSON files
uploaded to an Azurite blob container, loaded into SQLite, transformed with
dbt, orchestrated by Airflow, with a quality report and a "security check"
task added in the final assignment. It worked on the demo data. I then
reviewed it the way I would review a colleague's pipeline before it touched
real data. This page lists what I found and how this repository fixes it.
The course code itself is not reproduced here; everything in this repository
was rewritten.

## Findings

| ID | Severity | Area | Finding | Fix |
|----|----------|------|---------|-----|
| D-1 | High | Security check | The secret check matched **keywords** (`password`, `secret`, `connection_string`...). On the course project it raised 31 findings, all false positives: lines that read a variable from the environment, the scanner's own keyword list, and its own previous report. The task therefore failed on every run. A check that is always red gets ignored, so it protected nothing. It also ran **last**, after the data had been loaded and published. | `pipeline/secrets_scan.py` matches **values**: storage account keys, SAS signatures, private keys, cloud and GitHub tokens, and high-entropy literals assigned to secret-looking names. References (`${VAR}`, `env_var()`, `os.getenv`, `<placeholder>`) are not findings, and the value is never printed. It is the **first** task of the DAG, and CI also runs gitleaks. |
| D-2 | High | Airflow stack | The reference Airflow compose file was used as is: admin `airflow`/`airflow`, PostgreSQL password `airflow`, an empty Fernet key (connections stored unencrypted), a default JWT secret (`airflow_jwt_secret`, which lets anyone sign API tokens), and the UI listening on every interface. | `airflow/docker-compose.yaml` takes every secret from `.env` with `${VAR:?}`, so compose refuses to start without them. The init container also refuses the `CHANGE_ME` example values. Ports are bound to `127.0.0.1`, and example DAGs are off. |
| D-3 | High | Repository hygiene | The project folder, mounted into the containers, held the generated `airflow.cfg` (with its `fernet_key`, `secret_key` and `jwt_secret`), `.env`, the SQLite database, the Azurite data and debug logs. Publishing the folder as is would have leaked all of it, and the keyword scanner did not even read `.cfg` files. | Configuration comes from environment variables only. `.gitignore` excludes `.env`, databases, reports, logs and emulator data. CI runs gitleaks on the whole history, with one documented exception (the public Azurite key). |
| D-4 | Medium | DAG | The DAG started at `dbt run` and never loaded the raw zone, so dbt transformed whatever an earlier manual run had left in SQLite. The quality report then said OK about stale data. | The DAG loads the raw zone itself: `security_scan >> load_raw_to_staging >> dbt_run >> dbt_test >> quality_report >> quality_gate`. A quality check also compares the dbt model with the staging table. |
| D-5 | Medium | Quality gate | The gate failed if the word `WARNING` appeared **anywhere** in the text report, so the wording of the report decided the result. | The report is JSON with a `status` field; the gate reads only that field. A test proves that a report full of the word `WARNING` but with status `PASS` passes the gate. |
| D-6 | Medium | Load | One malformed blob crashed the whole load (`json.loads` raised). A record without `message` was stored as NULL, then silently removed by the dbt model (`WHERE message IS NOT NULL`), so the model's `not_null` test could never fail. Data disappeared without any signal. | `pipeline/validation.py` defines the record contract, checked before upload and again before loading. Invalid or oversized files go to `quarantine_blob_files` with a reason; the quality gate fails while the quarantine is not empty. The model no longer filters rows, and a check compares it with staging. |
| D-7 | Medium | Load | `INSERT OR IGNORE` on the file name: a corrected file re-uploaded upstream (the upload used `overwrite=True`) was never reloaded, so staging silently drifted away from raw. | Upsert keyed on the file name and its SHA-256: changed content replaces the row, unchanged content is skipped. A fixed file leaves quarantine; a file that breaks leaves staging. |
| D-8 | Medium | Supply chain | dbt was installed at every container start through `_PIP_ADDITIONAL_REQUIREMENTS`, unpinned, into Airflow's own environment. Builds were not reproducible, any new upstream release was pulled automatically, and the packages could conflict with Airflow's dependencies. | `airflow/Dockerfile` bakes pinned versions (`requirements.txt`) into a separate virtual environment, `/opt/pipeline-venv`. |
| D-9 | Low | Orchestration | The local runner used `subprocess.run(..., shell=True)` with interpolated paths. | Every step is an argument list, with no shell. Ruff (`S` rules) and Bandit run in CI. |
| D-10 | Low | Ingest | The blob name, including its date, was hard-coded, and `except Exception` around `create_container()` reported any failure (bad credentials, network) as "container already exists". | Paths are built from the source and the date, with names restricted to `[a-z0-9_-]`. Only `ResourceExistsError` is ignored. A batch with one invalid file uploads nothing. |
| D-11 | Low | dbt | The model read the table by name rather than through `source()`, so there was no lineage and no tests on the staging table itself. | `models/sources.yml` declares the staging tables with tests, and a singular test rejects blank messages. |
| D-12 | Low | Testing | Nothing was tested automatically; the only proof was screenshots. | 49 unit tests, plus an end-to-end test against a real Azurite and dbt, plus a CI job that builds the Airflow image and runs the DAG with `airflow dags test`. |

## Known limits

- A blob **deleted** from the raw zone stays in staging. Deletions are not
  propagated; that would need a full reconciliation or event-driven loading.
- Every run lists and downloads the whole container. That is fine for a
  teaching dataset, but loading should become incremental (by partition or by
  last-modified time) before the volume grows.
- SQLite is a single-writer database: concurrent DAG runs are not supported.
- CI builds the image and runs the DAG with `airflow dags test`. It does not
  start the full compose stack (API server, scheduler, PostgreSQL).
- Against a real Azure storage account, use a SAS token or a managed identity
  instead of an account key.
