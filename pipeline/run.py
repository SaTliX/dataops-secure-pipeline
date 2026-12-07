"""Run the whole pipeline locally, in the same order as the Airflow DAG.

    python -m pipeline.run --ingest data/samples/*.json --source demo

Each step is a separate process started with an argument list (no shell), so
file names or settings can never be interpreted as shell commands.
"""

from __future__ import annotations

import argparse
import logging
import shutil
import subprocess  # nosec B404
import sys
from pathlib import Path

from pipeline.config import DBT_PROJECT_DIR, LOG_DIR, PROJECT_ROOT

log = logging.getLogger("pipeline.run")


# dbt installed in the same environment as this interpreter, whatever the PATH.
DBT = shutil.which("dbt", path=str(Path(sys.executable).parent)) or "dbt"


def dbt(command: str) -> list[str]:
    return [DBT, command, "--project-dir", str(DBT_PROJECT_DIR), "--profiles-dir", str(DBT_PROJECT_DIR)]


def steps(ingest: list[Path], source: str) -> list[tuple[str, list[str]]]:
    python = sys.executable
    plan = [("security scan", [python, "-m", "pipeline.secrets_scan"])]
    if ingest:
        plan.append(("ingest", [python, "-m", "pipeline.ingest", *map(str, ingest), "--source", source]))
    plan += [
        ("load raw to staging", [python, "-m", "pipeline.load"]),
        ("dbt run", dbt("run")),
        ("dbt test", dbt("test")),
        ("quality report", [python, "-m", "pipeline.quality", "report"]),
        ("quality gate", [python, "-m", "pipeline.quality", "gate"]),
    ]
    return plan


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ingest", nargs="*", type=Path, default=[])
    parser.add_argument("--source", default="demo")
    args = parser.parse_args(argv)

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler(LOG_DIR / "pipeline.log", encoding="utf-8")],
    )
    for name, argv_ in steps(args.ingest, args.source):
        log.info("START %s", name)
        result = subprocess.run(argv_, cwd=PROJECT_ROOT, check=False)  # noqa: S603 # nosec B603
        if result.returncode != 0:
            log.error("FAILED %s (exit code %d): pipeline stopped", name, result.returncode)
            return result.returncode
        log.info("OK %s", name)
    log.info("pipeline finished")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
