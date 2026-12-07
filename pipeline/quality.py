"""Data quality report and gate.

    python -m pipeline.quality report   # writes reports/quality_report.json and .txt
    python -m pipeline.quality gate     # exit code 1 unless the report status is PASS

The gate reads the machine-readable "status" field of the JSON report; it
does not search the text for a word, so data content can never change the
verdict.
"""

from __future__ import annotations

import argparse
import json
import logging
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

from pipeline.config import DATABASE_PATH, REPORT_DIR

log = logging.getLogger("pipeline.quality")

CHECKS = [
    # name, SQL returning one number, predicate on that number, description
    ("staging_not_empty", "SELECT COUNT(*) FROM stg_blob_files", lambda n: n > 0,
     "the staging table has at least one row"),
    ("no_blank_messages", "SELECT COUNT(*) FROM stg_blob_files WHERE message IS NULL OR TRIM(message) = ''",
     lambda n: n == 0, "no message is NULL or blank"),
    ("no_quarantined_files", "SELECT COUNT(*) FROM quarantine_blob_files", lambda n: n == 0,
     "no raw file was rejected by the record contract"),
    ("analytics_matches_staging",
     "SELECT (SELECT COUNT(*) FROM stg_blob_files) - (SELECT COUNT(*) FROM analytics_messages)",
     lambda n: n == 0, "the dbt model exposes every staged row"),
]


def build_report(conn: sqlite3.Connection) -> dict:
    results = []
    for name, sql, predicate, description in CHECKS:
        try:
            value = conn.execute(sql).fetchone()[0]
            passed = bool(predicate(value))
        except sqlite3.Error as exc:            # a missing table is a failed check, not a crash
            value, passed = f"error: {exc}", False
        results.append({"check": name, "description": description, "value": value, "passed": passed})
    return {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "database": str(DATABASE_PATH.name),
        "status": "PASS" if all(r["passed"] for r in results) else "FAIL",
        "checks": results,
    }


def render_text(report: dict) -> str:
    lines = ["DATAOPS QUALITY REPORT", "======================", "",
             f"Generated at : {report['generated_at']}", f"Status       : {report['status']}", ""]
    for r in report["checks"]:
        lines.append(f"[{'PASS' if r['passed'] else 'FAIL'}] {r['check']:<26} value={r['value']}  ({r['description']})")
    return "\n".join(lines) + "\n"


def write_report(report: dict, directory: Path = REPORT_DIR) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "quality_report.json"
    path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    (directory / "quality_report.txt").write_text(render_text(report), encoding="utf-8")
    return path


def gate(path: Path) -> bool:
    report = json.loads(path.read_text(encoding="utf-8"))
    return report.get("status") == "PASS"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["report", "gate"])
    args = parser.parse_args(argv)
    path = REPORT_DIR / "quality_report.json"
    if args.command == "report":
        if not DATABASE_PATH.exists():
            log.error("database not found: %s", DATABASE_PATH)
            return 1
        with sqlite3.connect(DATABASE_PATH) as conn:
            report = build_report(conn)
        write_report(report)
        print(render_text(report))
        return 0
    if not path.exists():
        log.error("quality report not found: %s", path)
        return 1
    if gate(path):
        log.info("quality gate passed")
        return 0
    log.error("quality gate failed: see %s", path)
    return 1


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    raise SystemExit(main())
