"""End-to-end run against a real Azurite emulator and dbt.

Skipped unless AZURE_STORAGE_CONNECTION_STRING is set. In CI, Azurite runs as
a service container.
"""

from __future__ import annotations

import json
import os
import subprocess  # nosec B404
import sys
import uuid

import pytest
from azure.storage.blob import BlobServiceClient

from pipeline.config import PROJECT_ROOT

pytestmark = pytest.mark.skipif(
    not os.getenv("AZURE_STORAGE_CONNECTION_STRING"), reason="needs Azurite (AZURE_STORAGE_CONNECTION_STRING)")


@pytest.fixture
def env(tmp_path):
    container = f"raw-{uuid.uuid4().hex[:12]}"
    database = tmp_path / "database"
    values = {
        **os.environ,
        "RAW_CONTAINER": container,
        "DATAOPS_DB": str(database / "dataops.db"),
        "DATAOPS_DB_DIR": str(database),
        "DATAOPS_REPORTS": str(tmp_path / "reports"),
        "DATAOPS_LOGS": str(tmp_path / "logs"),
        "DBT_TARGET_PATH": str(tmp_path / "dbt-target"),
        "DBT_LOG_PATH": str(tmp_path / "dbt-logs"),
    }
    yield values
    service = BlobServiceClient.from_connection_string(os.environ["AZURE_STORAGE_CONNECTION_STRING"])
    service.delete_container(container)


def pipeline(env, *args):
    return subprocess.run([sys.executable, "-m", "pipeline.run", *args], cwd=PROJECT_ROOT, env=env,
                          capture_output=True, text=True, check=False)  # nosec B603


def test_full_pipeline_then_bad_file_blocks_the_gate(env, tmp_path):
    samples = sorted(str(p) for p in (PROJECT_ROOT / "data" / "samples").glob("*.json"))
    result = pipeline(env, "--ingest", *samples, "--source", "demo")
    assert result.returncode == 0, result.stdout + result.stderr
    report = json.loads((tmp_path / "reports" / "quality_report.json").read_text())
    assert report["status"] == "PASS"
    assert {c["check"]: c["value"] for c in report["checks"]}["staging_not_empty"] == len(samples)

    # Another producer drops a malformed file straight into the raw zone.
    service = BlobServiceClient.from_connection_string(os.environ["AZURE_STORAGE_CONNECTION_STRING"])
    service.get_blob_client(env["RAW_CONTAINER"], "demo/year=2026/month=05/day=11/broken.json").upload_blob(b"{oops")

    result = pipeline(env)
    assert result.returncode != 0
    assert "FAILED quality gate" in result.stdout + result.stderr
    report = json.loads((tmp_path / "reports" / "quality_report.json").read_text())
    failed = [c["check"] for c in report["checks"] if not c["passed"]]
    assert failed == ["no_quarantined_files"]
