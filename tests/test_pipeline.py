"""Unit tests: no network, no Azurite, no dbt."""

from __future__ import annotations

import ast
import json
import sqlite3
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from pipeline import ingest, load, quality, run, secrets_scan
from pipeline.config import MAX_BLOB_BYTES, PROJECT_ROOT
from pipeline.validation import InvalidRecord, parse_record, safe_name


class FakeContainer:
    """Minimal stand-in for azure.storage.blob.ContainerClient."""

    def __init__(self, blobs: dict[str, bytes] | None = None):
        self.blobs = dict(blobs or {})
        self.created = False

    def create_container(self):
        self.created = True

    def upload_blob(self, name, data, overwrite, content_settings):
        assert overwrite and content_settings.content_type == "application/json"
        self.blobs[name] = data

    def list_blobs(self):
        return [SimpleNamespace(name=n, size=len(c)) for n, c in sorted(self.blobs.items())]

    def download_blob(self, name):
        return SimpleNamespace(readall=lambda: self.blobs[name])


def record(message="hello", **extra) -> bytes:
    return json.dumps({"message": message, **extra}).encode()


# ---------------------------------------------------------------- record contract

def test_valid_record_is_trimmed():
    r = parse_record(record("  hi  ", source="feed"))
    assert (r.message, r.source) == ("hi", "feed")


@pytest.mark.parametrize("content, reason", [
    (b"{not json", "not valid UTF-8 JSON"),
    (b"\xff\xfe", "not valid UTF-8 JSON"),
    (b"[1, 2]", "not a JSON object"),
    (b"{}", "missing or blank"),
    (record("   "), "missing or blank"),
    (json.dumps({"message": 42}).encode(), "missing or blank"),
    (record(source=7), "'source' is not a string"),
    (record("x" * 10_001), "longer than"),
    (b" " * (MAX_BLOB_BYTES + 1), "too large"),
])
def test_invalid_records_are_rejected(content, reason):
    with pytest.raises(InvalidRecord, match=reason):
        parse_record(content)


@pytest.mark.parametrize("value", ["../etc", "a/b", "UPPER", "", "x" * 64, "-lead", "semi;colon"])
def test_unsafe_names_are_rejected(value):
    with pytest.raises(ValueError):
        safe_name(value, "source")


# ---------------------------------------------------------------- ingest

def test_blob_path_is_partitioned_by_date():
    assert ingest.blob_path("bitcoin", date(2026, 5, 10), "Test_3.json") == \
        "bitcoin/year=2026/month=05/day=10/test_3.json"


def test_ingest_uploads_nothing_if_one_file_is_invalid(tmp_path):
    good, bad = tmp_path / "good.json", tmp_path / "bad.json"
    good.write_bytes(record())
    bad.write_bytes(b"{}")
    container = FakeContainer()
    with pytest.raises(InvalidRecord, match=r"bad\.json"):
        ingest.upload([good, bad], "feed", date(2026, 1, 1), container)
    assert container.blobs == {}


def test_ingest_uploads_valid_files(tmp_path):
    f = tmp_path / "one.json"
    f.write_bytes(record())
    container = FakeContainer()
    names = ingest.upload([f], "feed", date(2026, 1, 2), container)
    assert container.created and names == ["feed/year=2026/month=01/day=02/one.json"]


# ---------------------------------------------------------------- load

@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.executescript(load.SCHEMA)
    yield conn
    conn.close()


def rows(conn, table):
    return conn.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()


def test_load_upserts_and_quarantines(db):
    container = FakeContainer({"a.json": record("one"), "b.json": b"{broken", "c.json": record("")})
    assert load.load(container, db) == {"loaded": 1, "unchanged": 0, "quarantined": 2}
    assert [r[0] for r in rows(db, "stg_blob_files")] == ["a.json"]
    assert {r[0] for r in rows(db, "quarantine_blob_files")} == {"b.json", "c.json"}


def test_reload_is_idempotent_and_picks_up_changes(db):
    container = FakeContainer({"a.json": record("one")})
    load.load(container, db)
    assert load.load(container, db)["unchanged"] == 1
    container.blobs["a.json"] = record("one, corrected")     # overwritten upstream
    assert load.load(container, db)["loaded"] == 1
    assert rows(db, "stg_blob_files")[0][1] == "one, corrected"


def test_fixed_file_leaves_quarantine_and_broken_file_leaves_staging(db):
    container = FakeContainer({"a.json": b"{broken"})
    load.load(container, db)
    container.blobs["a.json"] = record("fixed")
    load.load(container, db)
    assert rows(db, "quarantine_blob_files") == [] and len(rows(db, "stg_blob_files")) == 1
    container.blobs["a.json"] = b"{broken again"
    load.load(container, db)
    assert rows(db, "stg_blob_files") == [] and len(rows(db, "quarantine_blob_files")) == 1


def test_oversized_blob_is_never_downloaded(db):
    class Huge(FakeContainer):
        def list_blobs(self):
            return [SimpleNamespace(name="huge.json", size=MAX_BLOB_BYTES + 1)]

        def download_blob(self, name):
            raise AssertionError("must not download")

    assert load.load(Huge(), db)["quarantined"] == 1


# ---------------------------------------------------------------- quality

def staged_db(*messages, quarantined=0, with_model=True):
    conn = sqlite3.connect(":memory:")
    conn.executescript(load.SCHEMA)
    for i, m in enumerate(messages):
        conn.execute("INSERT INTO stg_blob_files VALUES (?, ?, NULL, 'h', 't')", (f"f{i}", m))
    for i in range(quarantined):
        conn.execute("INSERT INTO quarantine_blob_files VALUES (?, 'r', NULL, 't')", (f"q{i}",))
    if with_model:
        conn.execute("CREATE VIEW analytics_messages AS SELECT * FROM stg_blob_files")
    return conn


def failed_checks(conn):
    report = quality.build_report(conn)
    return report["status"], [c["check"] for c in report["checks"] if not c["passed"]]


def test_quality_passes_on_clean_data():
    assert failed_checks(staged_db("a", "b")) == ("PASS", [])


@pytest.mark.parametrize("conn, failed", [
    (staged_db(), ["staging_not_empty"]),
    (staged_db("a", "  "), ["no_blank_messages"]),
    (staged_db("a", quarantined=1), ["no_quarantined_files"]),
    (staged_db("a", with_model=False), ["analytics_matches_staging"]),
])
def test_quality_fails(conn, failed):
    assert failed_checks(conn) == ("FAIL", failed)


def test_gate_reads_status_field_not_text(tmp_path):
    # The data says WARNING, the status says PASS: the gate must pass.
    conn = staged_db("WARNING: price spike")
    path = quality.write_report(quality.build_report(conn), tmp_path)
    (tmp_path / "quality_report.txt").write_text("WARNING WARNING")  # the old gate searched this text
    assert quality.gate(path) is True
    path.write_text(json.dumps({"status": "FAIL"}))
    assert quality.gate(path) is False


# ---------------------------------------------------------------- secrets scan

AZURE_KEY = "Zm9vYmFyYmF6cXV4" * 5 + "=="  # random-looking, not a real key


@pytest.mark.parametrize("line, rule", [
    (f"conn = 'DefaultEndpointsProtocol=https;AccountName=x;AccountKey={AZURE_KEY}'", "azure-storage-account-key"),
    ("url = 'https://x.blob.core.windows.net/c?sv=2024&sig=" + "Ab1" * 12 + "'", "azure-sas-signature"),
    ("-----BEGIN RSA PRIVATE KEY-----", "private-key"),  # secrets-scan: allow gitleaks:allow
    ("aws = 'AKIA" + "ABCDEFGHIJ234567" + "'", "aws-access-key-id"),
    ("AIRFLOW__CORE__FERNET_KEY: q8Zt4kP0vXnR2mWs9LcY", "assigned-secret"),  # secrets-scan: allow gitleaks:allow
    ('db_password = "S3cr3t-Value-42"', "assigned-secret"),  # secrets-scan: allow gitleaks:allow
])
def test_secret_values_are_found(line, rule):
    assert [f.rule for f in secrets_scan.scan_text(line, "x")] == [rule]


@pytest.mark.parametrize("line", [
    "SENSITIVE_KEYWORDS = ['password', 'secret', 'token']",      # talking about secrets
    "password = os.getenv('DB_PASSWORD')",
    "POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:?set it in .env}",
    "secret_key = {{ env_var('SECRET_KEY') }}",
    "AIRFLOW_ADMIN_PASSWORD=CHANGE_ME",
    "token = <your-token-here>",
    "AccountKey=" + secrets_scan.AZURITE_DEV_KEY,                   # public emulator key
    f"AccountKey={AZURE_KEY}  # secrets-scan: allow",
])
def test_references_and_known_values_are_not_findings(line):
    assert secrets_scan.scan_text(line, "x") == []


def test_finding_does_not_print_the_value():
    finding = secrets_scan.scan_text('api_key = "x9Kq2LmZ8pW4rT"', "conf.py")[0]  # secrets-scan: allow gitleaks:allow
    assert "x9Kq" not in str(finding) and str(finding) == "conf.py:1: assigned-secret"


def test_repository_has_no_secret():
    assert secrets_scan.scan(PROJECT_ROOT) == []


def test_scan_skips_ignored_folders(tmp_path):
    (tmp_path / "target").mkdir()
    (tmp_path / "target" / "x.py").write_text('api_key = "x9Kq2LmZ8pW4rT"')  # secrets-scan: allow gitleaks:allow
    (tmp_path / "ok.py").write_text("print('hello')")
    assert secrets_scan.scan(tmp_path) == []


# ---------------------------------------------------------------- orchestration

def test_pipeline_order_and_no_shell():
    plan = run.steps([Path("data/samples/a.json")], "demo")
    assert [name for name, _ in plan] == [
        "security scan", "ingest", "load raw to staging", "dbt run", "dbt test", "quality report", "quality gate"]
    assert all(isinstance(argv, list) for _, argv in plan)


def test_dag_runs_security_first_and_gate_last():
    source = (PROJECT_ROOT / "airflow" / "dags" / "dataops_pipeline.py").read_text(encoding="utf-8")
    chain = next(node for node in ast.walk(ast.parse(source))
                 if isinstance(node, ast.Expr) and isinstance(node.value, ast.BinOp))
    order, node = [], chain.value
    while isinstance(node, ast.BinOp):
        order.insert(0, node.right.id)
        node = node.left
    order.insert(0, node.id)
    assert order == ["security_scan", "load_raw", "dbt_run", "dbt_test", "quality_report", "quality_gate"]
    assert "shell=True" not in source
