"""Load the raw zone into the SQLite staging table.

Valid records are upserted (a changed file replaces the old row); invalid or
oversized files go to a quarantine table instead of stopping the load or
being silently dropped.

    python -m pipeline.load
"""

from __future__ import annotations

import hashlib
import logging
import sqlite3
from datetime import UTC, datetime

from azure.storage.blob import BlobServiceClient

from pipeline.config import DATABASE_PATH, MAX_BLOB_BYTES, RAW_CONTAINER, storage_connection_string
from pipeline.validation import InvalidRecord, parse_record

log = logging.getLogger("pipeline.load")

SCHEMA = """
CREATE TABLE IF NOT EXISTS stg_blob_files (
    source_file    TEXT PRIMARY KEY,
    message        TEXT NOT NULL,
    source         TEXT,
    content_sha256 TEXT NOT NULL,
    loaded_at      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quarantine_blob_files (
    source_file    TEXT PRIMARY KEY,
    reason         TEXT NOT NULL,
    content_sha256 TEXT,
    quarantined_at TEXT NOT NULL
);
"""

UPSERT = """
INSERT INTO stg_blob_files (source_file, message, source, content_sha256, loaded_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(source_file) DO UPDATE SET
    message = excluded.message,
    source = excluded.source,
    content_sha256 = excluded.content_sha256,
    loaded_at = excluded.loaded_at
WHERE stg_blob_files.content_sha256 <> excluded.content_sha256
"""

QUARANTINE = """
INSERT INTO quarantine_blob_files (source_file, reason, content_sha256, quarantined_at)
VALUES (?, ?, ?, ?)
ON CONFLICT(source_file) DO UPDATE SET
    reason = excluded.reason,
    content_sha256 = excluded.content_sha256,
    quarantined_at = excluded.quarantined_at
"""


def connect(path=DATABASE_PATH) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    return conn


def load(container, conn: sqlite3.Connection) -> dict[str, int]:
    """Read every blob of the container; one transaction for the whole run."""
    now = datetime.now(UTC).isoformat(timespec="seconds")
    counts = {"loaded": 0, "unchanged": 0, "quarantined": 0}
    with conn:
        for blob in container.list_blobs():
            name = blob.name
            if blob.size is not None and blob.size > MAX_BLOB_BYTES:
                conn.execute(QUARANTINE, (name, f"too large: {blob.size} bytes", None, now))
                conn.execute("DELETE FROM stg_blob_files WHERE source_file = ?", (name,))
                counts["quarantined"] += 1
                log.warning("quarantined %s: too large", name)
                continue
            content = container.download_blob(name).readall()
            digest = hashlib.sha256(content).hexdigest()
            try:
                record = parse_record(content)
            except InvalidRecord as exc:
                conn.execute(QUARANTINE, (name, str(exc), digest, now))
                conn.execute("DELETE FROM stg_blob_files WHERE source_file = ?", (name,))
                counts["quarantined"] += 1
                log.warning("quarantined %s: %s", name, exc)
                continue
            changed = conn.execute(UPSERT, (name, record.message, record.source, digest, now)).rowcount
            conn.execute("DELETE FROM quarantine_blob_files WHERE source_file = ?", (name,))
            counts["loaded" if changed else "unchanged"] += 1
    log.info("load finished: %s", counts)
    return counts


def main() -> int:
    service = BlobServiceClient.from_connection_string(storage_connection_string())
    conn = connect()
    try:
        load(service.get_container_client(RAW_CONTAINER), conn)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    raise SystemExit(main())
