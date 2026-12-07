"""Settings shared by every pipeline step, read from the environment."""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

RAW_CONTAINER = os.getenv("RAW_CONTAINER", "raw")
DATABASE_PATH = Path(os.getenv("DATAOPS_DB", PROJECT_ROOT / "database" / "dataops.db"))
REPORT_DIR = Path(os.getenv("DATAOPS_REPORTS", PROJECT_ROOT / "reports"))
LOG_DIR = Path(os.getenv("DATAOPS_LOGS", PROJECT_ROOT / "logs"))
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt"

# A raw file larger than this is never downloaded: it goes to quarantine.
MAX_BLOB_BYTES = 1024 * 1024
MAX_MESSAGE_CHARS = 10_000


def storage_connection_string() -> str:
    """The connection string comes from the environment only, never from code."""
    value = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not value:
        raise RuntimeError("AZURE_STORAGE_CONNECTION_STRING is not set (see .env.example).")
    return value
