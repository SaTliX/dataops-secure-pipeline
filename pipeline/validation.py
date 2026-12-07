"""Contract for a raw record. Applied before upload and again before loading."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass

from pipeline.config import MAX_BLOB_BYTES, MAX_MESSAGE_CHARS

_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")


class InvalidRecord(ValueError):
    """The raw content does not respect the record contract."""


@dataclass(frozen=True)
class Record:
    message: str
    source: str | None


def parse_record(content: bytes) -> Record:
    """Parse and validate one raw JSON record.

    The contract: a UTF-8 JSON object, at most MAX_BLOB_BYTES, with a
    non-blank string "message" and an optional string "source".
    """
    if len(content) > MAX_BLOB_BYTES:
        raise InvalidRecord(f"too large: {len(content)} bytes")
    try:
        data = json.loads(content.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidRecord(f"not valid UTF-8 JSON: {exc.__class__.__name__}") from None
    if not isinstance(data, dict):
        raise InvalidRecord("not a JSON object")
    message = data.get("message")
    if not isinstance(message, str) or not message.strip():
        raise InvalidRecord("missing or blank 'message'")
    if len(message) > MAX_MESSAGE_CHARS:
        raise InvalidRecord(f"'message' longer than {MAX_MESSAGE_CHARS} characters")
    source = data.get("source")
    if source is not None and not isinstance(source, str):
        raise InvalidRecord("'source' is not a string")
    return Record(message=message.strip(), source=source)


def safe_name(value: str, what: str) -> str:
    """Names used in blob paths: lowercase letters, digits, '-' and '_' only."""
    if not _NAME.match(value):
        raise ValueError(f"invalid {what}: {value!r}")
    return value
