"""Upload local JSON files to the raw zone, partitioned by source and date.

    python -m pipeline.ingest data/samples/*.json --source bitcoin
"""

from __future__ import annotations

import argparse
import logging
from datetime import date
from pathlib import Path

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient, ContentSettings

from pipeline.config import RAW_CONTAINER, storage_connection_string
from pipeline.validation import InvalidRecord, parse_record, safe_name

log = logging.getLogger("pipeline.ingest")


def blob_path(source: str, day: date, file_name: str) -> str:
    stem = safe_name(Path(file_name).stem.lower(), "file name")
    return f"{safe_name(source, 'source')}/year={day:%Y}/month={day:%m}/day={day:%d}/{stem}.json"


def upload(files: list[Path], source: str, day: date, container) -> list[str]:
    """Validate every file first; upload only if they are all valid."""
    payloads = []
    for path in files:
        content = path.read_bytes()
        try:
            parse_record(content)
        except InvalidRecord as exc:
            raise InvalidRecord(f"{path.name}: {exc}") from None
        payloads.append((blob_path(source, day, path.name), content))

    try:
        container.create_container()
    except ResourceExistsError:
        pass

    for name, content in payloads:
        container.upload_blob(
            name, content, overwrite=True,
            content_settings=ContentSettings(content_type="application/json"),
        )
        log.info("uploaded %s", name)
    return [name for name, _ in payloads]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument("--source", required=True)
    parser.add_argument("--date", type=date.fromisoformat, default=date.today())
    args = parser.parse_args(argv)
    service = BlobServiceClient.from_connection_string(storage_connection_string())
    try:
        upload(args.files, args.source, args.date, service.get_container_client(RAW_CONTAINER))
    except InvalidRecord as exc:
        log.error("nothing uploaded, invalid file: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    raise SystemExit(main())
