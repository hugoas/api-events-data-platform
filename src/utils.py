"""Byte-preserving input and structured logging for the local ingestion job."""

import hashlib
import json
import logging
from pathlib import Path
from typing import Any


def read_file_lines(path: Path) -> tuple[str, list[tuple[int, bytes]]]:
    """Hash original bytes and number physical lines, removing LF or CRLF delimiters."""
    digest = hashlib.sha256()
    lines = []
    with path.open("rb") as source:
        for number, raw in enumerate(source, start=1):
            digest.update(raw)
            payload = raw.removesuffix(b"\n")
            if len(payload) != len(raw):
                payload = payload.removesuffix(b"\r")
            lines.append((number, payload))
    return digest.hexdigest(), lines


def log_status(
    logger: logging.Logger, status: str, *, event: str = "bronze_ingestion", **metrics: Any,
) -> None:
    """Emit aggregate job metadata without payloads or exception messages."""
    level = logging.ERROR if status == "failed" else logging.INFO
    logger.log(level, json.dumps({"event": event, "status": status, **metrics}))
