"""Bronze contract checks against physical lines and persisted Delta snapshots."""

import hashlib
import json
import shutil
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.bronze import ingest_bronze, parse_event
from src.config import Settings
from src.schemas import BRONZE_SCHEMA
from src.utils import read_file_lines


DATASET_HASH = "1a6ea0a3f52400b55cb75075e5db5667ec2a591c21cf348b203ac533a6caa0bf"


def test_physical_lines(tmp_path: Path) -> None:
    """Preserve line ordinals, CRLF/LF, empty lines and an unterminated final payload."""
    source = tmp_path / "physical.jsonl"
    content = b'  {"x":1}  \r\n\n  {"x":1}  \n\xff\r'
    source.write_bytes(content)
    file_hash, lines = read_file_lines(source)
    assert file_hash == hashlib.sha256(content).hexdigest()
    assert lines == [(1, b'  {"x":1}  '), (2, b""), (3, b'  {"x":1}  '), (4, b"\xff\r")]
    assert source.read_bytes() == content
    source.write_bytes(b"")
    assert read_file_lines(source) == (hashlib.sha256(b"").hexdigest(), [])


@pytest.mark.parametrize(("payload", "error"), [
    (b"", "blank_line"),
    (b"\xff", "invalid_utf8"),
    (b'{"x":1,"x":2}', "invalid_or_ambiguous_json"),
    (b'{"x":NaN}', "invalid_or_ambiguous_json"),
    (b'{"x":1e999}', "invalid_or_ambiguous_json"),
    (b"[]", "json_root_not_object"),
    (b'{"date":"2026-07-27T00:00:00"}', "invalid_date"),
])
def test_parser_isolates_invalid_payloads(payload: bytes, error: str) -> None:
    """Identify invalid input while leaving both temporal fields null."""
    metadata = parse_event(payload)
    assert error in metadata.validation_errors
    assert metadata.event_date is None
    assert metadata.event_timestamp is None


def test_bronze_ingestion(spark: SparkSession, settings: Settings, tmp_path: Path) -> None:
    """Reconcile the reference dataset and append a batch with audit edge cases."""
    source = settings.input_path
    table_path = tmp_path / "bronze"
    table_uri = table_path.as_uri()
    original = source.read_bytes()
    payloads = original.split(b"\n")
    if payloads[-1] == b"":
        payloads.pop()
    payloads = [payload.removesuffix(b"\r") for payload in payloads]
    assert hashlib.sha256(original).hexdigest() == DATASET_HASH

    first = ingest_bronze(spark, source, table_path)
    assert (first["inserted_rows"], first["table_rows"], first["invalid_rows"]) == (10000, 10000, 0)
    snapshot = spark.read.format("delta").load(table_uri)
    assert [(field.name, field.dataType.simpleString()) for field in snapshot.schema] == [
        (field.name, field.dataType.simpleString()) for field in BRONZE_SCHEMA
    ]
    rows = snapshot.orderBy("line_number").collect()
    if [bytes(row.raw_payload) for row in rows] != payloads:
        pytest.fail("Raw payload bytes differ from Landing", pytrace=False)
    assert Counter(row.environment for row in rows) == {"api": 9508, "q-api": 492}
    assert Counter(row.event_date for row in rows) == {
        date(2026, 7, 26): 4886, date(2026, 7, 27): 5103, date(2026, 7, 28): 11,
    }
    assert len(rows) - len({row.event_hash for row in rows}) == 50
    assert len({row.record_id for row in rows}) == 10000
    for number, (row, payload) in enumerate(zip(rows, payloads, strict=True), start=1):
        assert row.line_number == number
        assert row.record_id == hashlib.sha256(f"{DATASET_HASH}:{number}".encode()).hexdigest()
        assert row.event_hash == hashlib.sha256(payload).hexdigest()
        assert row.batch_id == row.file_hash == DATASET_HASH
        assert row.source_file == source.name and row.is_valid and row.validation_errors == []
    assert DeltaTable.forPath(spark, table_uri).detail().first().partitionColumns == ["event_date"]

    renamed = tmp_path / "renamed.jsonl"
    shutil.copyfile(source, renamed)
    for path in (source, renamed):
        retried = ingest_bronze(spark, path, table_path)
        assert (retried["inserted_rows"], retried["existing_rows"], retried["table_rows"]) == (0, 10000, 10000)
        assert retried["batch_id"] == DATASET_HASH
    if spark.read.format("delta").load(table_uri).orderBy("line_number").collect() != rows:
        pytest.fail("Reprocessing changed the initial Bronze snapshot", pytrace=False)
    if source.read_bytes() != original or renamed.read_bytes() != original:
        pytest.fail("An input file changed during ingestion", pytrace=False)

    request = json.loads(next(payload for row, payload in zip(rows, payloads, strict=True)
                              if row.event_type == "API - Request"))
    response = json.loads(next(payload for row, payload in zip(rows, payloads, strict=True)
                               if row.event_type == "API - Response"))
    request["date"] = "2026-07-26T23:59:59.123456-03:00"
    response["date"] = "2026-07-27T00:00:00.654321-03:00"
    response["transaction"] = request["transaction"]
    request["unknown"] = {"tracked": [1, True, None]}
    request_bytes = b"  " + json.dumps(request).encode() + b" "
    response_bytes = json.dumps(response).encode()
    invalid_date = json.dumps(dict(request, date="invalid")).encode()
    invalid_type = json.dumps(dict(request, environment="other")).encode()
    fixture_payloads = [request_bytes, response_bytes, b"{malformed", b"", b"\xff", invalid_date, invalid_type]
    other = tmp_path / "second.jsonl"
    other_bytes = b"\r\n".join(fixture_payloads)
    other.write_bytes(other_bytes)
    second = ingest_bronze(spark, other, table_path)
    assert (second["inserted_rows"], second["table_rows"], second["invalid_rows"]) == (7, 10007, 5)
    assert second["batch_id"] == hashlib.sha256(other_bytes).hexdigest()
    persisted = spark.read.format("delta").load(table_uri)
    assert persisted.select("record_id").distinct().count() == 10007
    fixture = (
        persisted.where(F.col("file_hash") == second["batch_id"])
        .select("*", F.date_format("event_timestamp", "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("utc_text"))
        .orderBy("line_number").collect()
    )
    if [bytes(row.raw_payload) for row in fixture] != fixture_payloads:
        pytest.fail("Fixture payload bytes differ from Landing", pytrace=False)
    assert [row.event_date for row in fixture] == [
        date(2026, 7, 26), date(2026, 7, 27), None, None, None, None, date(2026, 7, 26),
    ]
    assert [row.utc_text for row in fixture[:2]] == [
        "2026-07-27 02:59:59.123456", "2026-07-27 03:00:00.654321",
    ]
    assert [row.validation_errors for row in fixture] == [
        [], [], ["invalid_or_ambiguous_json"], ["blank_line"], ["invalid_utf8"],
        ["invalid_date"], ["unknown_environment"],
    ]
    assert parse_event(request_bytes).event_timestamp == datetime(
        2026, 7, 27, 2, 59, 59, 123456, tzinfo=timezone.utc,
    )
    if other.read_bytes() != other_bytes:
        pytest.fail("The fixture changed during ingestion", pytrace=False)
