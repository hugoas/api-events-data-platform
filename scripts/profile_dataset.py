"""Profile an API event JSON Lines file and print an aggregate JSON report."""

import argparse
import hashlib
import json
import math
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator, NamedTuple


REQUEST = "API - Request"
RESPONSE = "API - Response"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
TIMESTAMP_TOLERANCE = Decimal("0.000001")
COMMON_FIELDS = {
    "action": (str,), "date": (str,), "environment": (str,),
    "host": (str,), "ip": (str,), "transaction": (str,),
    "userIdentifier.value": (str,),
    **{f"integration.in.{key}": (str,) for key in
       ("resource", "action", "method", "path", "api_version")},
}
REQUIRED_FIELDS = {
    REQUEST: {
        **COMMON_FIELDS, "data.startTime": (int, float),
        "data.usuario.id": (int,), "data.parameters": (dict,),
    },
    RESPONSE: {
        **COMMON_FIELDS, "data.endTime": (int, float),
        "data.httpStatusCode": (int,), "integration.in.duration": (int, float),
    },
}
OPTIONAL_FIELDS = {
    REQUEST: {
        "data.aplicativo.id": (int,), "data.aplicativo.homologado": (bool,),
        "data.plano.nome": (str,),
    },
    RESPONSE: {"data.period": (str,), "data.limit": (int,)},
}
JSON_TYPES = {
    str: "string", bool: "boolean", int: "integer", float: "number",
    dict: "object", list: "array", type(None): "null",
}


class Event(NamedTuple):
    """Validated payload with the metadata needed for deterministic comparison."""

    payload: dict[str, Any]
    timestamp: datetime
    raw_hash: str
    line_number: int
    canonical: str


def field(payload: dict[str, Any], path: str) -> Any:
    """Read a dotted path, yielding null when absent."""
    value: Any = payload
    for name in path.split("."):
        if not isinstance(value, dict):
            return None
        value = value.get(name)
    return value


def schema_paths(payload: dict[str, Any], prefix: str = "") -> Iterator[tuple[str, str]]:
    """Yield observed object fields including nested paths and container types."""
    for key, value in payload.items():
        path = f"{prefix}.{key}" if prefix else key
        yield path, JSON_TYPES[type(value)]
        if isinstance(value, dict):
            yield from schema_paths(value, path)


def finite_number(value: str) -> float:
    """Reject numeric input that cannot be represented as a finite float."""
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("non-finite number")
    return number


def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Reject ambiguous JSON objects containing repeated member names."""
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate object member")
        result[key] = value
    return result


def validate(payload: dict[str, Any]) -> tuple[datetime | None, list[str]]:
    """Check the structural event contract and collect invalidity reasons."""
    issues = []
    kind = payload.get("action")
    supported = isinstance(kind, str) and kind in REQUIRED_FIELDS
    if not supported:
        issues.append("unknown_action")
    if payload.get("environment") not in ("api", "q-api"):
        issues.append("unknown_environment")
    required = REQUIRED_FIELDS[kind] if supported else COMMON_FIELDS
    optional = OPTIONAL_FIELDS[kind] if supported else {}
    for path, types in (required | optional).items():
        value = field(payload, path)
        if value is None:
            if path in required:
                issues.append(f"required:{path}")
        elif type(value) not in types or (isinstance(value, str) and not value.strip()):
            issues.append(f"type_or_empty:{path}")
    timestamp = None
    date = payload.get("date")
    if isinstance(date, str):
        try:
            timestamp = datetime.fromisoformat(date)
            if timestamp.utcoffset() is None:
                timestamp = None
        except ValueError:
            pass
    if timestamp is None:
        issues.append("invalid_date")
    transaction = payload.get("transaction")
    if not isinstance(transaction, str) or not re.fullmatch(r"[0-9a-fA-F]{32}", transaction):
        issues.append("invalid_transaction")
    company = field(payload, "userIdentifier.value")
    if not isinstance(company, str) or not re.fullmatch(r"[0-9]+", company):
        issues.append("invalid_company_identifier")
    return timestamp, issues


def epoch_seconds(timestamp: datetime) -> Decimal:
    """Convert an offset-aware timestamp to epoch seconds at microsecond precision."""
    delta = timestamp - EPOCH
    return Decimal(delta.days * 86400 + delta.seconds) + Decimal(delta.microseconds).scaleb(-6)


def difference_summary(differences: list[Decimal]) -> dict[str, int | str | None]:
    """Summarize signed residuals without exposing any event."""
    return {
        "checked": len(differences),
        "nonzero": sum(value != 0 for value in differences),
        "over_1_microsecond": sum(abs(value) > TIMESTAMP_TOLERANCE for value in differences),
        "min_seconds": str(min(differences)) if differences else None,
        "max_seconds": str(max(differences)) if differences else None,
    }


def group_events(events: list[Event]) -> dict[tuple[str, str], list[Event]]:
    """Group valid events by correlation key and type."""
    groups: dict[tuple[str, str], list[Event]] = defaultdict(list)
    for event in events:
        groups[event.payload["transaction"], event.payload["action"]].append(event)
    return groups


def http_profile(responses: list[Event]) -> dict[str, Any]:
    """Summarize response codes, rate limits, and suspicious duration values."""
    statuses: Counter[int] = Counter()
    periods: Counter[str] = Counter()
    limits: Counter[str] = Counter()
    anomalies: Counter[str] = Counter()
    for event in responses:
        data = event.payload["data"]
        status = data["httpStatusCode"]
        statuses[status] += 1
        if status == 429:
            periods[data.get("period") or "<missing>"] += 1
            limits[str(data.get("limit"))] += 1
        elif data.get("period") is not None or data.get("limit") is not None:
            anomalies["rate_limit_fields_on_other_status"] += 1
        if not 100 <= status <= 599:
            anomalies["http_status_out_of_range"] += 1
        duration = field(event.payload, "integration.in.duration")
        if duration <= 0:
            anomalies["negative_duration" if duration < 0 else "zero_duration"] += 1
    return {"status": statuses, "rate_limit_period": periods, "rate_limit_limit": limits,
            "anomalies": anomalies}


def scope_profile(events: list[Event]) -> dict[str, Any]:
    """Profile duplicate groups, one-to-one pairing, and duration consistency."""
    groups = group_events(events)
    requests, responses = {}, {}
    destinations = {REQUEST: requests, RESPONSE: responses}
    for (transaction, kind), candidates in groups.items():
        # Every candidate comes from the same file, so its file hash is constant.
        selected = max(candidates, key=lambda item: (
            item.timestamp, -item.line_number,
        ))
        destinations[kind][transaction] = selected

    matched = requests.keys() & responses.keys()
    daily_calls: Counter[str] = Counter()
    cross_midnight: Counter[str] = Counter()
    dimension_mismatches: Counter[str] = Counter()
    duration_errors = []
    iso_duration_errors = []
    negative_elapsed = 0
    cross_environment = 0
    for transaction in sorted(matched):
        request, response = requests[transaction], responses[transaction]
        day, response_day = request.timestamp.date(), response.timestamp.date()
        daily_calls[str(day)] += 1
        if day != response_day:
            cross_midnight[f"{day} -> {response_day}"] += 1
        cross_environment += request.payload["environment"] != response.payload["environment"]
        for path in ("userIdentifier.value", *(p for p in COMMON_FIELDS if p.startswith("integration."))):
            if field(request.payload, path) != field(response.payload, path):
                dimension_mismatches[path] += 1
        end = Decimal(str(field(response.payload, "data.endTime")))
        start = Decimal(str(field(request.payload, "data.startTime")))
        duration = Decimal(str(field(response.payload, "integration.in.duration")))
        negative_elapsed += end < start
        duration_errors.append(end - start - duration)
        iso_duration_errors.append(
            epoch_seconds(response.timestamp) - epoch_seconds(request.timestamp) - duration
        )
    response_rows = [event for event in events if event.payload["action"] == RESPONSE]
    absent_or_null = {
        kind: {
            path: sum(field(event.payload, path) is None for event in selected.values())
            for path in OPTIONAL_FIELDS[kind]
        }
        for kind, selected in destinations.items()
    }
    return {
        "valid_rows": len(events),
        "distinct_transactions": len(requests.keys() | responses.keys()),
        "rows_per_transaction": Counter(Counter(event.payload["transaction"] for event in events).values()),
        "distinct_transaction_type_keys": len(groups),
        "extra_rows_by_transaction_type": len(events) - len(groups),
        "divergent_transaction_type_keys": sum(
            len({event.canonical for event in group}) > 1 for group in groups.values()
        ),
        "requests": len(requests),
        "responses": len(responses),
        "paired": len(matched),
        "request_orphans": len(requests) - len(matched),
        "response_orphans": len(responses) - len(matched),
        "request_orphan_rows_before_deduplication": sum(
            len(groups[transaction, REQUEST]) for transaction in requests.keys() - matched
        ),
        "response_orphan_rows_before_deduplication": sum(
            len(groups[transaction, RESPONSE]) for transaction in responses.keys() - matched
        ),
        "optional_absent_or_null_deduplicated": absent_or_null,
        "paired_across_environments": cross_environment,
        "pair_field_mismatches": dimension_mismatches,
        "cross_midnight": cross_midnight,
        "calls_by_request_day": daily_calls,
        "negative_elapsed": negative_elapsed,
        "epoch_elapsed_minus_duration": difference_summary(duration_errors),
        "iso_elapsed_minus_duration": difference_summary(iso_duration_errors),
        "http_raw": http_profile(response_rows),
        "http_deduplicated": http_profile(list(responses.values())),
    }


def profile_dataset(path: Path) -> dict[str, Any]:
    """Read every physical line and build the independent reconciliation report."""
    file_hash = hashlib.sha256()
    raw_counts: Counter[str] = Counter()
    normalized_counts: Counter[str] = Counter()
    invalid: Counter[str] = Counter()
    distribution: Counter[str] = Counter()
    offsets: Counter[str] = Counter()
    schema: dict[str, dict[str, Counter[str]]] = defaultdict(lambda: defaultdict(Counter))
    objects_by_kind: Counter[str] = Counter()
    events: list[Event] = []
    date_residuals: dict[str, list[Decimal]] = defaultdict(list)
    byte_count = line_count = object_count = parsed_count = 0
    with path.open("rb") as source:
        for line_count, raw in enumerate(source, 1):
            file_hash.update(raw)
            byte_count += len(raw)
            content = raw.removesuffix(b"\r\n") if raw.endswith(b"\r\n") else raw.removesuffix(b"\n")
            raw_hash = hashlib.sha256(content).hexdigest()
            raw_counts[raw_hash] += 1
            try:
                payload = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object,
                                     parse_float=finite_number, parse_constant=finite_number)
            except (ValueError, RecursionError):
                invalid["json_decode_or_ambiguous_object"] += 1
                continue
            parsed_count += 1
            if not isinstance(payload, dict):
                invalid["json_root_not_object"] += 1
                continue
            object_count += 1
            action = payload.get("action")
            kind = action if action in (REQUEST, RESPONSE) else "<unknown>"
            objects_by_kind[kind] += 1
            for name, field_type in schema_paths(payload):
                schema[kind][name][field_type] += 1
            timestamp, issues = validate(payload)
            if issues:
                invalid.update(issues)
                continue
            assert timestamp is not None
            canonical = json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
            normalized_counts[canonical] += 1
            events.append(Event(payload, timestamp, raw_hash, line_count, canonical))
            distribution[f"{payload['environment']} | {kind} | {timestamp.date()}"] += 1
            offsets[timestamp.strftime("%z")] += 1
            time_field = "data.startTime" if kind == REQUEST else "data.endTime"
            date_residuals[kind].append(epoch_seconds(timestamp) - Decimal(str(field(payload, time_field))))

    schema_report = {
        kind: {
            name: {"types": counts, "absent": objects_by_kind[kind] - sum(counts.values())}
            for name, counts in fields.items()
        }
        for kind, fields in schema.items()
    }
    for kind, fields in schema_report.items():
        for name in REQUIRED_FIELDS.get(kind, {}) | OPTIONAL_FIELDS.get(kind, {}):
            fields.setdefault(name, {"types": {}, "absent": objects_by_kind[kind]})

    all_events = scope_profile(events)
    production = scope_profile([event for event in events if event.payload["environment"] == "api"])
    staging = scope_profile([event for event in events if event.payload["environment"] == "q-api"])
    reconciliation = {
        "bronze_rows": line_count,
        "invalid_rows": line_count - len(events),
        "non_production_valid_rows": staging["valid_rows"],
        "production_duplicate_rows": production["extra_rows_by_transaction_type"],
        "silver_request_rows": production["requests"],
        "silver_response_rows": production["responses"],
        "gold_calls": production["paired"],
        "request_orphans": production["request_orphans"],
        "response_orphans": production["response_orphans"],
    }
    assert line_count == (
        reconciliation["invalid_rows"] + staging["valid_rows"]
        + production["extra_rows_by_transaction_type"] + production["requests"] + production["responses"]
    )
    assert production["requests"] == production["paired"] + production["request_orphans"]
    assert production["responses"] == production["paired"] + production["response_orphans"]
    assert sum(production["calls_by_request_day"].values()) == production["paired"]
    return {
        "file": path.name, "bytes": byte_count, "sha256": file_hash.hexdigest(),
        "lines": line_count, "json_values": parsed_count, "json_objects": object_count,
        "valid_events": len(events), "invalid_events": line_count - len(events),
        "invalid_reasons": invalid, "valid_distribution": distribution, "offsets": offsets,
        "first_event": min((event.timestamp for event in events), default=None),
        "last_event": max((event.timestamp for event in events), default=None),
        "exact_duplicate_groups": sum(count > 1 for count in raw_counts.values()),
        "exact_duplicate_extra_rows": line_count - len(raw_counts),
        "normalized_duplicate_extra_valid_rows": len(events) - len(normalized_counts),
        "schema_by_event_type": schema_report,
        "date_minus_epoch_by_type": {kind: difference_summary(values)
                                     for kind, values in date_residuals.items()},
        "all": all_events, "production": production, "staging": staging,
        "expected_reconciliation": reconciliation,
    }


def main() -> None:
    """Run the profiler on the explicitly supplied input."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help="UTF-8 JSON Lines file")
    args = parser.parse_args()
    print(json.dumps(profile_dataset(args.input), indent=2, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
