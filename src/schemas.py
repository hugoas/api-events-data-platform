"""Explicit Bronze, Silver payload, and Gold publication schemas."""

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


RAW_LINE_SCHEMA = StructType([
    StructField("line_number", LongType(), False),
    StructField("raw_payload", BinaryType(), False),
])

EVENT_METADATA_SCHEMA = StructType([
    StructField("event_type", StringType()),
    StructField("transaction", StringType()),
    StructField("environment", StringType()),
    StructField("event_timestamp", TimestampType()),
    StructField("event_date", DateType()),
    StructField("validation_errors", ArrayType(StringType(), containsNull=False), False),
])

BRONZE_SCHEMA = StructType([
    StructField("record_id", StringType(), False),
    StructField("event_hash", StringType(), False),
    StructField("file_hash", StringType(), False),
    StructField("source_file", StringType(), False),
    RAW_LINE_SCHEMA["line_number"],
    StructField("batch_id", StringType(), False),
    RAW_LINE_SCHEMA["raw_payload"],
    *EVENT_METADATA_SCHEMA.fields[:-1],
    StructField("ingestion_timestamp", TimestampType(), False),
    StructField("is_valid", BooleanType(), False),
    EVENT_METADATA_SCHEMA.fields[-1],
])

REQUEST_DATA_SCHEMA = StructType([
    StructField("aplicativo", StructType([
        StructField("id", LongType()),
        StructField("homologado", BooleanType()),
    ])),
    StructField("plano", StructType([StructField("nome", StringType())])),
    StructField("usuario", StructType([StructField("id", LongType())])),
    StructField("startTime", DecimalType(26, 9)),
])

RESPONSE_DATA_SCHEMA = StructType([
    StructField("endTime", DecimalType(26, 9)),
    StructField("httpStatusCode", IntegerType()),
    StructField("period", StringType()),
    StructField("limit", IntegerType()),
])


def _silver_payload_schema(data: StructType, *, response: bool = False) -> StructType:
    integration = [StructField(name, StringType()) for name in (
        "resource", "action", "method", "path", "api_version",
    )]
    if response:
        integration.append(StructField("duration", DoubleType()))
    return StructType([
        StructField("host", StringType()),
        StructField("ip", StringType()),
        StructField("userIdentifier", StructType([StructField("value", StringType())])),
        StructField("integration", StructType([StructField("in", StructType(integration))])),
        StructField("data", data),
        StructField("_corrupt_record", StringType()),
    ])


REQUEST_PAYLOAD_SCHEMA = _silver_payload_schema(REQUEST_DATA_SCHEMA)
RESPONSE_PAYLOAD_SCHEMA = _silver_payload_schema(RESPONSE_DATA_SCHEMA, response=True)

GOLD_REQUEST_DIMENSIONS = [
    StructField("idEmpresa", StringType()),
    StructField("app_id", LongType()),
    StructField("app_homologado", BooleanType()),
    StructField("plano", StringType()),
    StructField("resource", StringType()),
    StructField("method", StringType()),
    StructField("api_version", StringType()),
]

GOLD_METRICS_SCHEMA = StructType([
    StructField("data", DateType()),
    *GOLD_REQUEST_DIMENSIONS,
    StructField("status_code", StringType()),
    StructField("total_calls", LongType()),
    StructField("avg_duration", DoubleType()),
    StructField("p95_duration", DoubleType()),
])

GOLD_AUDIT_SCHEMA = StructType([
    StructField("transaction", StringType()),
    StructField("correlation_status", StringType()),
    StructField("request_record_id", StringType()),
    StructField("response_record_id", StringType()),
    StructField("request_timestamp", TimestampType()),
    StructField("response_timestamp", TimestampType()),
    StructField("data", DateType()),
    StructField("response_date", DateType()),
    *GOLD_REQUEST_DIMENSIONS,
    StructField("startTime", DecimalType(26, 9)),
    StructField("endTime", DecimalType(26, 9)),
    StructField("httpStatusCode", IntegerType()),
    StructField("period", StringType()),
    StructField("limit", IntegerType()),
    StructField("status_code", StringType()),
    StructField("invalid_rate_limit_period", BooleanType()),
    StructField("duration", DoubleType()),
    StructField("common_field_mismatches", ArrayType(StringType())),
    StructField("epoch_elapsed", DecimalType(27, 9)),
    StructField("duration_quality", StringType()),
    StructField("crosses_midnight", BooleanType()),
])
