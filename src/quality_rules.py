"""Spark checks over pinned Medallion snapshots."""

import json
import os
from dataclasses import dataclass
from functools import reduce
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StructType

from src.config import Settings
from src.data_quality import Report, Rule
from src.gold import MATCHED, METRIC_DIMENSIONS, RATE_LIMIT_PERIODS, REQUEST_ONLY, RESPONSE_ONLY, correlate_calls
from src.schemas import BRONZE_SCHEMA, GOLD_AUDIT_SCHEMA, GOLD_METRICS_SCHEMA, RAW_LINE_SCHEMA
from src.silver import AUDIT, EVENT_TYPES, LINEAGE, flatten_winners
from src.utils import read_file_lines


BASE = {
    "availability": ("availability", "ERROR", "Tabela Delta deve estar acessível."),
    "schema": ("schema", "ERROR", "Nomes e tipos das colunas devem corresponder ao contrato."),
    "partition": ("layout", "ERROR", "Colunas físicas de partição devem corresponder ao contrato."),
}
BRONZE = BASE | {
    "identity": ("uniqueness", "ERROR", "Identidade da ocorrência deve ser preenchida e única."),
    "metadata": ("completeness", "ERROR", "Metadados de ingestão e consistência da validação."),
    "hashes": ("integrity", "ERROR", "Hashes do arquivo e da ocorrência devem ser coerentes."),
    "preservation": ("integrity", "ERROR", "Ocorrências do arquivo configurado devem ser preservadas integralmente."),
    "invalid": ("validity", "WARNING", "Quantidade de registros inválidos preservados na Bronze."),
    "distribution": ("distribution", "INFO", "Distribuição por ambiente e tipo em categorias controladas."),
    "duplicates": ("distribution", "INFO", "Ocorrências adicionais de payloads exatos dentro de cada arquivo."),
}
SILVER = BASE | {
    "transaction": ("uniqueness", "ERROR", "Transação deve ser única e preenchida."),
    "production": ("validity", "ERROR", "Sobreviventes devem ser de produção e do tipo esperado."),
    "lineage": ("integrity", "ERROR", "Cada sobrevivente deve corresponder à sua ocorrência Bronze elegível."),
    "reconciliation": ("reconciliation", "ERROR", "Candidatos, exclusões, duplicatas e sobreviventes devem reconciliar."),
    "nullable": ("completeness", "ERROR", "Campos opcionais devem preservar a nulabilidade da origem."),
    "temporal": ("validity", "ERROR", "Instante e data local do evento e epoch devem estar preenchidos."),
    "conflicts": ("consistency", "WARNING", "Transações com variantes divergentes de payload."),
}
SILVER_REQUEST = SILVER | {
    "anonymous": ("integrity", "ERROR", "O identificador anônimo zero deve ser preservado."),
}
SILVER_RESPONSE = SILVER | {
    "rate_limit": ("validity", "WARNING", "Períodos usados para rate limit devem pertencer ao domínio previsto."),
}
GOLD_AUDIT = BASE | {
    "transaction": ("uniqueness", "ERROR", "Transação auditada deve ser única e preenchida."),
    "reconciliation": ("reconciliation", "ERROR", "Pares e órfãos devem reconciliar com as entradas Silver."),
    "lineage": ("integrity", "ERROR", "Lados da auditoria devem corresponder aos registros Silver."),
    "temporal": ("consistency", "ERROR", "Epochs, duração em segundos, classificação e partição lógica devem ser coerentes."),
    "invalid_duration": ("validity", "WARNING", "Pares com duração imprópria para o cálculo de latência."),
    "unmapped_status": ("validity", "WARNING", "Pares com status HTTP sem descrição mapeada."),
    "rate_limit": ("validity", "WARNING", "Respostas HTTP 429 com período inválido."),
    "long_calls": ("distribution", "INFO", "Concentração da duração válida em chamadas longas."),
    "hosts": ("consistency", "INFO", "Divergência observada de host entre os lados do par."),
}
GOLD_METRICS = BASE | {
    "grain": ("uniqueness", "ERROR", "Combinação das nove dimensões deve ser única, incluindo nulos opcionais."),
    "positive_calls": ("validity", "ERROR", "Cada grupo deve conter pelo menos uma chamada."),
    "reconciliation": ("reconciliation", "ERROR", "Contagem por grupo e total devem reconciliar com os pares da auditoria."),
    "latency": ("validity", "ERROR", "Média e p95 devem respeitar a presença de durações válidas e seu domínio."),
}
VERSIONS = Rule("gold.snapshots", "gold", "publication", "freshness", "ERROR",
                "As versões observadas devem corresponder ao recibo ou aos metadados da publicação.")


@dataclass
class Snapshot:
    frame: DataFrame
    version: int
    partitions: list[str]
    metadata: str | None
    table_id: str | None = None


class TableChecks:
    """Record scoped checks and consistent blocked outcomes."""

    def __init__(self, report: Report, layer: str, table: str, specs: dict[str, tuple[str, str, str]]) -> None:
        self.report = report
        self.name = f"{layer}.{table}"
        self.rules = {key: Rule(f"{self.name}.{key}", layer, table, *spec) for key, spec in specs.items()}

    def check(self, name: str, observed: Any, expected: Any, *, affected: int | None = None) -> bool:
        passed = observed == expected
        self.report.add(self.rules[name], observed, expected, passed=passed, affected=affected)
        return passed

    def zero(self, name: str, count: int) -> None:
        self.check(name, count, 0, affected=count)

    def info(self, name: str, value: Any) -> None:
        self.report.add(self.rules[name], value, "indicator")

    def skip(self, reason: str) -> None:
        self.report.skip_pending(self.rules.values(), reason)


def _open(spark: SparkSession, path: Path) -> Snapshot:
    table = DeltaTable.forPath(spark, str(path))
    last = table.history(1).select("version", "userMetadata").first()
    frame = spark.read.format("delta").option("versionAsOf", last.version).load(str(path))
    detail = table.detail().first()
    return Snapshot(frame, last.version, list(detail.partitionColumns), last.userMetadata, detail.id)


def _schema(frame: DataFrame) -> dict[str, str]:
    return {field.name: field.dataType.simpleString() for field in frame.schema}


def _silver_schema(spark: SparkSession, name: str) -> dict[str, str]:
    expected = spark.createDataFrame([], BRONZE_SCHEMA).select(
        *LINEAGE, F.lit(None).cast("string").alias("_json"),
        *(F.lit(None).cast("bigint").alias(field) for field in AUDIT),
    )
    return _schema(flatten_winners(expected, name).drop("_schema_mismatch"))


def _read(
    spark: SparkSession, path: Path, checks: TableChecks, contract: StructType | dict[str, str],
    partitions: list[str],
) -> Snapshot | None:
    try:
        snapshot = _open(spark, path)
    except Exception as error:
        checks.check("availability", type(error).__name__, "readable Delta snapshot")
        checks.skip("table_unavailable")
        return None
    checks.report.versions[checks.name] = snapshot.version
    if snapshot.table_id is not None:
        checks.report.table_ids[checks.name] = snapshot.table_id
    checks.check("availability", "readable Delta snapshot", "readable Delta snapshot")
    checks.check("partition", snapshot.partitions, partitions)
    expected = contract if isinstance(contract, dict) else {
        field.name: field.dataType.simpleString() for field in contract
    }
    if not checks.check("schema", _schema(snapshot.frame), expected):
        checks.skip("incompatible_schema")
        return None
    return snapshot


def _diff(left: DataFrame, right: DataFrame, columns: list[str] | tuple[str, ...]) -> int:
    """Count multiset differences, treating null dimensions as group values."""
    actual, expected = left.select(*columns), right.select(*columns)
    return actual.exceptAll(expected).unionByName(expected.exceptAll(actual)).count()


def _duplicates(frame: DataFrame, key: str) -> int:
    stats = frame.agg(F.count("*").alias("rows"), F.countDistinct(key).alias("distinct")).first()
    return stats.rows - stats.distinct


def _bronze(spark: SparkSession, settings: Settings, frame: DataFrame, checks: TableChecks) -> None:
    record, file_hash, event_hash = (F.col(name) for name in ("record_id", "file_hash", "event_hash"))
    metadata_missing = reduce(lambda a, b: a | b, (
        F.col(name).isNull() for name in (
            "source_file", "line_number", "batch_id", "raw_payload", "ingestion_timestamp",
            "is_valid", "validation_errors",
        )
    ))
    metadata_bad = (metadata_missing | (F.col("line_number") <= 0) | (F.trim("source_file") == "")
                    | ~F.col("batch_id").eqNullSafe(file_hash)
                    | ~F.col("is_valid").eqNullSafe(F.size("validation_errors") == 0))
    hashes_bad = (
        ~F.coalesce(file_hash.rlike("^[0-9a-f]{64}$"), F.lit(False))
        | ~event_hash.eqNullSafe(F.sha2("raw_payload", 256))
        | ~record.eqNullSafe(F.sha2(F.concat_ws(":", "file_hash", "line_number"), 256))
    )
    stats = frame.agg(
        F.count("*").alias("rows"), F.countDistinct("record_id").alias("keys"),
        F.count_if(metadata_bad).alias("bad_metadata"), F.count_if(hashes_bad).alias("bad_hashes"),
        F.count_if(F.col("is_valid").eqNullSafe(F.lit(False))).alias("invalid"),
        F.countDistinct("file_hash", "event_hash").alias("unique_payloads"),
    ).first()
    checks.zero("identity", stats.rows - stats.keys)
    checks.zero("metadata", stats.bad_metadata)
    checks.zero("hashes", stats.bad_hashes)
    checks.zero("invalid", stats.invalid)
    checks.info("duplicates", {"occurrences": stats.rows, "extra_exact_occurrences": stats.rows - stats.unique_payloads})
    safe = frame.select(
        F.when(F.col("environment").isin("api", "q-api"), F.col("environment")).otherwise("other").alias("environment"),
        F.when(F.col("event_type").isin(*EVENT_TYPES.values()), F.col("event_type")).otherwise("other").alias("event_type"),
    )
    checks.info("distribution", [row.asDict() for row in safe.groupBy(
        "environment", "event_type",
    ).count().orderBy("environment", "event_type").collect()])
    digest, lines = read_file_lines(settings.input_path)
    expected = spark.createDataFrame(lines, RAW_LINE_SCHEMA).select(
        "line_number", F.sha2("raw_payload", 256).alias("event_hash"),
    )
    actual = frame.where(file_hash == digest)
    checks.zero("preservation", _diff(actual, expected, ("line_number", "event_hash")))


def _silver(frame: DataFrame, bronze: DataFrame, name: str, checks: TableChecks) -> None:
    kind = EVENT_TYPES[name]
    epoch = "startTime" if name == "api_request" else "endTime"
    stats = frame.agg(
        F.count("*").alias("rows"), F.countDistinct("transaction").alias("keys"),
        F.count_if(~F.col("environment").eqNullSafe(F.lit("api"))
                   | ~F.col("event_type").eqNullSafe(F.lit(kind))).alias("nonproduction"),
        F.count_if(F.col("event_timestamp").isNull() | F.col("event_date").isNull()
                   | F.col(epoch).isNull()).alias("invalid_time"),
        F.count_if(F.col("divergent_payload_count") > 0).alias("conflicts"),
        F.coalesce(F.sum("candidate_count"), F.lit(0)).alias("candidates"),
    ).first()
    checks.zero("transaction", stats.rows - stats.keys)
    checks.zero("production", stats.nonproduction)
    checks.zero("temporal", stats.invalid_time)
    checks.zero("conflicts", stats.conflicts)
    eligible = bronze.where(F.col("is_valid") & (F.col("environment") == "api") & (F.col("event_type") == kind))
    checks.zero("lineage", frame.select(*LINEAGE).join(eligible.select(*LINEAGE), list(LINEAGE), "left_anti").count())
    expected = eligible.groupBy("transaction").agg(
        F.count("*").alias("candidate_count"),
        (F.count("*") - F.countDistinct("event_hash")).alias("exact_duplicate_count"),
    )
    differences = _diff(frame, expected, ("transaction", "candidate_count", "exact_duplicate_count"))
    bad_counters = frame.where(
        reduce(lambda a, b: a | b, (F.col(field).isNull() | (F.col(field) < 0) for field in AUDIT))
        | (F.col("candidate_count") != 1 + sum(F.col(field) for field in AUDIT[1:])),
    ).count()
    expected_counts = expected.agg(
        F.count("*").alias("keys"), F.coalesce(F.sum("candidate_count"), F.lit(0)).alias("candidates"),
    ).first()
    excluded = bronze.where(F.col("event_type") == kind).count() - expected_counts.candidates
    checks.check("reconciliation", {
        "key_or_count_differences": differences, "counter_errors": bad_counters,
        "candidates": stats.candidates, "survivors": stats.rows, "excluded_bronze_of_type": excluded,
    }, {"key_or_count_differences": 0, "counter_errors": 0, "candidates": expected_counts.candidates,
        "survivors": expected_counts.keys, "excluded_bronze_of_type": excluded}, affected=differences + bad_counters)

    optional = ("app_id", "app_homologado", "plano") if name == "api_request" else ("period", "limit")
    original = eligible.join(frame.select("record_id").distinct(), "record_id", "left_semi").select(
        *LINEAGE, F.decode("raw_payload", "UTF-8").alias("_json"),
        *(F.lit(0).cast("bigint").alias(field) for field in AUDIT),
    )
    flattened = flatten_winners(original, name)
    checks.zero("nullable", _diff(frame, flattened, ("record_id", *optional)))
    if name == "api_request":
        checks.zero("anonymous", _diff(frame.where("user_id = 0"), flattened.where("user_id = 0"), ["record_id"]))
    else:
        invalid = (F.col("period").isNotNull() & ~F.col("period").isin(*RATE_LIMIT_PERIODS)) | (
            (F.col("httpStatusCode") == 429) & F.col("period").isNull()
        )
        checks.zero("rate_limit", frame.where(invalid).count())


def _audit(audit: DataFrame, requests: DataFrame, responses: DataFrame, checks: TableChecks) -> None:
    stats = audit.agg(
        F.count("*").alias("rows"), F.countDistinct("transaction").alias("keys"),
        *(F.count_if(F.col("correlation_status") == status).alias(status)
          for status in (MATCHED, REQUEST_ONLY, RESPONSE_ONLY)),
        F.count_if("crosses_midnight").alias("cross_midnight"),
        F.count_if((F.col("correlation_status") == MATCHED) & (F.col("duration_quality") != "VALID")).alias("bad_latency"),
        F.count_if((F.col("correlation_status") == MATCHED) & (F.col("status_code") == "Não mapeado")).alias("unmapped"),
        F.count_if("invalid_rate_limit_period").alias("rate_limit"),
        F.count_if(F.array_contains("common_field_mismatches", "host")).alias("hosts"),
    ).first()
    checks.zero("transaction", stats.rows - stats.keys)
    checks.check("reconciliation", {
        "requests": stats[MATCHED] + stats[REQUEST_ONLY], "responses": stats[MATCHED] + stats[RESPONSE_ONLY],
        "transactions": stats.rows, "matched": stats[MATCHED], "request_only": stats[REQUEST_ONLY],
        "response_only": stats[RESPONSE_ONLY], "cross_midnight": stats.cross_midnight,
    }, {
        "requests": requests.count(), "responses": responses.count(),
        "transactions": stats[MATCHED] + stats[REQUEST_ONLY] + stats[RESPONSE_ONLY],
        "matched": stats[MATCHED], "request_only": stats[REQUEST_ONLY],
        "response_only": stats[RESPONSE_ONLY], "cross_midnight": stats.cross_midnight,
    })
    expected = correlate_calls(requests, responses, float(os.getenv("GOLD_DURATION_TOLERANCE", "0.000001"))).persist()
    try:
        checks.zero("lineage", _diff(audit, expected, (
            "transaction", "correlation_status", "request_record_id", "response_record_id",
            *METRIC_DIMENSIONS, "httpStatusCode", "period", "limit",
            "common_field_mismatches", "invalid_rate_limit_period",
        )))
        checks.zero("temporal", _diff(audit, expected, (
            "transaction", "request_timestamp", "response_timestamp", "data", "response_date",
            "startTime", "endTime", "duration", "epoch_elapsed", "duration_quality", "crosses_midnight",
        )))
    finally:
        expected.unpersist()
    checks.zero("invalid_duration", stats.bad_latency)
    checks.zero("unmapped_status", stats.unmapped)
    checks.zero("rate_limit", stats.rate_limit)
    checks.info("hosts", {"matched": stats[MATCHED], "host_mismatches": stats.hosts})
    valid = audit.where(
        (F.col("correlation_status") == MATCHED) & (F.col("duration_quality") == "VALID")
        & (F.col("duration") >= 0) & (F.abs("duration") < float("inf")),
    )
    totals = valid.agg(
        F.count("*").alias("calls"), F.coalesce(F.sum("duration"), F.lit(0)).alias("seconds"),
        *(value for limit in (10, 30, 60) for value in (
            F.count_if(F.col("duration") > limit).alias(f"calls_{limit}"),
            F.coalesce(F.sum(F.when(F.col("duration") > limit, F.col("duration"))), F.lit(0)).alias(f"seconds_{limit}"),
        )),
    ).first()
    checks.info("long_calls", {
        "valid_calls": totals.calls, "total_seconds": totals.seconds,
        "tails": {str(limit): {"calls": totals[f"calls_{limit}"],
                               "duration_share": totals[f"seconds_{limit}"] / totals.seconds if totals.seconds else None}
                  for limit in (10, 30, 60)},
    })


def _metrics(frame: DataFrame, audit: DataFrame, checks: TableChecks) -> None:
    grouped = audit.where(F.col("correlation_status") == MATCHED).groupBy(*METRIC_DIMENSIONS).agg(
        F.count("*").alias("total_calls"), F.count_if(F.col("duration_quality") == "VALID").alias("valid_durations"),
    )
    duplicate_groups = frame.groupBy(*METRIC_DIMENSIONS).count().where("count > 1").count()
    checks.zero("grain", duplicate_groups)
    stats = frame.agg(
        F.count("*").alias("groups"), F.coalesce(F.sum("total_calls"), F.lit(0)).alias("calls"),
        F.count_if(F.col("total_calls").isNull() | (F.col("total_calls") <= 0)).alias("invalid"),
    ).first()
    checks.zero("positive_calls", stats.invalid)
    differences = _diff(frame, grouped, (*METRIC_DIMENSIONS, "total_calls"))
    checks.check("reconciliation", {"group_differences": differences, "total_calls": stats.calls},
                 {"group_differences": 0, "total_calls": audit.where(F.col("correlation_status") == MATCHED).count()},
                 affected=differences)

    actual = frame.withColumn("_grain", F.struct(*METRIC_DIMENSIONS))
    expected = grouped.select(F.struct(*METRIC_DIMENSIONS).alias("_grain"), "valid_durations")
    usable = actual.join(expected, "_grain", "left")
    invalid = F.col("valid_durations").isNull()
    for name in ("avg_duration", "p95_duration"):
        value = F.col(name)
        invalid = invalid | (
            F.when(F.col("valid_durations") == 0, value.isNotNull())
            .otherwise(value.isNull() | F.isnan(value) | (F.abs(value) == float("inf")) | (value < 0))
        )
    checks.zero("latency", usable.where(invalid).count())


def _versions(report: Report, inputs: dict[str, Snapshot], outputs: dict[str, Snapshot], receipt: str | None) -> None:
    actual = {"silver_versions": {name: source.version for name, source in inputs.items()},
              "gold_versions": {name: source.version for name, source in outputs.items()}}
    try:
        if receipt:
            expected = json.loads(receipt)
            if any(type(expected[group][name]) is not int for group, values in actual.items() for name in values):
                raise ValueError("Invalid receipt version")
            passed = actual == expected
        else:
            source_versions = [json.loads(item.metadata or "{}").get("silver_versions") for item in outputs.values()]
            passed = all(value == actual["silver_versions"] for value in source_versions)
    except (KeyError, ValueError, TypeError, AttributeError):
        passed = False
    report.add(VERSIONS, actual, "matching Silver and Gold snapshot provenance", passed=passed)


def evaluate(
    spark: SparkSession, settings: Settings, report: Report, gate: str, receipt: str | None = None,
) -> None:
    """Run the selected checks, blocking on failed or unavailable prerequisites."""
    bronze = None
    silver: dict[str, Snapshot] = {}
    if gate in ("bronze", "silver", "all"):
        checks = TableChecks(report, "bronze", "events", BRONZE)
        bronze = _read(spark, settings.bronze_table_path, checks, BRONZE_SCHEMA, ["event_date"])
        if bronze:
            try:
                _bronze(spark, settings, bronze.frame, checks)
            except Exception as error:
                checks.skip(type(error).__name__)
    if gate in ("silver", "all"):
        for name, specs in (("api_request", SILVER_REQUEST), ("api_response", SILVER_RESPONSE)):
            checks = TableChecks(report, "silver", name, specs)
            snapshot = _read(spark, settings.silver_root / name, checks, _silver_schema(spark, name), ["event_date"])
            if snapshot:
                silver[name] = snapshot
                if bronze is None:
                    checks.skip("bronze_unavailable")
                    continue
                try:
                    _silver(snapshot.frame, bronze.frame, name, checks)
                except Exception as error:
                    checks.skip(type(error).__name__)
    if gate not in ("gold", "all"):
        return
    audit_checks = TableChecks(report, "gold", "api_call_audit", GOLD_AUDIT)
    metrics_checks = TableChecks(report, "gold", "api_daily_metrics", GOLD_METRICS)
    audit = _read(spark, settings.gold_root / "api_call_audit", audit_checks, GOLD_AUDIT_SCHEMA, [])
    metrics = _read(spark, settings.gold_root / "api_daily_metrics", metrics_checks, GOLD_METRICS_SCHEMA, ["data"])
    if gate == "gold":
        try:
            silver = {name: _open(spark, settings.silver_root / name) for name in EVENT_TYPES}
            report.versions.update({f"silver.{name}": item.version for name, item in silver.items()})
        except Exception:
            silver = {}
    if audit and metrics and len(silver) == 2:
        _versions(report, silver, {"api_call_audit": audit, "api_daily_metrics": metrics}, receipt)
    else:
        report.skip_pending([VERSIONS], "publication_snapshot_unavailable")
    if audit and len(silver) == 2:
        try:
            _audit(audit.frame, silver["api_request"].frame, silver["api_response"].frame, audit_checks)
        except Exception as error:
            audit_checks.skip(type(error).__name__)
    else:
        audit_checks.skip("silver_or_audit_unavailable")
    if audit and metrics:
        try:
            _metrics(metrics.frame, audit.frame, metrics_checks)
        except Exception as error:
            metrics_checks.skip(type(error).__name__)
    else:
        metrics_checks.skip("audit_or_metrics_unavailable")
