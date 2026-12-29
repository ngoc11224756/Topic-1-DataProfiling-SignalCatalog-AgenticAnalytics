"""Reusable PySpark cleaning, schema validation, quarantine, and I/O helpers."""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from typing import TYPE_CHECKING

from src.common.logging_utils import get_logger
from src.pipeline.bronze_ingest import CORRUPT_RECORD_COLUMN, EXPECTED_COLUMNS
from src.pipeline.silver.config import (
    DEFAULT_MAX_RECORDS_PER_FILE,
    DIACRITIC_FROM,
    DIACRITIC_TO,
    HIDDEN_MISSING_TOKENS,
    VALID_BRAZIL_STATES,
    SilverRunContext,
    SilverRunReport,
    SilverTableStats,
)

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

logger = get_logger(__name__)


def clean_nullable_string(col_name: str) -> Column:
    from pyspark.sql import functions as F

    trimmed = F.trim(F.regexp_replace(F.col(col_name), r"[\r\n\t]+", " "))
    return F.when(trimmed != "", trimmed)


def try_cast_columns(
    cast_specs: Sequence[tuple[str, str, str]],
) -> tuple[dict[str, Column], Column]:
    """Clean and ANSI `try_cast` string columns, returning casted cols and combined error flag."""
    from functools import reduce
    from operator import or_

    from pyspark.sql import functions as F

    casted: dict[str, Column] = {}
    error_terms: list[Column] = []
    for src_col, key, spark_type in cast_specs:
        cleaned = clean_nullable_string(src_col)
        col_cast = cleaned.try_cast(spark_type)
        casted[key] = col_cast
        error_terms.append(cleaned.isNotNull() & col_cast.isNull())
    has_cast_error = (
        F.coalesce(reduce(or_, error_terms), F.lit(False)) if error_terms else F.lit(False)
    )
    return casted, has_cast_error


def load_id_lookup(spark: SparkSession, uri: str, col_name: str, alias: str) -> DataFrame:
    """Read, deduplicate, and cache a single non-null join key lookup column."""
    from pyspark.sql import functions as F

    return (
        spark.read.parquet(uri)
        .select(F.col(col_name).alias(alias))
        .filter(F.col(alias).isNotNull())
        .distinct()
        .cache()
    )


def clean_review_text(col_name: str) -> tuple[Column, Column]:
    from pyspark.sql import functions as F

    raw_trimmed = F.trim(F.col(col_name))
    normalized = F.regexp_replace(raw_trimmed, r"^[\s\r\n\t]+|[\s\r\n\t]+$", "")
    is_hidden_missing = (
        normalized.isNull() | (normalized == "") | F.lower(normalized).isin(*HIDDEN_MISSING_TOKENS)
    )
    cleaned = F.when(~is_hidden_missing, normalized)
    had_hidden_missing = F.coalesce(F.col(col_name).isNotNull() & cleaned.isNull(), F.lit(False))
    return cleaned, had_hidden_missing


def normalize_zip(col_name: str) -> tuple[Column, Column]:
    from pyspark.sql import functions as F

    trimmed = clean_nullable_string(col_name)
    zip_clean = F.when(trimmed.rlike(r"^[0-9]{1,5}$"), F.lpad(trimmed, 5, "0")).otherwise(trimmed)
    has_invalid_zip = F.coalesce(
        zip_clean.isNull() | ~zip_clean.rlike(r"^[0-9]{5}$"),
        F.lit(True),
    )
    return zip_clean, has_invalid_zip


def normalize_city(col_name: str, strip_state_suffix: bool = True) -> tuple[Column, Column]:
    """Compute spaceless normalized city key (e.g. 'São Paulo' -> 'saopaulo') and invalid flag."""
    from pyspark.sql import functions as F

    raw_trimmed = clean_nullable_string(col_name)
    c = F.lower(raw_trimmed)
    is_contact_garbage = F.coalesce(
        c.rlike(r"@|https?://|\.com(\.|$)"),
        F.lit(False),
    )
    c = F.regexp_replace(c, "&oacute;", "o")
    c = F.regexp_replace(c, "%26apos%3b", " ")
    c = F.regexp_replace(c, "&apos;", " ")
    uf_lower = [uf.lower() for uf in VALID_BRAZIL_STATES]
    if strip_state_suffix:
        c = F.regexp_replace(c, r"\s*[/\\,].*$", "")
        uf_union = "|".join(uf_lower)
        c = F.regexp_replace(c, rf"\s*-\s*({uf_union})$", "")
    c = F.translate(c, DIACRITIC_FROM, DIACRITIC_TO)
    c = F.regexp_replace(c, r"['`´\-\.\*\(\)]", " ")
    c = F.regexp_replace(c, r"[^a-z0-9 ]", "")
    c_words = F.trim(F.regexp_replace(c, r"\s+", " "))
    valid_cond = (
        c_words.isNotNull()
        & (c_words != "")
        & ~is_contact_garbage
        & ~c_words.rlike(r"^[0-9]+$")
        & (c_words != "cidade")
        & ~c_words.isin(*HIDDEN_MISSING_TOKENS)
        & ~c_words.isin(*uf_lower)
    )
    city_norm = F.when(valid_cond, F.regexp_replace(c_words, " ", ""))
    has_invalid_city = F.coalesce(raw_trimmed.isNotNull() & city_norm.isNull(), F.lit(False))
    return city_norm, has_invalid_city


def validate_required_columns(
    df: DataFrame,
    table_name: str,
    required_columns: tuple[str, ...],
) -> None:
    """Fail fast with a clear schema contract error if Bronze is missing expected columns."""
    missing = [col for col in required_columns if col not in df.columns]
    if missing:
        raise ValueError(
            f"[Silver] Schema contract violation for Bronze table '{table_name}': "
            f"missing required column(s): {missing}. Present columns: {df.columns}"
        )


def _delete_uri_if_exists(spark: SparkSession, uri: str) -> None:
    """Remove a stale Hadoop/S3A/local directory if it exists (best-effort)."""
    try:
        jvm = spark._jvm
        jsc = spark._jsc
        path = jvm.org.apache.hadoop.fs.Path(uri)
        fs = path.getFileSystem(jsc.hadoopConfiguration())
        if fs.exists(path):
            fs.delete(path, True)
            logger.info("[Silver] Cleared stale quarantine directory: %s", uri)
    except Exception as exc:
        logger.warning(
            "[Silver] Unable to clear stale quarantine directory %s: %s",
            uri,
            exc,
        )


def quarantine_null_pk(
    df: DataFrame,
    table_name: str,
    pk_cols: list[str],
    quarantine_uri: str,
    on_corrupt: str,
) -> tuple[DataFrame, int]:
    """Isolate rows with NULL primary key columns instead of silently collapsing them in dedup."""
    from functools import reduce
    from operator import or_

    from pyspark.sql import functions as F

    null_pk_cond = reduce(or_, [F.col(col).isNull() for col in pk_cols])
    null_pk_df = df.filter(null_pk_cond)
    null_pk_count = int(null_pk_df.count())
    if null_pk_count > 0:
        if on_corrupt == "fail":
            raise ValueError(
                f"[Silver] Table '{table_name}' contains {null_pk_count} row(s) with NULL "
                f"primary key column(s) {pk_cols}."
            )
        logger.warning(
            "[Silver] table=%s quarantining %d NULL-PK row(s) -> %s",
            table_name,
            null_pk_count,
            quarantine_uri,
        )
        (null_pk_df.write.mode("overwrite").option("compression", "snappy").parquet(quarantine_uri))
        return df.filter(~null_pk_cond), null_pk_count
    spark_session = getattr(df, "sparkSession", None)
    if spark_session is not None:
        _delete_uri_if_exists(spark_session, quarantine_uri)
    return df, 0


def dedup_by_pk(
    df: DataFrame,
    pk_cols: list[str],
    order_exprs: list[Column],
) -> DataFrame:
    """Deterministically deduplicate by PK, preferring latest `_ingested_at` then tie-breakers."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    full_order: list[Column] = []
    if "_ingested_at" in df.columns:
        full_order.append(F.col("_ingested_at").desc_nulls_last())
    full_order.extend(order_exprs)

    # Append deterministic fallback tie-breakers across remaining non-PK columns.
    excluded = set(pk_cols) | {"_ingested_at", "_source_file", "_dataset_version"}
    for col_name in sorted(df.columns):
        if col_name not in excluded:
            full_order.append(F.col(col_name).asc_nulls_last())

    window = Window.partitionBy(*pk_cols).orderBy(*full_order)
    return (
        df.withColumn("_pk_rn", F.row_number().over(window))
        .filter(F.col("_pk_rn") == 1)
        .drop("_pk_rn")
    )


def add_lineage(
    df: DataFrame,
    dataset_version: str,
    run_id: str,
    processed_at_iso: str,
) -> DataFrame:
    from pyspark.sql import functions as F

    for drop_col in ("_source_file", "_ingested_at"):
        if drop_col in df.columns:
            df = df.drop(drop_col)
    return (
        df.withColumn("_dataset_version", F.lit(dataset_version))
        .withColumn("_silver_run_id", F.lit(run_id))
        .withColumn("_silver_processed_at", F.lit(processed_at_iso).cast("timestamp"))
    )


def concat_caveats(*clauses: Column) -> Column:
    from pyspark.sql import functions as F

    return F.nullif(F.concat_ws("; ", *clauses), F.lit(""))


def read_bronze_clean(
    spark: SparkSession,
    table_name: str,
    bronze_uri: str,
    quarantine_uri: str,
    on_corrupt: str,
    required_columns: tuple[str, ...] | None = None,
) -> tuple[DataFrame, int, int]:
    """Read Bronze Parquet, validate schema contract, and quarantine `_corrupt_record` rows."""
    from pyspark.sql import functions as F

    contract_cols = EXPECTED_COLUMNS[table_name] if required_columns is None else required_columns
    df = spark.read.parquet(bronze_uri)
    validate_required_columns(df, table_name, contract_cols)
    input_rows = int(df.count())
    corrupt_rows = 0

    if CORRUPT_RECORD_COLUMN in df.columns:
        corrupt_rows = int(
            df.select(CORRUPT_RECORD_COLUMN)
            .filter(F.col(CORRUPT_RECORD_COLUMN).isNotNull())
            .count()
        )
        if corrupt_rows > 0:
            if on_corrupt == "fail":
                raise ValueError(
                    f"[Silver] Table '{table_name}' contains {corrupt_rows} corrupt Bronze "
                    "record(s)."
                )
            logger.warning(
                "[Silver] table=%s quarantining %d corrupt Bronze record(s) -> %s",
                table_name,
                corrupt_rows,
                quarantine_uri,
            )
            (
                df.filter(F.col(CORRUPT_RECORD_COLUMN).isNotNull())
                .write.mode("overwrite")
                .option("compression", "snappy")
                .parquet(quarantine_uri)
            )
            df = df.filter(F.col(CORRUPT_RECORD_COLUMN).isNull())
        else:
            _delete_uri_if_exists(spark, quarantine_uri)
        df = df.drop(CORRUPT_RECORD_COLUMN)

    return df, input_rows, corrupt_rows


def write_and_measure(
    df: DataFrame,
    output_uri: str,
    max_records_per_file: int = DEFAULT_MAX_RECORDS_PER_FILE,
    cast_err_col: str = "has_cast_error",
    caveat_col: str = "data_caveat",
    orphan_cols: tuple[str, ...] = (),
) -> tuple[int, int, int, int]:
    """Cache once, write Parquet with maxRecordsPerFile, and measure metrics without re-reading."""
    from functools import reduce
    from operator import or_

    from pyspark.sql import functions as F

    cached = df.cache()
    try:
        (
            cached.write.mode("overwrite")
            .option("compression", "snappy")
            .option("maxRecordsPerFile", str(max_records_per_file))
            .parquet(output_uri)
        )
        if orphan_cols:
            any_orphan = reduce(or_, [F.col(c) for c in orphan_cols])
            orphan_expr = F.sum(F.coalesce(any_orphan, F.lit(False)).cast("int"))
        else:
            orphan_expr = F.lit(0)

        row = cached.agg(
            F.count("*").alias("output_rows"),
            F.sum(F.col(cast_err_col).cast("int")).alias("cast_error_rows"),
            orphan_expr.alias("orphan_fk_rows"),
            F.sum(F.col(caveat_col).isNotNull().cast("int")).alias("flagged_rows"),
        ).collect()[0]
        return (
            int(row["output_rows"] or 0),
            int(row["cast_error_rows"] or 0),
            int(row["orphan_fk_rows"] or 0),
            int(row["flagged_rows"] or 0),
        )
    finally:
        cached.unpersist()


def table_status_badge(stats: SilverTableStats) -> str:
    """Return [FAIL] for P0 quarantine issues, [WARN] for P1 cast/orphan issues, else [OK]."""
    if stats.corrupt_rows > 0 or stats.null_pk_quarantined > 0:
        return "FAIL"
    if stats.cast_error_rows > 0 or stats.orphan_fk_rows > 0:
        return "WARN"
    return "OK"


def log_table_stats(run_id: str, stats: SilverTableStats) -> None:
    status = table_status_badge(stats)
    issues: list[str] = []
    if stats.corrupt_rows:
        issues.append(f"corrupt={stats.corrupt_rows:,}")
    if stats.null_pk_quarantined:
        issues.append(f"null_pk={stats.null_pk_quarantined:,}")
    if stats.cast_error_rows:
        issues.append(f"cast_err={stats.cast_error_rows:,}")
    if stats.orphan_fk_rows:
        issues.append(f"orphan_fk={stats.orphan_fk_rows:,}")
    if stats.duplicate_pk_dropped:
        issues.append(f"dup_dropped={stats.duplicate_pk_dropped:,}")

    issue_summary = " ".join(issues) if issues else "clean"
    msg = "[Silver] [%s] %-16s %9s -> %-9s rows | flagged=%-6s | %5.2fs | %s (run_id=%s)"
    args = (
        status,
        stats.table,
        f"{stats.input_rows:,}",
        f"{stats.output_rows:,}",
        f"{stats.flagged_rows:,}",
        stats.elapsed_s,
        issue_summary,
        run_id,
    )
    if status == "FAIL":
        logger.error(msg, *args)
    elif status == "WARN":
        logger.warning(msg, *args)
    else:
        logger.info(msg, *args)


def finalize_silver_table(
    df: DataFrame,
    *,
    ctx: SilverRunContext,
    table: str,
    started_at: float,
    input_rows: int,
    corrupt_rows: int,
    null_pk_quarantined: int,
    orphan_cols: tuple[str, ...] = (),
    track_dup_drop: bool = True,
) -> SilverTableStats:
    """Attach lineage, write Parquet + collect metrics once, record stats, and log summary."""
    result_df = add_lineage(df, ctx.dataset_version, ctx.run_id, ctx.processed_at_iso)
    output_rows, cast_error_rows, orphan_fk_rows, flagged_rows = write_and_measure(
        result_df,
        ctx.silver_uri(table),
        max_records_per_file=ctx.silver_cfg.max_records_per_file,
        orphan_cols=orphan_cols,
    )
    duplicate_pk_dropped = (
        max(0, input_rows - corrupt_rows - null_pk_quarantined - output_rows)
        if track_dup_drop
        else 0
    )
    stats = SilverTableStats(
        table=table,
        input_rows=input_rows,
        corrupt_rows=corrupt_rows,
        null_pk_quarantined=null_pk_quarantined,
        duplicate_pk_dropped=duplicate_pk_dropped,
        output_rows=output_rows,
        cast_error_rows=cast_error_rows,
        orphan_fk_rows=orphan_fk_rows,
        flagged_rows=flagged_rows,
        elapsed_s=time.monotonic() - started_at,
    )
    log_table_stats(ctx.run_id, stats)
    return stats


def write_manifest(
    spark: SparkSession,
    report: SilverRunReport,
    manifest_uri: str,
) -> None:
    """Write the Silver run manifest JSON to MinIO/local Parquet lake."""
    row = (
        report.run_id,
        report.dataset_version,
        report.bronze_base_uri,
        report.silver_base_uri,
        round(report.total_elapsed_s, 3),
        json.dumps(
            {name: stats.to_dict() for name, stats in report.tables.items()},
            ensure_ascii=False,
        ),
    )
    manifest_df = spark.createDataFrame(
        [row],
        schema=[
            "run_id",
            "dataset_version",
            "bronze_base_uri",
            "silver_base_uri",
            "total_elapsed_s",
            "tables_json",
        ],
    )
    manifest_df.coalesce(1).write.mode("overwrite").json(manifest_uri)
    logger.info("[Silver] run_id=%s wrote manifest -> %s", report.run_id, manifest_uri)
