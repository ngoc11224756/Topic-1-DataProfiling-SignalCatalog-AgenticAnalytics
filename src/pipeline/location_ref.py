"""Standalone loader building `gold.city_ref` from Silver Parquet.

`gold.state_ref` (27 states) is seeded by `migrations/003_location_ref.sql`.

Usage:
    # Load from MinIO Silver via PySpark (default dataset version from .env)
    python -m src.pipeline.location_ref --dataset-version kaggle_v1

    # Load from a local Silver Parquet directory (no Spark required)
    python -m src.pipeline.location_ref --silver-dir data/lake/silver/kaggle_v1

    # Build and print summary counts without writing to PostgreSQL
    python -m src.pipeline.location_ref --silver-dir data/lake/silver/kaggle_v1 --dry-run
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd

from src.common.config import Settings, get_settings
from src.common.db import apply_migrations, get_connection
from src.common.location import (
    CAPITAL_BY_KEY,
    VALID_BRAZIL_STATES,
    CityRef,
    format_display_city,
)
from src.common.logging_utils import configure_logging, get_logger
from src.pipeline.silver.config import resolve_layer_uri

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

logger = get_logger(__name__)

_VALID_STATES_SET = frozenset(VALID_BRAZIL_STATES)
_CUSTOMER_REQUIRED_COLS = (
    "customer_unique_id",
    "customer_city",
    "customer_city_norm",
    "customer_state",
)
_SELLER_REQUIRED_COLS = (
    "seller_id",
    "seller_city",
    "seller_city_norm",
    "seller_state",
)


def _validate_columns(columns: Sequence[str], table_name: str, required: tuple[str, ...]) -> None:
    missing = [col for col in required if col not in columns]
    if missing:
        raise ValueError(
            f"[LocationRef] Missing required column(s) in '{table_name}': {missing}. "
            f"Present columns: {list(columns)}"
        )


def _clean_text_series(series: pd.Series) -> pd.Series:
    cleaned = series.astype("string").str.replace(r"[\r\n\t]+", " ", regex=True).str.strip()
    return cleaned.where(cleaned != "", pd.NA)


def _prepare_party_frame(
    df: pd.DataFrame,
    *,
    table_name: str,
    entity_col: str,
    city_col: str,
    city_norm_col: str,
    state_col: str,
) -> pd.DataFrame:
    _validate_columns(df.columns, table_name, (entity_col, city_col, city_norm_col, state_col))
    if df.empty:
        return pd.DataFrame(columns=["entity_id", "raw_city", "city_norm", "state_code"])

    mask = pd.Series(True, index=df.index)
    if "has_invalid_city" in df.columns:
        invalid_city = df["has_invalid_city"].astype("boolean").fillna(False).astype(bool)
        mask = ~invalid_city

    work = pd.DataFrame(
        {
            "entity_id": _clean_text_series(df[entity_col]),
            "raw_city": _clean_text_series(df[city_col]),
            "city_norm": _clean_text_series(df[city_norm_col]).str.lower(),
            "state_code": _clean_text_series(df[state_col]).str.upper(),
        },
        index=df.index,
    )
    work = work.loc[mask & work["entity_id"].notna() & work["city_norm"].notna()].copy()

    invalid_state_mask = work["state_code"].isna() | ~work["state_code"].isin(_VALID_STATES_SET)
    invalid_state_count = int(invalid_state_mask.sum())
    if invalid_state_count > 0:
        logger.warning(
            "[LocationRef] table=%s skipped %d row(s) with invalid/missing state code.",
            table_name,
            invalid_state_count,
        )
        work = work.loc[~invalid_state_mask].copy()
    return work


def _sort_city_refs(cities: Sequence[CityRef]) -> list[CityRef]:
    return sorted(
        cities,
        key=lambda c: (-c.customer_count, -c.seller_count, c.state_code, c.city_norm),
    )


def _build_city_refs_from_summary(merged: pd.DataFrame) -> list[CityRef]:
    if merged.empty:
        return []
    cities: list[CityRef] = []
    for row in merged.itertuples(index=False):
        city_norm = str(row.city_norm)
        state_code = str(row.state_code)
        raw_city = city_norm if pd.isna(row.raw_city) else str(row.raw_city)
        cities.append(
            CityRef(
                city_norm=city_norm,
                state_code=state_code,
                display_city=format_display_city(raw_city, city_norm, state_code),
                customer_count=int(row.customer_count),
                seller_count=int(row.seller_count),
                is_capital=(city_norm, state_code) in CAPITAL_BY_KEY,
            )
        )
    return _sort_city_refs(cities)


def build_city_ref_from_dataframes(
    customers_df: pd.DataFrame,
    sellers_df: pd.DataFrame,
) -> list[CityRef]:
    """Aggregate Silver `customers` and `sellers` DataFrames into sorted `CityRef` entries.

    Customer counts use distinct `customer_unique_id` (real customer grain), never `customer_id`.
    Mode `display_city` votes are deduplicated per entity so repeat buyers do not skew spelling.
    """
    cust = _prepare_party_frame(
        customers_df,
        table_name="customers",
        entity_col="customer_unique_id",
        city_col="customer_city",
        city_norm_col="customer_city_norm",
        state_col="customer_state",
    )
    sell = _prepare_party_frame(
        sellers_df,
        table_name="sellers",
        entity_col="seller_id",
        city_col="seller_city",
        city_norm_col="seller_city_norm",
        state_col="seller_state",
    )

    cust_counts = (
        cust.groupby(["city_norm", "state_code"], as_index=False)["entity_id"]
        .nunique()
        .rename(columns={"entity_id": "customer_count"})
    )
    sell_counts = (
        sell.groupby(["city_norm", "state_code"], as_index=False)["entity_id"]
        .nunique()
        .rename(columns={"entity_id": "seller_count"})
    )
    if cust_counts.empty and sell_counts.empty:
        return []

    counts = cust_counts.merge(sell_counts, on=["city_norm", "state_code"], how="outer")
    counts["customer_count"] = counts["customer_count"].fillna(0).astype(int)
    counts["seller_count"] = counts["seller_count"].fillna(0).astype(int)

    vote_frames = [
        frame.loc[frame["raw_city"].notna(), ["entity_id", "city_norm", "state_code", "raw_city"]]
        .drop_duplicates()
        .groupby(["city_norm", "state_code", "raw_city"], as_index=False)
        .size()
        .rename(columns={"size": "vote_cnt"})
        for frame in (cust, sell)
        if not frame.empty
    ]
    if vote_frames:
        all_votes = (
            pd.concat(vote_frames, ignore_index=True)
            .groupby(["city_norm", "state_code", "raw_city"], as_index=False)["vote_cnt"]
            .sum()
            .sort_values(
                ["city_norm", "state_code", "vote_cnt", "raw_city"],
                ascending=[True, True, False, True],
            )
            .drop_duplicates(subset=["city_norm", "state_code"], keep="first")
            .loc[:, ["city_norm", "state_code", "raw_city"]]
        )
        merged = counts.merge(all_votes, on=["city_norm", "state_code"], how="left")
    else:
        merged = counts.assign(raw_city=pd.NA)

    return _build_city_refs_from_summary(merged)


def build_city_ref_from_local_parquet(silver_dir: Path) -> list[CityRef]:
    """Read local Silver `customers/` and `sellers/` Parquet directories without starting Spark."""
    customers_df = pd.read_parquet(silver_dir / "customers")
    sellers_df = pd.read_parquet(silver_dir / "sellers")
    return build_city_ref_from_dataframes(customers_df, sellers_df)


def _clean_text_col(col_name: str) -> Column:
    from pyspark.sql import functions as F

    cleaned = F.trim(F.regexp_replace(F.col(col_name).cast("string"), r"[\r\n\t]+", " "))
    return F.when(cleaned != "", cleaned)


def _prepare_party_spark(
    spark: SparkSession,
    uri: str,
    *,
    table_name: str,
    required: tuple[str, ...],
    entity_col: str,
    city_col: str,
    city_norm_col: str,
    state_col: str,
    run_id: str | None = None,
) -> DataFrame:
    from pyspark.sql import functions as F

    df = spark.read.parquet(uri)
    _validate_columns(df.columns, table_name, required)

    if "has_invalid_city" in df.columns:
        df = df.filter(~F.coalesce(F.col("has_invalid_city").cast("boolean"), F.lit(False)))

    prepared = df.select(
        _clean_text_col(entity_col).alias("entity_id"),
        _clean_text_col(city_col).alias("raw_city"),
        F.lower(_clean_text_col(city_norm_col)).alias("city_norm"),
        F.upper(_clean_text_col(state_col)).alias("state_code"),
    ).filter(F.col("entity_id").isNotNull() & F.col("city_norm").isNotNull())

    valid_states = sorted(_VALID_STATES_SET)
    invalid_state_cond = F.col("state_code").isNull() | ~F.col("state_code").isin(valid_states)
    invalid_state_count = int(prepared.filter(invalid_state_cond).count())
    if invalid_state_count > 0:
        if run_id:
            logger.warning(
                "[LocationRef] run_id=%s table=%s skipped %d row(s) with invalid/missing state code.",
                run_id,
                table_name,
                invalid_state_count,
            )
        else:
            logger.warning(
                "[LocationRef] table=%s skipped %d row(s) with invalid/missing state code.",
                table_name,
                invalid_state_count,
            )

    return prepared.filter(~invalid_state_cond)


def build_city_ref_from_spark(
    spark: SparkSession,
    customers_uri: str,
    sellers_uri: str,
    *,
    run_id: str | None = None,
) -> list[CityRef]:
    """Read and aggregate Silver `customers` and `sellers` Parquet in Spark before collecting."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    cust: DataFrame | None = None
    sell: DataFrame | None = None
    try:
        cust = _prepare_party_spark(
            spark,
            customers_uri,
            table_name="customers",
            required=_CUSTOMER_REQUIRED_COLS,
            entity_col="customer_unique_id",
            city_col="customer_city",
            city_norm_col="customer_city_norm",
            state_col="customer_state",
            run_id=run_id,
        ).cache()
        sell = _prepare_party_spark(
            spark,
            sellers_uri,
            table_name="sellers",
            required=_SELLER_REQUIRED_COLS,
            entity_col="seller_id",
            city_col="seller_city",
            city_norm_col="seller_city_norm",
            state_col="seller_state",
            run_id=run_id,
        ).cache()
        cust_counts = cust.groupBy("city_norm", "state_code").agg(
            F.countDistinct("entity_id").alias("customer_count")
        )
        sell_counts = sell.groupBy("city_norm", "state_code").agg(
            F.countDistinct("entity_id").alias("seller_count")
        )
        counts = cust_counts.join(
            sell_counts, on=["city_norm", "state_code"], how="full_outer"
        ).select(
            "city_norm",
            "state_code",
            F.coalesce(F.col("customer_count"), F.lit(0)).alias("customer_count"),
            F.coalesce(F.col("seller_count"), F.lit(0)).alias("seller_count"),
        )

        cust_votes = (
            cust.filter(F.col("raw_city").isNotNull())
            .select("entity_id", "city_norm", "state_code", "raw_city")
            .dropDuplicates(["entity_id", "city_norm", "state_code", "raw_city"])
            .groupBy("city_norm", "state_code", "raw_city")
            .agg(F.count("*").alias("vote_cnt"))
        )
        sell_votes = (
            sell.filter(F.col("raw_city").isNotNull())
            .select("entity_id", "city_norm", "state_code", "raw_city")
            .dropDuplicates(["entity_id", "city_norm", "state_code", "raw_city"])
            .groupBy("city_norm", "state_code", "raw_city")
            .agg(F.count("*").alias("vote_cnt"))
        )
        vote_window = Window.partitionBy("city_norm", "state_code").orderBy(
            F.col("vote_cnt").desc(),
            F.col("raw_city").asc(),
        )
        winning_votes = (
            cust_votes.unionByName(sell_votes)
            .groupBy("city_norm", "state_code", "raw_city")
            .agg(F.sum("vote_cnt").alias("vote_cnt"))
            .withColumn("_rn", F.row_number().over(vote_window))
            .filter(F.col("_rn") == 1)
            .select("city_norm", "state_code", "raw_city")
        )

        merged = counts.join(winning_votes, on=["city_norm", "state_code"], how="left").toPandas()
    finally:
        if cust is not None:
            cust.unpersist()
        if sell is not None:
            sell.unpersist()

    return _build_city_refs_from_summary(merged)


_INSERT_CITY_SQL = """
    INSERT INTO gold.city_ref (
        city_norm,
        state_code,
        display_city,
        customer_count,
        seller_count,
        is_capital,
        dataset_version,
        updated_at
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
"""


def sync_location_ref_to_postgres(
    cities: Sequence[CityRef],
    dataset_version: str,
    settings: Settings | None = None,
    *,
    run_id: str | None = None,
) -> dict[str, int]:
    """Atomically replace `gold.city_ref` in one transaction (states are seeded by migration)."""
    cfg = settings or get_settings()
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    city_rows = [
        (
            c.city_norm,
            c.state_code,
            c.display_city,
            c.customer_count,
            c.seller_count,
            c.is_capital,
            dataset_version,
            now_utc,
        )
        for c in cities
    ]

    with get_connection(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM gold.city_ref;")
            if city_rows:
                cur.executemany(_INSERT_CITY_SQL, city_rows)
        conn.commit()

    if run_id:
        logger.info(
            "[LocationRef] run_id=%s loaded %d city row(s) into gold.city_ref (version=%s).",
            run_id,
            len(city_rows),
            dataset_version,
        )
    return {"cities_loaded": len(city_rows)}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    cfg = get_settings()
    parser = argparse.ArgumentParser(
        description="Build and load gold.city_ref from Silver Parquet."
    )
    parser.add_argument(
        "--dataset-version",
        default=cfg.dataset_version,
        help="Silver dataset version prefix in MinIO (default: DATASET_VERSION).",
    )
    parser.add_argument(
        "--silver-dir",
        type=Path,
        default=None,
        help="Local Silver Parquet directory (reads via pandas/pyarrow without Spark).",
    )
    parser.add_argument(
        "--silver-base-uri",
        default=None,
        help="Optional Spark base URI override for Silver tables.",
    )
    parser.add_argument(
        "--skip-migrate",
        action="store_true",
        help="Skip running yoyo PostgreSQL migrations.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build location reference entries and log counts without writing to PostgreSQL.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    configure_logging()
    args = parse_args(argv)
    cfg = get_settings()

    if not args.dry_run and not args.skip_migrate:
        applied = apply_migrations(settings=cfg)
        if applied:
            logger.info("[yoyo] Applied migrations: %s", ", ".join(applied))
        else:
            logger.info("[yoyo] PostgreSQL migrations already up to date.")

    if args.silver_dir is not None:
        logger.info("[LocationRef] Reading local Silver Parquet from %s", args.silver_dir)
        cities = build_city_ref_from_local_parquet(args.silver_dir)
    else:
        from src.common.spark_pg import get_spark

        spark = get_spark(settings=cfg)
        try:
            customers_uri = resolve_layer_uri(
                "silver",
                "customers",
                args.dataset_version,
                cfg,
                base_uri=args.silver_base_uri,
            )
            sellers_uri = resolve_layer_uri(
                "silver",
                "sellers",
                args.dataset_version,
                cfg,
                base_uri=args.silver_base_uri,
            )
            logger.info(
                "[LocationRef] Reading Silver Parquet via Spark: %s, %s",
                customers_uri,
                sellers_uri,
            )
            cities = build_city_ref_from_spark(spark, customers_uri, sellers_uri)
        finally:
            spark.stop()

    capitals = sum(1 for c in cities if c.is_capital)
    customers_total = sum(c.customer_count for c in cities)
    sellers_total = sum(c.seller_count for c in cities)
    logger.info(
        "[LocationRef] Built %d city entries (%d capitals) | "
        "customer_city_pairs=%d seller_city_pairs=%d",
        len(cities),
        capitals,
        customers_total,
        sellers_total,
    )
    if args.dry_run:
        logger.info("[LocationRef] Dry run enabled; skipping PostgreSQL write.")
        return

    counts = sync_location_ref_to_postgres(
        cities,
        dataset_version=args.dataset_version,
        settings=cfg,
    )
    logger.info(
        "[LocationRef] Loaded PostgreSQL: cities_loaded=%d version=%s",
        counts["cities_loaded"],
        args.dataset_version,
    )


if __name__ == "__main__":
    main()
