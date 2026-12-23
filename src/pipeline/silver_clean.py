"""Silver layer CLI entrypoint and public facade.

Production design principles:
- Reads immutable all-string Bronze Parquet (`cfg.lake_uri("bronze", tbl)`) and writes
  typed, deduplicated, Keep-and-Flag Silver Parquet (`cfg.lake_uri("silver", tbl)`).
- Validates Bronze schema contracts upfront and quarantines both `_corrupt_record` rows
  and NULL primary keys (preventing silent window-partition collapse).
- Uses Spark 4 ANSI-safe `Column.try_cast(...)` and `F.try_divide(...)` everywhere so
  corrupted values in evaluation datasets (`eval_injected_v1`) become NULL + `has_cast_error`.
- Scales via Spark AQE + `maxRecordsPerFile` (no hardcoded `coalesce(1/2)`) and caches
  once per table to write + measure without re-reading from MinIO.
- Never filters rows by `as_of_date` and never joins `order_reviews` into `silver/orders`.
"""

from __future__ import annotations

import argparse

from src.common.config import get_settings
from src.common.logging_utils import configure_logging, generate_run_id
from src.pipeline.silver import (
    BRAZIL_LAT_MAX,
    BRAZIL_LAT_MIN,
    BRAZIL_LNG_MAX,
    BRAZIL_LNG_MIN,
    CATEGORY_EN_TYPO_FIXES,
    DEFAULT_MAX_RECORDS_PER_FILE,
    DEFAULT_MAX_SHIPPING_LIMIT_DAYS,
    DEFAULT_SPLIT_CART_SECONDS,
    DEFAULT_STABLE_WINDOW_END,
    DEFAULT_STABLE_WINDOW_START,
    DIACRITIC_FROM,
    DIACRITIC_TO,
    EXTRA_CATEGORY_TRANSLATIONS,
    HIDDEN_MISSING_TOKENS,
    PAYMENT_MISMATCH_TOLERANCE_BRL,
    QUARANTINE_PREFIX,
    SILVER_MANIFEST_NAME,
    SILVER_TABLES,
    TITLE_FORM_LAUNCH_DATE,
    VALID_ORDER_STATUSES,
    SilverConfig,
    SilverRunReport,
    SilverTableStats,
    build_silver_dq_checks,
    canonicalize_category_en,
    complete_silver_dq_run,
    fail_silver_dq_run,
    log_silver_dq_to_postgres,
    resolve_layer_uri,
    run_silver,
    start_silver_dq_run,
)

__all__ = [
    "BRAZIL_LAT_MAX",
    "BRAZIL_LAT_MIN",
    "BRAZIL_LNG_MAX",
    "BRAZIL_LNG_MIN",
    "CATEGORY_EN_TYPO_FIXES",
    "DEFAULT_MAX_RECORDS_PER_FILE",
    "DEFAULT_MAX_SHIPPING_LIMIT_DAYS",
    "DEFAULT_SPLIT_CART_SECONDS",
    "DEFAULT_STABLE_WINDOW_END",
    "DEFAULT_STABLE_WINDOW_START",
    "DIACRITIC_FROM",
    "DIACRITIC_TO",
    "EXTRA_CATEGORY_TRANSLATIONS",
    "HIDDEN_MISSING_TOKENS",
    "PAYMENT_MISMATCH_TOLERANCE_BRL",
    "QUARANTINE_PREFIX",
    "SILVER_MANIFEST_NAME",
    "SILVER_TABLES",
    "TITLE_FORM_LAUNCH_DATE",
    "VALID_ORDER_STATUSES",
    "SilverConfig",
    "SilverRunReport",
    "SilverTableStats",
    "build_silver_dq_checks",
    "canonicalize_category_en",
    "complete_silver_dq_run",
    "fail_silver_dq_run",
    "log_silver_dq_to_postgres",
    "main",
    "parse_args",
    "resolve_layer_uri",
    "run_silver",
    "start_silver_dq_run",
]


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected a positive integer, got {value!r}") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError(f"Expected a positive integer (>= 1), got {parsed}")
    return parsed


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    cfg = get_settings()
    parser = argparse.ArgumentParser(
        description="Transform MinIO Bronze Parquet tables into canonical Silver Parquet tables."
    )
    parser.add_argument(
        "--dataset-version",
        default=cfg.dataset_version,
        help="Dataset version prefix in MinIO (e.g., kaggle_v1, eval_injected_v1).",
    )
    parser.add_argument(
        "--bronze-base-uri",
        default=None,
        help="Optional override base URI for Bronze Parquet tables.",
    )
    parser.add_argument(
        "--silver-base-uri",
        default=None,
        help="Optional override base URI for Silver Parquet output.",
    )
    parser.add_argument(
        "--on-corrupt",
        choices=["quarantine", "fail"],
        default="quarantine",
        help="How to handle Bronze _corrupt_record and NULL-PK rows (default: quarantine).",
    )
    parser.add_argument(
        "--stable-window-start",
        default=DEFAULT_STABLE_WINDOW_START,
        help="Inclusive start timestamp for is_complete_period flag.",
    )
    parser.add_argument(
        "--stable-window-end",
        default=DEFAULT_STABLE_WINDOW_END,
        help="Exclusive end timestamp for is_complete_period flag.",
    )
    parser.add_argument(
        "--max-records-per-file",
        type=_positive_int,
        default=DEFAULT_MAX_RECORDS_PER_FILE,
        help=f"Maximum Parquet records per output file (default: {DEFAULT_MAX_RECORDS_PER_FILE}).",
    )
    parser.add_argument(
        "--skip-dq-log",
        action="store_true",
        help="Skip logging Silver DQ audit metrics to PostgreSQL dq.* tables.",
    )
    return parser.parse_args(argv)


def main() -> None:
    from src.common.spark_pg import get_spark

    configure_logging()
    args = parse_args()
    cfg = get_settings()
    run_id = generate_run_id("silver")
    spark = get_spark(app_name=f"{cfg.spark_app_name}-silver", settings=cfg)
    try:
        run_silver(
            spark,
            dataset_version=args.dataset_version,
            settings=cfg,
            bronze_base_uri=args.bronze_base_uri,
            silver_base_uri=args.silver_base_uri,
            on_corrupt=args.on_corrupt,
            stable_window_start=args.stable_window_start,
            stable_window_end=args.stable_window_end,
            max_records_per_file=args.max_records_per_file,
            log_dq=not args.skip_dq_log,
            run_id=run_id,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
