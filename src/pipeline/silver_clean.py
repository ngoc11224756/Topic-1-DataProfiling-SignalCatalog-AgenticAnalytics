"""Minimal CLI shim for running the modular Silver layer directly.

Prefer `python -m src.pipeline.run_all --stage silver` for unified orchestration.
"""

from __future__ import annotations

import argparse

from src.common.config import get_settings, positive_int
from src.common.logging_utils import configure_logging, generate_run_id
from src.pipeline.silver import (
    DEFAULT_MAX_RECORDS_PER_FILE,
    DEFAULT_STABLE_WINDOW_END,
    DEFAULT_STABLE_WINDOW_START,
    run_silver,
)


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
        type=positive_int,
        default=DEFAULT_MAX_RECORDS_PER_FILE,
        help=f"Maximum Parquet records per output file (default: {DEFAULT_MAX_RECORDS_PER_FILE}).",
    )
    parser.add_argument(
        "--skip-dq-log",
        action="store_true",
        help="Skip logging Silver DQ audit metrics to PostgreSQL dq.* tables.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    from src.common.spark_pg import get_spark

    configure_logging()
    args = parse_args(argv)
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
