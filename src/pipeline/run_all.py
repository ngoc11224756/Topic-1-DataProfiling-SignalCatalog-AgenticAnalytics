"""Pipeline runner: yoyo migrations (Postgres Gold/DQ) + PySpark Bronze -> MinIO Parquet.

Usage:
    # Load all 9 Olist CSVs as raw strings into MinIO bronze/<dataset_version>/
    python -m src.pipeline.run_all

    # Quick smoke test using sample_data/
    python -m src.pipeline.run_all --sample --dataset-version sample_v1

    # Stream incoming CSV micro-batches into MinIO Bronze
    python -m src.pipeline.run_all --mode stream --stream-table orders --landing-dir data/lake/landing/orders
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

from src.common.config import get_settings
from src.common.db import apply_migrations
from src.common.logging_utils import configure_logging, generate_run_id, get_logger
from src.common.spark_pg import get_spark
from src.pipeline.bronze_ingest import run_bronze_batch, run_bronze_stream

logger = get_logger(__name__)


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
        description="Run the Olist PySpark Bronze -> MinIO pipeline (and Postgres yoyo migrations)."
    )
    parser.add_argument(
        "--dataset-version",
        default=cfg.dataset_version,
        help="Version prefix in MinIO (e.g., kaggle_v1, eval_injected_v1).",
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=None,
        help="Directory containing the 9 Olist CSVs.",
    )
    parser.add_argument(
        "--sample",
        action="store_true",
        help="Use sample_data/ instead of data/raw/.",
    )
    parser.add_argument(
        "--skip-migrate",
        action="store_true",
        help="Skip running yoyo PostgreSQL migrations.",
    )
    parser.add_argument(
        "--mode",
        choices=["batch", "stream"],
        default="batch",
        help="batch: ingest all 9 CSVs to MinIO Bronze. stream: Structured Streaming to MinIO Bronze.",
    )
    parser.add_argument(
        "--stream-table",
        default="orders",
        help="Target Bronze table when --mode stream.",
    )
    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=None,
        help="Incoming CSV directory for --mode stream.",
    )
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Keep stream running continuously (default: availableNow).",
    )
    parser.add_argument(
        "--max-workers",
        type=_positive_int,
        default=4,
        help="Maximum concurrent Bronze table loads in batch mode (>= 1).",
    )
    parser.add_argument(
        "--max-files-per-trigger",
        type=_positive_int,
        default=None,
        help="Maximum CSV files per micro-batch in stream mode (>= 1; default: unset).",
    )
    corrupt_group = parser.add_mutually_exclusive_group()
    corrupt_group.add_argument(
        "--fail-on-corrupt",
        dest="fail_on_corrupt",
        action="store_true",
        default=True,
        help="Fail the run if any CSV row is captured in _corrupt_record (default).",
    )
    corrupt_group.add_argument(
        "--allow-corrupt",
        dest="fail_on_corrupt",
        action="store_false",
        help="Allow corrupt CSV rows to be written to _corrupt_record with a WARNING instead of failing.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    configure_logging()
    args = parse_args(argv)
    cfg = get_settings()
    run_id = generate_run_id("bronze_stream" if args.mode == "stream" else "bronze")
    started_at = time.monotonic()

    logger.info(
        "[Pipeline] Starting run_id=%s mode=%s dataset_version=%s",
        run_id,
        args.mode,
        args.dataset_version,
    )

    if not args.skip_migrate:
        applied = apply_migrations(settings=cfg)
        if applied:
            logger.info("[yoyo] run_id=%s applied=%s", run_id, ", ".join(applied))
        else:
            logger.info("[yoyo] run_id=%s PostgreSQL migrations already up to date.", run_id)

    spark = get_spark(settings=cfg)
    try:
        if args.mode == "stream":
            landing = args.landing_dir or (cfg.lake_dir / "landing" / args.stream_table)
            run_bronze_stream(
                spark=spark,
                landing_dir=landing,
                table_name=args.stream_table,
                dataset_version=args.dataset_version,
                once=not args.continuous,
                settings=cfg,
                max_files_per_trigger=args.max_files_per_trigger,
                run_id=run_id,
                fail_on_corrupt=args.fail_on_corrupt,
            )
            return

        input_dir = cfg.sample_data_dir if args.sample else (args.input_dir or cfg.raw_data_dir)
        counts = run_bronze_batch(
            spark,
            input_dir=input_dir,
            dataset_version=args.dataset_version,
            settings=cfg,
            max_workers=args.max_workers,
            run_id=run_id,
            fail_on_corrupt=args.fail_on_corrupt,
        )
        total_rows = sum(counts.values())
        elapsed_s = time.monotonic() - started_at
        logger.info(
            "[Pipeline] Bronze load complete run_id=%s version=%s tables=%d "
            "total_rows=%d uri=s3a://%s/bronze/%s/ elapsed_s=%.2f",
            run_id,
            args.dataset_version,
            len(counts),
            total_rows,
            cfg.minio_bucket,
            args.dataset_version,
            elapsed_s,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
