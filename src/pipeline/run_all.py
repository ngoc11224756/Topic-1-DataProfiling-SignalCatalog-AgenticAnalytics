"""Pipeline runner: yoyo migrations (Postgres Gold/DQ) + PySpark Bronze/Silver -> MinIO Parquet.

Usage:
    # Load all 9 Olist CSVs as raw strings into MinIO bronze/<dataset_version>/
    python -m src.pipeline.run_all

    # Transform Bronze Parquet into canonical Silver Parquet on MinIO
    python -m src.pipeline.run_all --stage silver --dataset-version kaggle_v1

    # Run Bronze followed by Silver end-to-end
    python -m src.pipeline.run_all --stage bronze-silver --dataset-version kaggle_v1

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
from src.common.logging_utils import (
    configure_logging,
    format_summary_table,
    generate_run_id,
    get_logger,
)
from src.common.spark_pg import get_spark
from src.pipeline.bronze_ingest import run_bronze_batch, run_bronze_stream
from src.pipeline.silver_clean import DEFAULT_MAX_RECORDS_PER_FILE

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
        description=(
            "Run the Olist PySpark Bronze/Silver -> MinIO pipeline (and Postgres yoyo migrations)."
        )
    )
    parser.add_argument(
        "--stage",
        choices=["bronze", "silver", "bronze-silver"],
        default="bronze",
        help="Pipeline stage to execute (default: bronze).",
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
        help="Fail Bronze if any CSV row is captured in _corrupt_record (default).",
    )
    corrupt_group.add_argument(
        "--allow-corrupt",
        dest="fail_on_corrupt",
        action="store_false",
        help="Allow corrupt CSV rows to be written to _corrupt_record with a WARNING instead of failing.",
    )
    parser.add_argument(
        "--on-corrupt",
        choices=["quarantine", "fail"],
        default="quarantine",
        help="How Silver handles Bronze _corrupt_record and NULL-PK rows (default: quarantine).",
    )
    parser.add_argument(
        "--max-records-per-file",
        type=_positive_int,
        default=DEFAULT_MAX_RECORDS_PER_FILE,
        help=(
            "Maximum Parquet records per Silver output file "
            f"(default: {DEFAULT_MAX_RECORDS_PER_FILE})."
        ),
    )
    parser.add_argument(
        "--skip-dq-log",
        action="store_true",
        help="Skip logging Silver DQ audit metrics to PostgreSQL dq.* tables.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    configure_logging()
    args = parse_args(argv)
    if args.mode == "stream" and args.stage != "bronze":
        raise ValueError("--mode stream is only supported with --stage bronze.")

    cfg = get_settings()
    run_prefix = "bronze_stream" if args.mode == "stream" else args.stage.replace("-", "_")
    run_id = generate_run_id(run_prefix)
    started_at = time.monotonic()

    logger.info(
        "[Pipeline] Starting run_id=%s stage=%s mode=%s dataset_version=%s",
        run_id,
        args.stage,
        args.mode,
        args.dataset_version,
    )

    needs_pg = args.stage in {"bronze", "bronze-silver"} or (
        args.stage == "silver" and not args.skip_dq_log
    )
    if needs_pg and not args.skip_migrate:
        applied = apply_migrations(settings=cfg)
        if applied:
            logger.info("[yoyo] run_id=%s applied=%s", run_id, ", ".join(applied))
        else:
            logger.info("[yoyo] run_id=%s PostgreSQL migrations already up to date.", run_id)
    else:
        logger.info("[yoyo] run_id=%s skipping PostgreSQL migrations.", run_id)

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

        if args.stage in {"bronze", "bronze-silver"}:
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
            bronze_rows = [[tbl, f"{cnt:,}"] for tbl, cnt in counts.items()]
            bronze_rows.append(["TOTAL", f"{total_rows:,}"])
            logger.info(
                "\n%s",
                format_summary_table(
                    title=(
                        f"[Bronze] Run Summary | run_id={run_id} | version={args.dataset_version} "
                        f"| uri=s3a://{cfg.minio_bucket}/bronze/{args.dataset_version}/"
                    ),
                    headers=("Table", "Rows"),
                    rows=bronze_rows,
                    right_align={1},
                ),
            )

        if args.stage in {"silver", "bronze-silver"}:
            from src.pipeline.silver_clean import run_silver

            report = run_silver(
                spark,
                dataset_version=args.dataset_version,
                settings=cfg,
                on_corrupt=args.on_corrupt,
                max_records_per_file=args.max_records_per_file,
                log_dq=not args.skip_dq_log,
                run_id=run_id,
            )
            logger.info(
                "[Pipeline] Silver transform complete run_id=%s version=%s tables=%d "
                "total_rows=%d uri=%s/",
                run_id,
                args.dataset_version,
                len(report.tables),
                sum(report.row_counts.values()),
                report.silver_base_uri,
            )

        elapsed_s = time.monotonic() - started_at
        logger.info(
            "[Pipeline] Finished run_id=%s stage=%s version=%s elapsed_s=%.2f",
            run_id,
            args.stage,
            args.dataset_version,
            elapsed_s,
        )
    except Exception:
        logger.exception(
            "[Pipeline] FAILED run_id=%s stage=%s version=%s",
            run_id,
            args.stage,
            args.dataset_version,
        )
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
