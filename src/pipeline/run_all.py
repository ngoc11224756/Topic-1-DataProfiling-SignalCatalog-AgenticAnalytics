"""Pipeline runner: yoyo migrations (Postgres Gold/DQ) + PySpark Bronze/Silver/Gold -> MinIO/Postgres.

Usage:
    # Load all 9 Olist CSVs as raw strings into MinIO bronze/<dataset_version>/
    python -m src.pipeline.run_all

    # Transform Bronze Parquet into canonical Silver Parquet on MinIO
    python -m src.pipeline.run_all --stage silver --dataset-version kaggle_v1

    # Compute Gold signals from Silver -> MinIO Parquet + PostgreSQL gold.*
    python -m src.pipeline.run_all --stage gold --dataset-version kaggle_v1 --as-of-date 2018-08-31

    # Run Bronze followed by Silver (or full end-to-end)
    python -m src.pipeline.run_all --stage bronze-silver --dataset-version kaggle_v1
    python -m src.pipeline.run_all --stage all --dataset-version kaggle_v1

    # Quick smoke test using sample_data/
    python -m src.pipeline.run_all --sample --dataset-version sample_v1

    # Stream incoming CSV micro-batches into MinIO Bronze
    python -m src.pipeline.run_all --mode stream --stream-table orders --landing-dir data/lake/landing/orders
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable
from pathlib import Path

from src.common.config import (
    SERVING_DATASET_VERSION,
    ensure_serving_version,
    get_settings,
    positive_int,
)
from src.common.db import (
    apply_migrations,
    finalize_dq_run,
    mark_stale_runs_failed,
    record_dq_failure,
    start_pipeline_run,
)
from src.common.logging_utils import (
    bind_log_context,
    configure_logging,
    format_summary_table,
    generate_run_id,
    get_logger,
    install_sigterm_handler,
)
from src.common.spark_pg import get_spark
from src.common.step_trace import StepTracer
from src.pipeline.bronze_ingest import (
    build_bronze_dq_checks,
    build_raw_row_checks,
    run_bronze_batch,
    run_bronze_stream,
)
from src.pipeline.silver import DEFAULT_MAX_RECORDS_PER_FILE

logger = get_logger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    cfg = get_settings()
    parser = argparse.ArgumentParser(
        description=(
            "Run the Olist PySpark Bronze/Silver/Gold -> MinIO/Postgres pipeline "
            "(and Postgres yoyo migrations)."
        )
    )
    parser.add_argument(
        "--stage",
        choices=["bronze", "silver", "bronze-silver", "gold", "silver-gold", "all"],
        default="bronze",
        help="Pipeline stage to execute (default: bronze).",
    )
    parser.add_argument(
        "--dataset-version",
        default=None,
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
        type=positive_int,
        default=4,
        help="Maximum concurrent Bronze table loads in batch mode (>= 1).",
    )
    parser.add_argument(
        "--max-files-per-trigger",
        type=positive_int,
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
        type=positive_int,
        default=DEFAULT_MAX_RECORDS_PER_FILE,
        help=(
            "Maximum Parquet records per Silver output file "
            f"(default: {DEFAULT_MAX_RECORDS_PER_FILE})."
        ),
    )
    parser.add_argument(
        "--skip-dq-log",
        action="store_true",
        help="Skip logging Bronze/Silver/Gold DQ audit metrics to PostgreSQL dq.* tables.",
    )
    parser.add_argument(
        "--as-of-date",
        default=None,
        help="As-of date cutoff for Gold signals (default: AS_OF_DATE).",
    )
    parser.add_argument(
        "--skip-pg-load",
        action="store_true",
        help="Skip loading Gold signal tables into PostgreSQL (Parquet to MinIO only).",
    )
    parser.add_argument(
        "--skip-location-ref",
        action="store_true",
        default=False,
        help="Skip refreshing gold.city_ref after Gold PostgreSQL load.",
    )
    parser.add_argument(
        "--reap-stale-minutes",
        type=int,
        default=180,
        help=(
            "Mark RUNNING dq.pipeline_runs rows older than this many minutes as FAILED "
            "before starting (0 disables reaping; default: 180)."
        ),
    )
    args = parser.parse_args(argv)
    if args.reap_stale_minutes < 0:
        parser.error(
            f"--reap-stale-minutes must be >= 0 (0 disables), got {args.reap_stale_minutes}"
        )
    if args.dataset_version is None:
        args.dataset_version = "sample_v1" if args.sample else cfg.dataset_version
    elif args.sample and args.dataset_version == SERVING_DATASET_VERSION:
        raise ValueError(
            f"--sample cannot be combined with serving dataset_version="
            f"{SERVING_DATASET_VERSION!r}. Use --dataset-version sample_v1 (or omit it)."
        )
    return args


def main(argv: list[str] | None = None) -> None:
    configure_logging()
    install_sigterm_handler("Pipeline")
    args = parse_args(argv)
    if args.mode == "stream" and args.stage != "bronze":
        raise ValueError("--mode stream is only supported with --stage bronze.")
    if args.stage in {"gold", "silver-gold", "all"} and not args.skip_pg_load:
        # Kiểm tra trước khi chạy Bronze/Silver để không mất công rồi mới báo lỗi.
        ensure_serving_version(args.dataset_version)

    cfg = get_settings()
    run_prefix = "bronze_stream" if args.mode == "stream" else args.stage.replace("-", "_")
    run_id = generate_run_id(run_prefix)
    started_at = time.monotonic()

    with bind_log_context(
        run_id=run_id,
        stage=args.stage,
        dataset_version=args.dataset_version,
    ):
        logger.info(
            "[Pipeline] Starting run_id=%s stage=%s mode=%s dataset_version=%s",
            run_id,
            args.stage,
            args.mode,
            args.dataset_version,
        )

        runs_bronze = args.stage in {"bronze", "bronze-silver", "all"}
        runs_silver = args.stage in {"silver", "bronze-silver", "silver-gold", "all"}
        runs_gold = args.stage in {"gold", "silver-gold", "all"}
        multi_stage = sum((runs_bronze, runs_silver, runs_gold)) > 1
        bronze_run_id = f"{run_id}_bronze" if multi_stage else run_id
        silver_run_id = f"{run_id}_silver" if multi_stage else run_id
        gold_run_id = f"{run_id}_gold" if multi_stage else run_id

        needs_pg = (
            (runs_bronze and not args.skip_dq_log)
            or (runs_silver and not args.skip_dq_log)
            or (runs_gold and (not args.skip_pg_load or not args.skip_dq_log))
        )
        if needs_pg and not args.skip_migrate:
            apply_migrations(settings=cfg)
        else:
            logger.info("[yoyo] run_id=%s skipping PostgreSQL migrations.", run_id)

        if needs_pg and args.reap_stale_minutes > 0:
            reaped = mark_stale_runs_failed(
                stale_minutes=args.reap_stale_minutes,
                settings=cfg,
            )
            if reaped > 0:
                logger.warning(
                    "[Pipeline] run_id=%s reaped %d stale RUNNING pipeline run(s) (> %d min).",
                    run_id,
                    reaped,
                    args.reap_stale_minutes,
                )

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

            if runs_bronze:
                input_dir = (
                    cfg.sample_data_dir if args.sample else (args.input_dir or cfg.raw_data_dir)
                )
                bronze_started_at = time.monotonic()
                bronze_dq_started = False
                if not args.skip_dq_log:
                    start_pipeline_run(
                        run_id=bronze_run_id,
                        dataset_version=args.dataset_version,
                        ingest_mode="bronze_batch",
                        as_of_date=args.as_of_date or cfg.as_of_date,
                        settings=cfg,
                    )
                    bronze_dq_started = True
                partial_counts: dict[str, int] = {}
                corrupt_counts: dict[str, int] = {}
                bronze_tracer = StepTracer(bronze_run_id, cfg, to_database=not args.skip_dq_log)
                try:
                    with bronze_tracer.step("ingest", "bronze_tables") as step:
                        counts = run_bronze_batch(
                            spark,
                            input_dir=input_dir,
                            dataset_version=args.dataset_version,
                            settings=cfg,
                            max_workers=args.max_workers,
                            run_id=bronze_run_id,
                            fail_on_corrupt=args.fail_on_corrupt,
                            counts_out=partial_counts,
                            corrupt_counts_out=corrupt_counts,
                        )
                        step.rows_out = sum(counts.values())
                    bronze_checks = bronze_tracer.record_checks(
                        [
                            *build_bronze_dq_checks(counts, corrupt_counts),
                            *build_raw_row_checks(counts, args.dataset_version),
                        ],
                        "ingest",
                    )
                    for chk in bronze_checks:
                        if not chk["passed"]:
                            logger.warning(
                                "[Bronze] %s %s: %s",
                                chk["target_table"],
                                chk["rule_name"],
                                chk["details"],
                            )
                    bronze_elapsed_s = time.monotonic() - bronze_started_at
                    if bronze_dq_started:
                        finalize_dq_run(
                            stage="Bronze",
                            run_id=bronze_run_id,
                            checks=bronze_checks,
                            elapsed_s=bronze_elapsed_s,
                            settings=cfg,
                            orders_count=counts.get("orders"),
                            customers_count=counts.get("customers"),
                            warn_on_p0_fail=True,
                        )
                        bronze_dq_started = False
                except BaseException as exc:
                    partial_checks = bronze_tracer.record_checks(
                        build_bronze_dq_checks(partial_counts, corrupt_counts),
                        "ingest",
                    )
                    if bronze_dq_started:
                        record_dq_failure(
                            stage="Bronze",
                            run_id=bronze_run_id,
                            error=exc,
                            elapsed_s=time.monotonic() - bronze_started_at,
                            settings=cfg,
                            checks=partial_checks,
                            orders_count=partial_counts.get("orders"),
                            customers_count=partial_counts.get("customers"),
                        )
                    raise
                finally:
                    bronze_tracer.close()

                total_rows = sum(counts.values())
                bronze_rows = [[tbl, f"{cnt:,}"] for tbl, cnt in counts.items()]
                bronze_rows.append(["TOTAL", f"{total_rows:,}"])
                logger.info(
                    "\n%s",
                    format_summary_table(
                        title=(
                            f"[Bronze] Run Summary | run_id={bronze_run_id} "
                            f"| version={args.dataset_version} "
                            f"| uri={cfg.layer_root('bronze', args.dataset_version)}/"
                        ),
                        headers=("Table", "Rows"),
                        rows=bronze_rows,
                        right_align={1},
                    ),
                )

            if runs_silver:
                from src.pipeline.silver import run_silver

                report = run_silver(
                    spark,
                    dataset_version=args.dataset_version,
                    settings=cfg,
                    on_corrupt=args.on_corrupt,
                    max_records_per_file=args.max_records_per_file,
                    log_dq=not args.skip_dq_log,
                    run_id=silver_run_id,
                    as_of_date=args.as_of_date,
                )
                logger.info(
                    "[Pipeline] Silver transform complete run_id=%s version=%s tables=%d "
                    "total_rows=%d uri=%s/",
                    silver_run_id,
                    args.dataset_version,
                    len(report.tables),
                    sum(report.row_counts.values()),
                    report.silver_base_uri,
                )

            if runs_gold:
                from src.pipeline.gold_signals import run_gold_signals

                post_pg_load: Callable[[], None] | None = None
                if not args.skip_pg_load and not args.skip_location_ref:

                    def _refresh_location_ref() -> None:
                        from src.pipeline.location_ref import (
                            build_city_ref_from_spark,
                            sync_location_ref_to_postgres,
                        )

                        cities = build_city_ref_from_spark(
                            spark,
                            cfg.lake_uri("silver", "customers", args.dataset_version),
                            cfg.lake_uri("silver", "sellers", args.dataset_version),
                            run_id=gold_run_id,
                        )
                        loc_result = sync_location_ref_to_postgres(
                            cities,
                            args.dataset_version,
                            settings=cfg,
                            run_id=gold_run_id,
                        )
                        logger.info(
                            "[Pipeline] Location ref refreshed run_id=%s version=%s cities=%d",
                            gold_run_id,
                            args.dataset_version,
                            loc_result["cities_loaded"],
                        )

                    post_pg_load = _refresh_location_ref

                gold_counts = run_gold_signals(
                    spark,
                    dataset_version=args.dataset_version,
                    as_of_date=args.as_of_date,
                    settings=cfg,
                    load_pg=not args.skip_pg_load,
                    log_dq=not args.skip_dq_log,
                    run_id=gold_run_id,
                    post_pg_load=post_pg_load,
                )
                logger.info(
                    "[Pipeline] Gold signals complete run_id=%s version=%s as_of=%s "
                    "tables=%d total_rows=%d load_pg=%s",
                    gold_run_id,
                    args.dataset_version,
                    args.as_of_date or cfg.as_of_date,
                    len(gold_counts),
                    sum(gold_counts.values()),
                    not args.skip_pg_load,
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
