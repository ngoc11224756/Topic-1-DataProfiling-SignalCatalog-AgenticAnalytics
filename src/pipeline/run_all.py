"""Pipeline runner: yoyo migrations -> PySpark Bronze ingestion into PostgreSQL `raw.*`.

Usage:
    # Load all 9 Olist CSVs into Postgres `raw.*` (batch)
    python -m src.pipeline.run_all

    # Load from sample_data/ for a quick smoke test
    python -m src.pipeline.run_all --sample

    # Stream incoming CSVs into Postgres `raw.orders` (PySpark Structured Streaming)
    python -m src.pipeline.run_all --mode stream --stream-table orders --landing-dir data/lake/landing/orders
"""

from __future__ import annotations

import argparse
from pathlib import Path

from src.common.config import get_settings
from src.common.db import apply_migrations
from src.common.spark_pg import get_spark
from src.pipeline.bronze_ingest import run_bronze_batch, run_bronze_stream


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the Olist PySpark -> PostgreSQL Bronze pipeline."
    )
    parser.add_argument(
        "--input-dir", type=Path, default=None, help="Directory containing the 9 Olist CSVs."
    )
    parser.add_argument(
        "--sample", action="store_true", help="Use sample_data/ instead of data/raw/."
    )
    parser.add_argument(
        "--mode",
        choices=["batch", "stream"],
        default="batch",
        help="batch: load all 9 CSVs into raw.*. stream: PySpark Structured Streaming into raw.<table>.",
    )
    parser.add_argument(
        "--stream-table", default="orders", help="Target raw table when --mode stream."
    )
    parser.add_argument(
        "--landing-dir", type=Path, default=None, help="Incoming CSV directory for --mode stream."
    )
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Keep stream running continuously (default: availableNow).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    cfg = get_settings()

    applied = apply_migrations(settings=cfg)
    if applied:
        print(f"[yoyo] Applied migrations: {', '.join(applied)}")
    else:
        print("[yoyo] Migrations already up to date.")

    spark = get_spark(settings=cfg)
    try:
        if args.mode == "stream":
            landing = args.landing_dir or (cfg.lake_dir / "landing" / args.stream_table)
            ckpt = cfg.lake_dir / "checkpoints" / args.stream_table
            run_bronze_stream(
                spark=spark,
                landing_dir=landing,
                table_name=args.stream_table,
                checkpoint_dir=ckpt,
                once=not args.continuous,
                settings=cfg,
            )
            return

        input_dir = cfg.sample_data_dir if args.sample else (args.input_dir or cfg.raw_data_dir)
        counts = run_bronze_batch(spark, input_dir=input_dir, settings=cfg)
        total_rows = sum(counts.values())
        print(f"[Pipeline] Bronze load complete: {len(counts)} tables, {total_rows:,} total rows.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
