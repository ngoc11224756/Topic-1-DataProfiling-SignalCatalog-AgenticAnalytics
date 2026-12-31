"""Bộ kiểm tra chất lượng cho 15 signal và lỗi nặng ở Silver.

Chạy: `python -m src.dq.suite --dataset-version kaggle_v1 --as-of-date 2018-08-31`
Mỗi signal có 3 kiểm tra: thiếu dữ liệu, ngoài khoảng, phân bố lạ. Kết quả dùng đúng định dạng
của `dq.dq_check_results` để nạp PostgreSQL.
"""

from __future__ import annotations

import argparse
import csv
import math
import sys
from collections.abc import Mapping
from datetime import date, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from src.common.config import get_settings
from src.common.logging_utils import configure_logging, get_logger
from src.dq.rules import (
    MINOR_SHARE,
    SEASON_WINDOW_DAYS,
    SIGNAL_RULES,
    SILVER_KEY_ISSUES,
    SILVER_KEYS,
    SILVER_RULES,
    SignalRule,
)
from src.pipeline.gold_signals import (
    SEASON_EVENTS,
    SERVING_DATASET_VERSION,
    SILVER_INPUTS,
    build_gold_signals,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = get_logger(__name__)
FIELDS = ("rule_name", "target_table", "severity", "passed", "failed_row_count", "details")


def _record(
    rule: str, table: str, severity: str, passed: bool, failed: int, details: str
) -> dict[str, object]:
    return dict(zip(FIELDS, (rule, table, severity, passed, failed, details), strict=True))


def previous_month_end(as_of_date: str) -> str:
    """Ngày cuối của tháng trước `as_of_date`."""
    return (date.fromisoformat(as_of_date).replace(day=1) - timedelta(days=1)).isoformat()


def psi(current: Mapping[Any, int], reference: Mapping[Any, int]) -> tuple[float, float, int]:
    """Trả về (PSI, phần dao động do mẫu nhỏ, số dòng tăng thêm so với tỷ lệ tham chiếu)."""
    n, m = sum(current.values()), sum(reference.values())
    if not n or not m:
        return (0.0, 0.0, 0) if n == m else (math.inf, 0.0, n)
    total, moved = 0.0, 0.0
    bins = set(current) | set(reference)
    for key in bins:
        p, q = current.get(key, 0) / n, reference.get(key, 0) / m
        moved += max(p - q, 0) * n
        p, q = max(p, 1e-4), max(q, 1e-4)
        total += (p - q) * math.log(p / q)
    return total, (len(bins) - 1) * (1 / n + 1 / m), round(moved)


def _unsettled_events(as_of_date: str, reference_date: str) -> set[str]:
    """Dịp lễ có nhãn còn thay đổi giữa hai mốc nên không đem ra so."""
    if as_of_date == reference_date:
        return set()
    start = (date.fromisoformat(reference_date) - timedelta(days=SEASON_WINDOW_DAYS)).isoformat()
    events = {name for name, day in SEASON_EVENTS if start < day <= as_of_date}
    if any(start < f"{year}-11-30" and f"{year}-11-01" <= as_of_date for year in range(2017, 2019)):
        events.add("black_friday")
    return events


def _distribution(
    df: DataFrame, reference: DataFrame, rule: SignalRule, skip_events: set[str]
) -> tuple[dict[Any, int], dict[Any, int]]:
    """Đếm số dòng có giá trị theo nhóm; cột số chia 10 khoảng theo phân vị của bản tham chiếu."""
    from pyspark.sql import functions as F

    column = F.col(rule.name)
    if rule.name == "category_season":
        skip = F.array(*[F.lit(e) for e in sorted(skip_events)]).cast("array<string>")
        column = F.nullif(F.array_join(F.array_except(F.split(column, ","), skip), ","), F.lit(""))
    elif dict(reference.dtypes)[rule.name] != "string":
        value = column.cast("double")
        cuts = reference.select(
            F.percentile_approx(value, [i / 10 for i in range(1, 10)], 10000).alias("cuts")
        ).first()["cuts"]
        edges = sorted(set(cuts or []))
        column = F.when(
            value.isNotNull(), sum((F.when(value > e, 1).otherwise(0) for e in edges), F.lit(0))
        )

    def count(frame: DataFrame) -> dict[Any, int]:
        rows = frame.select(column.alias("k")).where("k IS NOT NULL").groupBy("k").count()
        return {r["k"]: r["count"] for r in rows.collect() if r["k"] != "unknown"}  # thiếu ngành

    return count(df), count(reference)


def check_signals(
    spark: SparkSession,
    gold: Mapping[str, DataFrame],
    reference: Mapping[str, DataFrame],
    as_of_date: str,
    reference_date: str,
) -> list[dict[str, object]]:
    """Chạy 3 kiểm tra cho từng signal. Cần các view `dq_<bảng Silver>` từ `check_silver`."""
    checks = []
    skip_events = _unsettled_events(as_of_date, reference_date)
    for rule in SIGNAL_RULES:
        df, ref, target = gold[rule.table], reference[rule.table], f"gold.{rule.table}"
        df.createOrReplaceTempView("dq_gold")

        counts, ref_counts = _distribution(df, ref, rule, skip_events)
        n, filled = df.count(), sum(counts.values())
        if rule.max_drop is None:
            passed, failed, severity = 0 < n == filled, n - filled, "P0"
            details = f"{failed}/{n} dòng thiếu giá trị, yêu cầu 0."
        else:
            cover, ref_cover = filled / max(n, 1), sum(ref_counts.values()) / max(ref.count(), 1)
            passed = n > 0 and cover >= ref_cover * (1 - rule.max_drop)
            failed, severity = 0 if passed else round((ref_cover - cover) * n), "P1"
            details = (
                f"Có giá trị {cover:.2%}, tham chiếu {ref_cover:.2%}, "
                f"được giảm tối đa {rule.max_drop:.0%}."
            )
        checks.append(_record(f"{rule.name}.missing", target, severity, passed, failed, details))

        failed = spark.sql(f"SELECT COUNT_IF({rule.invalid}) FROM dq_gold g {rule.source}").first()[
            0
        ]
        checks.append(
            _record(
                f"{rule.name}.range", target, "P0", failed == 0, failed, f"{failed}/{n} dòng sai."
            )
        )

        value, noise, moved = psi(counts, ref_counts)
        limit = rule.psi_limit + noise
        passed = value <= limit
        details = f"PSI {value:.3f}, ngưỡng {limit:.3f}."
        if rule.name == "category_season" and skip_events:
            details += f" Không so: {', '.join(sorted(skip_events))}."
        checks.append(
            _record(
                f"{rule.name}.distribution", target, "P1", passed, 0 if passed else moved, details
            )
        )
    return checks


def _silver_counts(spark: SparkSession, silver: Mapping[str, DataFrame]) -> list[tuple[int, ...]]:
    """Với mỗi quy tắc Silver: (tổng số dòng, số dòng lỗi, số dòng lỗi chưa xử lý)."""
    for name, df in silver.items():
        df.createOrReplaceTempView(f"dq_{name}")
    return [
        tuple(
            spark.sql(
                f"SELECT COUNT(*), COUNT_IF({rule.failed}), "
                f"COUNT_IF(({rule.failed}) AND NOT COALESCE({rule.flag}, FALSE)) "
                f"FROM dq_{rule.table} {rule.source}"
            ).first()
        )
        for rule in SILVER_RULES
    ]


def check_silver(
    spark: SparkSession, silver: Mapping[str, DataFrame], reference: Mapping[str, DataFrame]
) -> list[dict[str, object]]:
    """Kiểm tra khoá chính và lỗi nặng M1: lỗi phải được xử lý và không tăng so với tham chiếu."""
    ref_counts = None if reference is silver else _silver_counts(spark, reference)
    counts = _silver_counts(spark, silver)
    checks = []
    for table, keys in SILVER_KEYS.items():
        cols = ", ".join(keys)
        any_null = " OR ".join(f"{k} IS NULL" for k in keys)
        n, bad = spark.sql(
            f"SELECT COUNT(*), COUNT_IF({any_null}) + COUNT(*) - COUNT(DISTINCT struct({cols})) "
            f"FROM dq_{table}"
        ).first()
        details = f"{bad}/{n} dòng trùng hoặc thiếu khoá ({cols})."
        if issue := SILVER_KEY_ISSUES.get(table):
            details += f" Vấn đề M1: {issue}."
        checks.append(
            _record("key_valid", f"silver.{table}", "P0", n > 0 and bad == 0, bad, details)
        )
    for rule, (n, bad, untreated), (ref_n, ref_bad, _) in zip(
        SILVER_RULES, counts, ref_counts or counts, strict=True
    ):
        minor = 0 if rule.severity == "P0" else math.floor(n * MINOR_SHARE)
        allowed = math.ceil(ref_bad / max(ref_n, 1) * n) + minor
        details = f"{bad}/{n} dòng lỗi (cho phép {allowed}), {untreated} chưa gắn cờ."
        if rule.issue:
            details += f" Vấn đề M1: {rule.issue}."
        passed = n > 0 and bad <= allowed and untreated <= minor
        checks.append(
            _record(rule.name, f"silver.{rule.table}", rule.severity, passed, bad, details)
        )
    return checks


def run_suite(
    spark: SparkSession,
    silver: Mapping[str, DataFrame],
    reference_silver: Mapping[str, DataFrame],
    as_of_date: str,
    reference_date: str,
) -> list[dict[str, object]]:
    """Tính 15 signal từ Silver rồi chạy toàn bộ kiểm tra."""

    def build(source: Mapping[str, DataFrame], day: str) -> dict[str, DataFrame]:
        inputs = {name: source[name] for name in SILVER_INPUTS}
        return {k: v.cache() for k, v in build_gold_signals(spark, inputs, day).items()}

    checks = check_silver(spark, silver, reference_silver)
    reference = build(reference_silver, reference_date)
    gold = build(silver, as_of_date)
    try:
        return checks + check_signals(spark, gold, reference, as_of_date, reference_date)
    finally:
        for df in (*gold.values(), *reference.values()):
            df.unpersist()


def write_csv(checks: list[dict[str, object]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, FIELDS)
        writer.writeheader()
        writer.writerows(checks)


def format_report(checks: list[dict[str, object]]) -> str:
    lines = [
        f"{'ĐẠT' if c['passed'] else 'KHÔNG ĐẠT':<10}{c['severity']}  "
        f"{c['target_table']}.{c['rule_name']}: {c['details']}"
        for c in checks
    ]
    failed = [c for c in checks if not c["passed"]]
    p0 = sum(c["severity"] == "P0" for c in failed)
    lines.append(f"Đạt {len(checks) - len(failed)}/{len(checks)}, không đạt: {p0} P0.")
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    cfg = get_settings()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset-version", default=cfg.dataset_version)
    parser.add_argument("--as-of-date", default=cfg.as_of_date)
    parser.add_argument("--reference-version", help=f"mặc định {SERVING_DATASET_VERSION}")
    parser.add_argument(
        "--reference-date", help="mặc định: cuối tháng trước, hoặc cùng ngày nếu so với bản khác"
    )
    parser.add_argument("--silver-base-uri", help="thư mục chứa <phiên bản>/<bảng> thay cho MinIO")
    parser.add_argument("--output", type=Path, help="ghi kết quả ra CSV")
    args = parser.parse_args(argv)
    args.reference_version = args.reference_version or SERVING_DATASET_VERSION
    if args.reference_date is None:
        same = args.reference_version == args.dataset_version
        args.reference_date = previous_month_end(args.as_of_date) if same else args.as_of_date
    return args


def main(argv: list[str] | None = None) -> int:
    from src.common.spark_pg import get_spark

    args = parse_args(argv)
    configure_logging()
    cfg = get_settings()
    spark = get_spark("dq-suite", settings=cfg)

    def read(version: str) -> dict[str, DataFrame]:
        base = args.silver_base_uri
        return {
            table: spark.read.parquet(
                f"{base.rstrip('/')}/{version}/{table}"
                if base
                else cfg.lake_uri("silver", table, version)
            )
            for table in SILVER_KEYS
        }

    try:
        silver = read(args.dataset_version)
        same = args.reference_version == args.dataset_version
        checks = run_suite(
            spark,
            silver,
            silver if same else read(args.reference_version),
            args.as_of_date,
            args.reference_date,
        )
    finally:
        spark.stop()
    if args.output:
        write_csv(checks, args.output)
    print(format_report(checks))
    return int(any(c["severity"] == "P0" and not c["passed"] for c in checks))


if __name__ == "__main__":
    sys.exit(main())
