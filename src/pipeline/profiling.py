"""Bước pipeline profiling (M1): chạy lại notebook EDA và đưa kết quả vào schema `dq`.

Logic EDA chỉ nằm ở một chỗ là hai notebook (code và nhận xét đi cùng nhau). Bước này
không viết lại logic đó, chỉ:
1. (tuỳ chọn ``--execute``) chạy notebook 01 rồi 02 bằng nbconvert; notebook ghi kết quả
   ra ``docs/eda/results/*.csv``;
2. nạp mỗi file CSV thành một bảng ``dq.eda_<tên file>`` trong PostgreSQL.

Chạy:
    python -m src.pipeline.profiling              # nạp CSV hiện có vào dq
    python -m src.pipeline.profiling --execute    # chạy lại notebook rồi nạp
    python -m src.pipeline.profiling --dry-run    # chỉ liệt kê bảng sẽ nạp, không cần DB
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.common.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)

ROOT = Path(__file__).resolve().parents[2]
RESULTS_DIR = ROOT / "docs" / "eda" / "results"
NOTEBOOKS = (
    ROOT / "notebooks" / "01_m1_eda.ipynb",
    ROOT / "notebooks" / "02_m1_eda_checks.ipynb",
)
SCHEMA = "dq"


def table_name(csv_path: Path) -> str:
    """`issues.csv` -> `eda_issues`; ký tự lạ thành `_` để làm tên bảng an toàn."""
    stem = re.sub(r"[^0-9a-z]+", "_", csv_path.stem.lower()).strip("_")
    return f"eda_{stem}"


def execute_notebooks(notebooks: tuple[Path, ...] = NOTEBOOKS, timeout: int = 3600) -> None:
    """Chạy lần lượt từng notebook tại chỗ; notebook tự ghi CSV vào `docs/eda/results`."""
    for nb in notebooks:
        logger.info("Chạy notebook %s", nb.name)
        subprocess.run(
            [
                sys.executable,
                "-m",
                "jupyter",
                "nbconvert",
                "--to",
                "notebook",
                "--execute",
                "--inplace",
                f"--ExecutePreprocessor.timeout={timeout}",
                str(nb),
            ],
            check=True,
        )


def load_results(results_dir: Path = RESULTS_DIR) -> dict[str, pd.DataFrame]:
    """Đọc mọi CSV kết quả; bỏ qua file rỗng; thêm cột `loaded_at` (UTC)."""
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
    frames: dict[str, pd.DataFrame] = {}
    for path in sorted(results_dir.glob("*.csv")):
        try:
            df = pd.read_csv(path)
        except pd.errors.EmptyDataError:
            logger.warning("Bỏ qua %s: file rỗng", path.name)
            continue
        frames[table_name(path)] = df.assign(loaded_at=loaded_at)
    return frames


def publish(frames: dict[str, pd.DataFrame], engine) -> None:
    """Ghi đè từng bảng `dq.eda_*` (mỗi lần chạy là một bản kết quả mới)."""
    for name, df in frames.items():
        df.to_sql(name, engine, schema=SCHEMA, if_exists="replace", index=False)
        logger.info("Đã nạp %s.%s: %d dòng", SCHEMA, name, len(df))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Nạp kết quả profiling M1 vào schema dq.")
    p.add_argument("--execute", action="store_true", help="chạy lại 2 notebook EDA trước khi nạp")
    p.add_argument("--dry-run", action="store_true", help="chỉ liệt kê bảng, không ghi DB")
    p.add_argument("--results-dir", type=Path, default=RESULTS_DIR)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    configure_logging()
    args = parse_args(argv)
    if args.execute:
        execute_notebooks()
    frames = load_results(args.results_dir)
    if not frames:
        raise SystemExit(f"Không có CSV kết quả trong {args.results_dir}")
    if args.dry_run:
        for name, df in frames.items():
            print(f"{SCHEMA}.{name}: {len(df)} dòng, {df.shape[1]} cột")
        return

    from sqlalchemy import create_engine

    from src.common.db import apply_migrations, yoyo_database_url

    apply_migrations()  # bảo đảm schema dq đã có
    engine = create_engine(yoyo_database_url())
    publish(frames, engine)


if __name__ == "__main__":
    main()
