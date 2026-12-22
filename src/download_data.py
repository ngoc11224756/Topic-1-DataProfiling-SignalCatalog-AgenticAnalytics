"""Download the 9 Olist Brazilian E-Commerce CSV files into data/raw/ via kagglehub."""

from __future__ import annotations

import shutil
from pathlib import Path

import kagglehub

from src.common.config import get_settings

KAGGLE_DATASET = "olistbr/brazilian-ecommerce"


def download_olist(dest_dir: Path | None = None) -> Path:
    cfg = get_settings()
    target = dest_dir or cfg.raw_data_dir
    target.mkdir(parents=True, exist_ok=True)

    downloaded_path = Path(kagglehub.dataset_download(KAGGLE_DATASET))
    csv_files = sorted(downloaded_path.glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {downloaded_path}")

    for src_csv in csv_files:
        shutil.copy2(src_csv, target / src_csv.name)

    print(f"Copied {len(csv_files)} Olist CSV files to {target}")
    return target


def main() -> None:
    download_olist()


if __name__ == "__main__":
    main()
