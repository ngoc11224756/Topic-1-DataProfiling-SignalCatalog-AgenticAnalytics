"""Download Olist Brazilian E-Commerce dataset via kagglehub into data/raw/
and generate small example CSVs in sample_data/.
"""

from pathlib import Path
import shutil
import kagglehub
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SAMPLE_DIR = PROJECT_ROOT / "sample_data"
SAMPLE_ROWS = 20


def main() -> None:
    path = Path(kagglehub.dataset_download("olistbr/brazilian-ecommerce"))
    print("Path to dataset files:", path)

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)

    csv_files = sorted(path.glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {path}")

    for csv_file in csv_files:
        dest = RAW_DIR / csv_file.name
        shutil.copy2(csv_file, dest)
        df_sample = pd.read_csv(dest, nrows=SAMPLE_ROWS)
        df_sample.to_csv(SAMPLE_DIR / csv_file.name, index=False)
        print(f"Copied {csv_file.name} -> data/raw/ and saved {len(df_sample)}-row sample -> sample_data/")


if __name__ == "__main__":
    main()
