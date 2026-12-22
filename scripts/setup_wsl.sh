#!/usr/bin/env bash
# Cài môi trường chạy notebook EDA trong WSL (Ubuntu), không cần winutils.
# Chạy trong cửa sổ Ubuntu (WSL), từ thư mục dự án:
#   cd /mnt/c/Users/thanh/VSF_T1_NguyenVanQuoc_batch5 && bash scripts/setup_wsl.sh
set -euo pipefail
cd "$(dirname "$0")/.."
VENV="${VENV:-$HOME/.venvs/olist}"   # venv đặt trên ổ Linux cho nhanh, không để trong /mnt/c

echo "== 1. Java 17 và python3-venv"
if ! java -version 2>&1 | grep -qE 'version "(1[7-9]|2[0-9])'; then
  sudo apt-get update && sudo apt-get install -y openjdk-17-jre-headless
fi
python3 -c "import ensurepip" 2>/dev/null || sudo apt-get install -y python3-venv

echo "== 2. venv $VENV và các gói của dự án"
[ -d "$VENV" ] || python3 -m venv "$VENV"
"$VENV/bin/pip" install -q --upgrade pip
"$VENV/bin/pip" install -q -e ".[etl,eda]"
"$VENV/bin/python" -m ipykernel install --user --name olist-wsl --display-name "Python (olist WSL)" >/dev/null

echo "== 3. Kiểm tra MinIO và Spark (lần đầu Spark tải thêm thư viện S3, mất vài phút)"
"$VENV/bin/python" - <<'EOF'
import sys, urllib.request
sys.path.insert(0, ".")
from src.common.config import get_settings
from src.common.spark_pg import get_spark
cfg = get_settings()
try:
    urllib.request.urlopen(cfg.minio_endpoint + "/minio/health/live", timeout=5)
    print("MinIO OK:", cfg.minio_endpoint)
except Exception as e:
    print("CHƯA tới được MinIO", cfg.minio_endpoint, "->", e)
    print("  Bật MinIO trên Windows: docker compose --env-file .env -f docker/docker-compose.yml up -d minio")
s = get_spark("smoke", settings=cfg)
print("Spark", s.version, "| count =", s.range(5).count())
s.stop()
EOF

echo
echo "Xong. Chạy notebook bằng một trong hai cách:"
echo "  - $VENV/bin/jupyter lab --no-browser   (mở đường link in ra trong trình duyệt Windows)"
echo "  - VS Code: cài extension WSL, mở thư mục dự án trong WSL, chọn kernel 'Python (olist WSL)'"
