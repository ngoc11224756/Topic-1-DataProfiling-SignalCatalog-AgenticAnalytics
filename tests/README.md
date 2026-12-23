# Hướng Dẫn Chạy Kiểm Thử (`tests/`)

Thư mục `tests/` chứa toàn bộ kiểm thử tự động của dự án (unit test thuần Python chạy nhanh trên CI và integration test PySpark chạy trong Docker Linux).

## Cấu trúc thư mục

```text
tests/
├── README.md        # Tài liệu tổng quan & cách chạy toàn bộ test (file này)
└── pipeline/        # Kiểm thử cho tầng pipeline ETL (Bronze, Silver, config/DB/logging)
    ├── README.md
    ├── test_config_and_spark_helpers.py   # Unit test thuần Python (CI)
    ├── test_silver_helpers.py             # Unit test thuần Python (CI)
    ├── test_bronze_ingest.py              # Integration test PySpark (Docker)
    └── test_silver_clean.py               # Integration test PySpark (Docker)
```

> Khi triển khai các cột mốc tiếp theo, có thể mở rộng thêm `tests/dq/` (M3) và `tests/agent/` (M4) mà không ảnh hưởng các test hiện có.

---

## 1. Chạy nhanh cục bộ (lint + format + unit test thuần Python)

Dùng khi phát triển hàng ngày hoặc trước khi tạo PR (tương đương GitHub Actions CI, không cần cài `pyspark`):

```powershell
# Windows PowerShell
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check .
.\.venv\Scripts\pytest.exe -v
```

```bash
# macOS / Linux (khi đã kích hoạt .venv)
ruff check . && ruff format --check . && pytest -v
```

> **Lưu ý:** Trên **GitHub Actions CI** (chỉ cài `.[dev]`, không có `pyspark`) hoặc trên **Windows host** (chưa đặt `HADOOP_HOME` / `winutils.exe` để ghi Parquet cục bộ), các integration test PySpark (`test_bronze_ingest.py`, `test_silver_clean.py`) sẽ **tự động skip an toàn** kèm thông báo hướng dẫn chạy trong Docker.

---

## 2. Chạy đầy đủ toàn bộ test (unit test + PySpark thật trong Docker)

```powershell
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint pytest pyspark-etl -v
```

> Thư mục `tests/` đã được bind-mount vào `/app/tests` trong `docker/docker-compose.yml`, nên khi sửa hoặc thêm test mới **không cần rebuild image** (chỉ cần rebuild khi thay đổi `docker/Dockerfile.pyspark`).

---

## 3. Chạy theo thư mục, file hoặc từ khóa

```powershell
# Chỉ chạy nhóm test pipeline (unit test trên host)
.\.venv\Scripts\pytest.exe tests/pipeline -v

# Chỉ chạy nhóm test pipeline (full PySpark trong Docker)
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint pytest pyspark-etl tests/pipeline -v

# Chạy một file cụ thể
.\.venv\Scripts\pytest.exe tests/pipeline/test_silver_helpers.py -v

# Lọc theo tên test (-k)
.\.venv\Scripts\pytest.exe -k "shuffle_partitions or dq_lifecycle" -v
```

---

## Tài liệu liên quan

- Hướng dẫn chi tiết test pipeline: [pipeline/README.md](pipeline/README.md)
- Hướng dẫn chạy pipeline Bronze / Silver: [../docs/PIPELINE_QUICKSTART.md](../docs/PIPELINE_QUICKSTART.md)
