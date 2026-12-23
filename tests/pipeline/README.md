# Kiểm Thử Pipeline ETL (`tests/pipeline/`)

Thư mục này chứa toàn bộ unit test và integration test cho pipeline Bronze / Silver, cấu hình Spark/S3A/JDBC, logging và DQ audit helpers.

## Danh sách file test

| File | Loại | Nội dung chính |
|---|---|---|
| `test_config_and_spark_helpers.py` | Unit (thuần Python) | Cấu hình `Settings`, S3A Magic Committer, `SPARK_SHUFFLE_PARTITIONS`, tham số JDBC, transaction đơn ghi batch DQ (`complete_pipeline_run`, `log_dq_checks_batch`), tách UTF-8 BOM, schema contract Bronze, CLI `--fail-on-corrupt` / `--allow-corrupt`, fallback log level |
| `test_silver_helpers.py` | Unit (thuần Python) | Bảng bỏ dấu tiếng Bồ (gồm `º`/`ª`), 2 danh mục bổ sung, sửa 5 typo tiếng Anh, hộp bao Brazil, `SilverConfig`, `resolve_layer_uri`, `SilverRunReport`, helper DQ `SUCCESS`/`FAILED` (không che lỗi gốc), CLI `--stage` / `--skip-dq-log` / `--max-records-per-file`, formatter pretty/JSON, bảng ASCII, leo thang log level |
| `test_bronze_ingest.py` | Integration (PySpark) | Nạp batch song song 9 bảng, bóc BOM, giữ xuống dòng `order_reviews`, giữ chuỗi thô `"BAD_PRICE"`, mặc định fail-fast vs `--allow-corrupt`, hủy job song song (`max_workers=1,4`), streaming `availableNow` kiểm tra trước khi ghi qua `foreachBatch`, kiểm tra CLI `run_all.main()` |
| `test_silver_clean.py` | Integration (PySpark 4 ANSI) | End-to-end 8 bảng Silver, quarantine `_corrupt_record` và NULL-PK, cờ orphan FK liên bảng, lỗi schema contract, vòng đời DQ `RUNNING` → `FAILED` khi crash giữa chừng, tương thích ngược khi thiếu `_corrupt_record`, `--on-corrupt fail`, idempotency |

> **Tính cô lập (an toàn):** Các integration test dùng thư mục tạm `tmp_path` và `SparkSession` `local[2]` cục bộ — **không** đọc/ghi hay làm thay đổi dữ liệu trong MinIO, PostgreSQL hoặc `data/raw/`.

---

## 1. Chạy nhanh unit test cục bộ (`.venv`, không cần Docker)

```powershell
# Chạy toàn bộ test pipeline trên host (PySpark test sẽ tự skip trên Windows nếu chưa có HADOOP_HOME)
.\.venv\Scripts\pytest.exe tests/pipeline -v

# Chỉ chạy 2 file unit test thuần Python
.\.venv\Scripts\pytest.exe tests/pipeline/test_config_and_spark_helpers.py tests/pipeline/test_silver_helpers.py -v
```

```bash
# macOS / Linux (khi đã kích hoạt .venv)
pytest tests/pipeline/test_config_and_spark_helpers.py tests/pipeline/test_silver_helpers.py -v
```

---

## 2. Chạy đầy đủ test pipeline trong Docker (có PySpark thật)

```powershell
# Toàn bộ 4 file test trong tests/pipeline/
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint pytest pyspark-etl tests/pipeline -v

# Chỉ chạy test Bronze
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint pytest pyspark-etl tests/pipeline/test_bronze_ingest.py -v

# Chỉ chạy test Silver
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint pytest pyspark-etl tests/pipeline/test_silver_clean.py -v

# Lọc nhanh theo tên test (-k)
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint pytest pyspark-etl tests/pipeline -k "orphan_fk or fail_on_corrupt" -v
```

---

## Tài liệu liên quan

- Hướng dẫn chạy toàn bộ test của repo: [../README.md](../README.md)
- Hướng dẫn chạy pipeline Bronze / Silver: [../../docs/PIPELINE_QUICKSTART.md](../../docs/PIPELINE_QUICKSTART.md)
