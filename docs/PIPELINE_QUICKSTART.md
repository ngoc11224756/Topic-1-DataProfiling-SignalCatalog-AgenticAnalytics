# Hướng Dẫn Chạy Pipeline PySpark + MinIO + PostgreSQL (Dành Cho Nhóm)

## 1. Kiến trúc tổng quan

```text
Raw CSVs (data/raw/)
   │  PySpark E+L (giữ nguyên chuỗi thô + cột truy vết)
   ▼
[ MinIO (dev) · S3 (prod) — Bucket: olist-lake ]
 ├─ bronze/<dataset_version>/<table>/  ──► EDA (M1): tìm lỗi trên dữ liệu thô
 │     │  PySpark T (ép kiểu, làm sạch, gắn cờ is_valid / data_caveat)
 │     ▼
 ├─ silver/<dataset_version>/<table>/  ──► DQ Suite (M3): kiểm tra pass/fail ──┐
 │     │  PySpark T (tính 15 signal theo as_of_date)                           │
 │     ▼                                                                       ▼
 └─ gold/<dataset_version>/as_of=.../  ──► Load Gold ──► PostgreSQL (Docker, yoyo DDL)
                                                          • gold.* (bảng sạch + signal)
                                                          • dq.*   (kết quả DQ cho M4)
                                                                  │
                                                                  ▼ (tài khoản chỉ đọc agent_reader)
                                                          Agent NL→SQL (M4)
```

### Nguyên tắc thiết kế chính
- **Bronze giữ nguyên chuỗi thô (`StringType`):** Không tự động ép kiểu khi nạp CSV để tránh việc ngày/số bị lỗi trong bộ dữ liệu cài sẵn $N$ lỗi bị biến thành `NULL` âm thầm.
- **Có 4 cột kỹ thuật ở Bronze:** 3 cột truy vết nguồn (lineage: `_source_file`, `_dataset_version`, `_ingested_at`) và cột `_corrupt_record` (`mode="PERMISSIVE"`). **Mặc định pipeline sẽ dừng ngay (fail-fast)** trước khi ghi Parquet nếu phát hiện dòng CSV sai cấu trúc (`corrupt_count > 0`) để không làm bẩn tầng Bronze/Silver; có thể truyền `--allow-corrupt` khi cần chạy thử hoặc khảo sát dữ liệu bẩn (sẽ ghi log `WARNING` và lưu nguyên dòng lỗi vào `_corrupt_record`).
- **Kiểm tra schema & tối ưu hiệu năng Spark/Docker:** Tự động bóc **UTF-8 BOM** (`product_category_name_translation.csv`), kiểm tra đủ cột bắt buộc (`EXPECTED_COLUMNS`) fail-fast trước khi chạy Spark, chỉ bật `multiLine=true` cho `order_reviews` để 8 bảng còn lại đọc phân mảnh trên nhiều nhân, nạp song song 9 bảng (`--max-workers`), bật **S3A Magic Committer**, tối ưu PostgreSQL JDBC (`reWriteBatchedInserts=true`, `fetchsize=10000`), và nhúng sẵn 3 gói JAR (`postgresql`, `hadoop-aws`, `spark-hadoop-cloud`) vào `/opt/spark/jars/` để khởi động nhanh và chạy offline.
- **Phân phiên bản dữ liệu trên MinIO (`dataset_version`):** Khi nhận bộ dữ liệu đánh giá cài sẵn lỗi (ví dụ `eval_v1`), chỉ cần đổi `--dataset-version eval_v1` mà không ghi đè bản gốc `kaggle_v1`.
- **PostgreSQL chỉ phục vụ tầng Gold + DQ:** Quản lý schema bằng **`yoyo-migrations`**, cấp quyền chỉ đọc (`agent_reader`) cho Agent M4.
- **Không lưu mật khẩu trong Git:** Toàn bộ thông tin đăng nhập nằm trong file `.env` cục bộ (đã được `.gitignore` chặn).
- **Image Object Storage (`pgsty/silo` + `pgsty/mc`):** Dùng bản fork mã nguồn mở cộng đồng tương thích 100% với MinIO (S3 API, biến môi trường `MINIO_*`, giao diện Console `:9001`) vì MinIO đã ngừng cho tải image công khai trên Docker Hub và Quay.io.

---

## 2. Cài đặt môi trường Python (dùng `pyproject.toml`, không cần `requirements.txt`)
- Yêu cầu: **Docker Desktop** và **Python `>= 3.10`**.
- Tạo virtual environment và cài theo nhu cầu:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1   # macOS/Linux: source .venv/bin/activate

# Cài đủ toàn bộ (ETL + EDA + Dev)
pip install -e ".[etl,eda,dev]"

# Hoặc chỉ cài phần cần thiết:
# pip install -e ".[eda]"      # Thành viên chỉ làm EDA / notebook
# pip install -e ".[etl]"      # Chạy PySpark ETL cục bộ
```

---

## 3. Khởi động hạ tầng & Nạp tầng Bronze lên MinIO

### Bước 1: Tạo file `.env` và điền thông tin đăng nhập cục bộ
```powershell
Copy-Item .env.example .env
```
Mở `.env` và tự điền các biến trống: `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` (**tối thiểu 8 ký tự**), `POSTGRES_USER`, `POSTGRES_PASSWORD` (và `POSTGRES_AGENT_PASSWORD` nếu muốn bật mật khẩu cho tài khoản chỉ đọc).

### Bước 2: Bật MinIO (`pgsty/silo`) + PostgreSQL bằng Docker
```powershell
docker compose --env-file .env -f docker/docker-compose.yml up -d minio minio-init postgres
docker compose --env-file .env -f docker/docker-compose.yml ps
```
> **Lưu ý:** Luôn truyền `--env-file .env` vì file `docker-compose.yml` nằm trong thư mục `docker/`.

Kiểm tra nhanh:
- `olist_minio` và `olist_dw` ở trạng thái **`healthy`**, `olist_minio_init` báo **`Exited (0)`**.
- **MinIO Console (xem file Parquet trên web):** `http://localhost:9001` (đăng nhập bằng tài khoản bạn đã điền trong `.env`, kiểm tra bucket `olist-lake` đã được tạo).
- **PostgreSQL:** `localhost:5432` / DB `olist_analytics`.

### Bước 3: Chuẩn bị 9 file CSV Olist trong `data/raw/`
- **Nếu bạn đã tải sẵn bộ Olist trước đó:** chỉ cần copy 9 file `.csv` vào thư mục **`data/raw/`** (thư mục này đã được `.gitignore` bỏ qua) — **không cần tải lại từ Kaggle**.
- **Nếu chưa có dữ liệu:** chạy lệnh tải tự động từ Kaggle:
```powershell
python -m src.download_data
```

### Bước 4: Build image & Chạy PySpark ETL nạp Bronze lên MinIO (và chạy migration `yoyo`)
```powershell
# Build image pyspark-etl (chạy lần đầu hoặc khi đổi Dockerfile.pyspark; JAR đã nhúng sẵn trong /opt/spark/jars/)
docker compose --env-file .env -f docker/docker-compose.yml build pyspark-etl

# Chế độ batch: nạp song song toàn bộ 9 file CSV vào s3a://olist-lake/bronze/kaggle_v1/
# (Mặc định fail-fast khi có dòng CSV lỗi; thêm --allow-corrupt để ghi nhận vào _corrupt_record kèm WARNING)
# (Có thể chỉnh số luồng bằng --max-workers 4 hoặc đổi thư mục CSV bằng --input-dir <đường-dẫn>)
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --dataset-version kaggle_v1

# Chế độ streaming (mô phỏng micro-batch từ thư mục landing; mặc định availableNow không giới hạn số file/batch)
# (Kiểm tra _corrupt_record trước khi ghi Parquet qua foreachBatch; thêm --allow-corrupt nếu muốn cho phép dòng lỗi)
# (Có thể thêm --max-files-per-trigger N khi chạy cùng --continuous để giới hạn kích thước mỗi micro-batch)
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --mode stream --stream-table orders --landing-dir data/lake/landing/orders
```

*(Chạy thử nhanh với dữ liệu mẫu `sample_data/` mà không cần tải Kaggle: thêm cờ `--sample --dataset-version sample_v1`.)*

### Bước 5: Chạy tầng Silver (làm sạch Bronze Parquet → Silver Parquet trên MinIO)
Tầng Silver kiểm tra schema contract của Bronze, ép kiểu an toàn bằng Spark 4 `try_cast`, khử trùng PK xác định, chuẩn hóa địa lý (null tọa độ ngoài Brazil trừ Fernando de Noronha trước khi bỏ trùng và tính trung vị; gắn cờ `coord_spread_km` / `has_wide_coord_spread` / `has_multi_state_zip` trên `dim_geolocation`; giữ cột `city` gốc + `city_norm` bỏ dấu không khoảng trắng, loại bỏ chuỗi email/URL, hậu tố `-<UF>` và mã bang đơn lẻ; gắn cờ `has_state_zip_mismatch` trên `customers` / `sellers`), giữ `NULL` kèm cờ `is_category_missing` cho 610 sản phẩm thiếu danh mục (Gold hiển thị `'unknown'`), tách riêng `_quarantine/` cho cả dòng `_corrupt_record` và NULL-PK, gắn các cờ **không chồng nhau** theo quyết định họp M2 23/12 (`has_timestamp_anomaly` vs `is_approval_logged_late` vs `has_status_date_conflict`; `is_installment_interest_overpay` yêu cầu `max_installments > 1` vs `has_payment_mismatch` gồm cả trả thiếu và trả dư 1 kỳ; giữ đủ 64 dòng `has_review_before_purchase`; `is_post_title_form_launch` tính theo `review_answer_ts >= 2018-04-26`; không lọc theo `as_of_date`, không nối `order_reviews` vào `orders`, không gộp đơn tách giỏ 24 giờ — thực hiện bằng `purchase_group_id` ở tầng Gold/truy vấn) và ghi 8 bảng chuẩn hóa vào `s3a://olist-lake/silver/<dataset_version>/` (`dim_geolocation`, `customers`, `sellers`, `products`, `order_items`, `order_payments`, `order_reviews`, `orders`) với `maxRecordsPerFile`, kèm `_silver_manifest/` trên MinIO và ghi log kiểm toán vào PostgreSQL `dq.pipeline_runs` / `dq.dq_check_results` (tắt bằng `--skip-dq-log`).

```powershell
# Chạy riêng tầng Silver (mặc định chạy yoyo migration 002_dq_tables.sql và ghi DQ audit vào Postgres)
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage silver --dataset-version kaggle_v1

# Chạy Silver chỉ ghi Parquet/manifest lên MinIO (bỏ qua Postgres DQ logging)
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage silver --dataset-version kaggle_v1 --skip-dq-log

# Hoặc chạy liên hoàn Bronze -> Silver
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage bronze-silver --dataset-version kaggle_v1

# Hoặc gọi trực tiếp module silver_clean (--on-corrupt fail, --max-records-per-file, --skip-dq-log)
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint python pyspark-etl -m src.pipeline.silver_clean --dataset-version kaggle_v1 --on-corrupt fail --max-records-per-file 250000
```

> **Biến môi trường tùy chọn (tuning & logging, xem `.env.example`):** `SPARK_SHUFFLE_PARTITIONS` (mặc định `8`), `SPARK_LOG_LEVEL` (mặc định `ERROR` để giảm log nhiễu của Spark JVM), `LOG_FORMAT=pretty|json` (mặc định `pretty`), `LOG_LEVEL=INFO`.

### Bước 6: Chạy tầng Gold (Silver Parquet → Gold Parquet trên MinIO + PostgreSQL `gold.*` & views)
Tầng Gold tính 15 signal M2 theo `as_of_date` (mặc định `AS_OF_DATE=2018-08-31`), bổ sung các cột phụ phục vụ nối bảng và hành động (`last_installments`, `purchased_product_ids`, `customer_unique_id`, `customer_state`, `order_purchase_ts`, `delivery_state`, `days_since_delivery`, `order_estimated_ts`, `sector`, `median_price`, `main_seller_id`, `orders_30d`), chạy kiểm tra DQ P0/P1 (không rỗng, PK không null/trùng, domain enum, khoảng giá trị, đối chiếu `monetary_total` với Silver, phủ FK `customer_unique_id` và `main_seller_id`), nạp nguyên tử vào PostgreSQL thông qua schema tạm `staging.*` (trong 1 transaction duy nhất có advisory lock, cập nhật `gold.snapshot_registry` và thay thế đúng snapshot `as_of_date`, giữ nguyên lịch sử ngày khác), sau đó ghi Parquet vào `s3a://olist-lake/gold/<dataset_version>/<table>/as_of=<ngày>/` (và tự động làm mới `gold.city_ref` khi chạy qua `run_all` nếu không truyền `--skip-location-ref`). Các bảng nền (`004_gold_signals.sql`), 2 cột bổ sung (`006_gold_view_fixes.sql`), bảng truy vết + guardrail `agent_reader` (`007_gold_hardening.sql`), 4 view hành động + `COMMENT ON` lặp lại được (`migrations/views/gold_views.sql`) và từ điển dữ liệu ([gold_data_dictionary.md](m2/gold_data_dictionary.md)) cấp quyền `SELECT` cho `agent_reader` (không cấp quyền trên `staging`).

```powershell
# Chạy riêng tầng Gold (tự chạy yoyo migration 004/005/006/007 + migrations/views/gold_views.sql, nạp Postgres + ghi MinIO + log DQ + làm mới gold.city_ref trừ khi --skip-location-ref)
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage gold --dataset-version kaggle_v1 --as-of-date 2018-08-31

# Chạy Gold chỉ ghi Parquet lên MinIO (bỏ qua nạp Postgres gold.*)
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage gold --dataset-version kaggle_v1 --skip-pg-load

# Bản thử (sample_v1, eval_injected_v1) bắt buộc có --skip-pg-load để không ghi đè gold.* của kaggle_v1
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage gold --dataset-version eval_injected_v1 --skip-pg-load

# Chạy liên hoàn Silver -> Gold hoặc toàn bộ Bronze -> Silver -> Gold
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage silver-gold --dataset-version kaggle_v1
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage all --dataset-version kaggle_v1

# Hoặc gọi trực tiếp module gold_signals
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint python pyspark-etl -m src.pipeline.gold_signals --dataset-version kaggle_v1 --as-of-date 2018-08-31

# Chạy báo cáo đối chiếu snapshot chỉ đọc trong PostgreSQL
Get-Content -Raw scripts/gold_snapshot_report.sql | docker exec -i olist_dw sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB'
```

> **Nạp Gold lên PostgreSQL managed có TLS (vd. Neon):** tạo file `.env.neon` (đã gitignore) khai báo `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_AGENT_PASSWORD`, và `POSTGRES_SSLMODE=require`, rồi chạy với override [docker-compose.neon.yml](../docker/docker-compose.neon.yml) (giữ MinIO cục bộ, dùng kết nối **direct** không `-pooler`):
> ```powershell
> docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.neon.yml `
>   run --rm pyspark-etl --stage gold --dataset-version kaggle_v1 --as-of-date 2018-08-31
> ```
> Tham khảo chi tiết 24 check DQ tầng Gold tại [gold_dq_checks.md](pipeline/gold_dq_checks.md).
> Thành viên làm Agent M4 / EDA chỉ cần truy vấn đọc trên Neon (bằng `agent_reader`, không cần Docker/MinIO): xem [neon_access.md](m4/neon_access.md).

---

## 4. Cách thành viên đọc dữ liệu Bronze / Silver từ MinIO để làm EDA (M1/M2)

### Cách A — Đọc bằng `pandas` (đọc credential từ `.env`, không cần cài Java/Spark)
```python
import os
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

MINIO_OPTS = {
    "key": os.environ["MINIO_ROOT_USER"],
    "secret": os.environ["MINIO_ROOT_PASSWORD"],
    "client_kwargs": {"endpoint_url": os.getenv("MINIO_ENDPOINT", "http://localhost:9000")},
}

orders = pd.read_parquet("s3://olist-lake/bronze/kaggle_v1/orders/", storage_options=MINIO_OPTS)
items = pd.read_parquet("s3://olist-lake/bronze/kaggle_v1/order_items/", storage_options=MINIO_OPTS)
print(orders.shape, orders.dtypes)
print("Corrupt rows:", orders["_corrupt_record"].notna().sum())
```

### Cách B — Đọc bằng `PySpark`
```python
from src.common.config import get_settings
from src.common.spark_pg import get_spark

cfg = get_settings()
spark = get_spark("m1-eda")

orders_df = spark.read.parquet(cfg.lake_uri("bronze", "orders", dataset_version="kaggle_v1"))
orders_df.show(5)

# Đọc bảng Silver đã chuẩn hóa (thay "bronze" bằng "silver")
silver_orders_df = spark.read.parquet(cfg.lake_uri("silver", "orders", dataset_version="kaggle_v1"))
silver_orders_df.show(5)
```

---

## 5. Quản lý migration PostgreSQL bằng `yoyo`
Toàn bộ DDL đánh số (`001`–`007`: schema, bảng, cột, index, role/guardrail) nằm trong thư mục `migrations/` và được theo dõi tự động bởi `yoyo`. Bốn view hành động (`gold.v_*`) được giữ tại một file chuẩn lặp lại được (`migrations/views/gold_views.sql`) để sửa view không phải thêm file đánh số mới; xem chỉ mục đầy đủ tại [migrations/README.md](../migrations/README.md).

```powershell
# Tự đọc .env, chạy migration yoyo mới, áp dụng lại migrations/views/*.sql và đồng bộ mật khẩu agent_reader
python -m src.common.db
```

---

## 6. Chạy kiểm thử tự động (`pytest`) & Kiểm tra code (`ruff`)

Bộ test gồm `tests/test_profiling.py` (unit test thuần Python cho bước nạp `dq.eda_*`) và 6 file trong `tests/pipeline/` (dùng chung fixture `spark` và `make_settings` trong `tests/pipeline/conftest.py`):
- **`tests/pipeline/test_config_and_spark_helpers.py`:** Unit test thuần Python kiểm tra cấu hình Spark/S3A Magic Committer, `SPARK_SHUFFLE_PARTITIONS`, tham số PostgreSQL JDBC (`reWriteBatchedInserts`, `fetchsize`), `Settings.lake_uri`, `--reap-stale-minutes`, transaction đơn ghi batch DQ (`complete_pipeline_run`, `finalize_dq_run`, `record_dq_failure`, `make_dq_check`), tách **UTF-8 BOM**, schema contract (`EXPECTED_COLUMNS`), formatter pretty/JSON và bảng ASCII. Chạy rất nhanh trên máy cục bộ và trực tiếp trên GitHub Actions CI (không cần cài `pyspark`).
- **`tests/pipeline/test_silver_helpers.py`:** Unit test thuần Python kiểm tra hằng số tầng Silver (bảng bỏ dấu tiếng Bồ gồm `º`/`ª`, 2 danh mục thiếu, sửa 5 typo tiếng Anh, hộp bao Brazil gồm đảo Fernando de Noronha, `TITLE_FORM_LAUNCH_DATE = 2018-04-26`, 27 bang `VALID_BRAZIL_STATES`, `SilverConfig` gồm `max_zip_coord_spread_km`, `SilverRunContext` (`Settings.lake_uri`), `SilverRunReport`, leo thang log level, DQ logging `SUCCESS`/`FAILED`, tham số CLI `--stage` / `--skip-dq-log` / `--max-records-per-file`). Chạy trực tiếp trên CI không cần `pyspark`.
- **`tests/pipeline/test_bronze_ingest.py`:** Integration test chạy **PySpark thật** trên bộ CSV giả lập tạo động trong `tmp_path` (nạp batch song song đủ 9 bảng, bóc BOM, giữ xuống dòng `order_reviews`, giữ nguyên chuỗi thô `"BAD_PRICE"`, mặc định fail-fast khi gặp dòng lỗi và `--allow-corrupt` lưu vào `_corrupt_record`, kiểm tra CLI `run_all.main()` mặc định fail khi có dòng lỗi, cột lineage, và streaming `availableNow` kiểm tra trước khi ghi qua `foreachBatch`). Không phụ thuộc `.env`, MinIO hay PostgreSQL.
- **`tests/pipeline/test_silver_clean.py`:** Integration test chạy **PySpark thật** (bật Spark 4 ANSI mode) kiểm tra toàn bộ 8 bảng Silver, quarantine `_corrupt_record` và NULL-PK, cờ orphan FK liên bảng, `coord_spread_km` / `has_wide_coord_spread` / `has_multi_state_zip`, `has_state_zip_mismatch` (không rò rỉ cột tạm `_geo_*`), chuẩn hóa tên thành phố (email/URL, `-<UF>`, mã bang đơn lẻ), `is_post_title_form_launch` theo `review_answer_ts >= 2018-04-26`, `is_installment_interest_overpay` yêu cầu `max_installments > 1` so với `has_payment_mismatch`, lỗi schema contract, vòng đời DQ `RUNNING` → `FAILED` khi crash giữa chừng, tương thích ngược khi Bronze không có `_corrupt_record`, chế độ `--on-corrupt fail`, khử trùng PK, không join fan-out, tính giao trễ theo `DATE`, `payment_sequential` thiếu số `1`, `review_id` dùng chung/mượn và tính idempotent khi chạy lại.
- **`tests/pipeline/test_gold_signals.py`:** Integration test chạy **PySpark thật** trên dữ liệu giả lập, kiểm tra 15 signal Gold, các cột phụ mới, kiểm tra DQ P0/P1 (`evaluate_gold_dq`), thứ tự cột `GOLD_TABLE_COLUMNS` và việc không dùng dữ liệu sau ngày mốc (đơn giao muộn hơn, đánh giá trả lời muộn hơn).
- **`tests/pipeline/test_gold_load.py`:** Unit test thuần Python (không import `pyspark`, chạy trực tiếp trên CI) kiểm tra đồng bộ schema `migrations/004_gold_signals.sql` và `migrations/005_gold_views.sql` với `GOLD_TABLE_COLUMNS`, phân quyền `agent_reader` (chặn `staging`), nạp nguyên tử & rollback 4 bảng qua `staging.*`, vòng đời DQ `RUNNING`/`SUCCESS`/`FAILED`, CLI `run_all`/`gold_signals` và độ phủ của `docs/m2/gold_data_dictionary.md`.

### A. Kiểm tra lint, format & chạy unit test cục bộ (`.venv`)
```powershell
# Windows PowerShell
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check .
.\.venv\Scripts\pytest.exe -v                                     # Toàn bộ test
.\.venv\Scripts\pytest.exe tests/pipeline -v                      # Chỉ nhóm test pipeline
.\.venv\Scripts\pytest.exe tests/pipeline/test_silver_helpers.py -v
.\.venv\Scripts\pytest.exe -k "shuffle_partitions or dq_lifecycle" -v

# macOS / Linux (khi đã kích hoạt .venv)
# ruff check . && ruff format --check . && pytest -v
```
> **Lưu ý:** Trên **GitHub Actions CI** (chỉ cài `.[dev]`, không có `pyspark`) hoặc trên **Windows host** (chưa đặt `HADOOP_HOME` / `winutils.exe` để ghi Parquet cục bộ), các file `tests/pipeline/test_bronze_ingest.py`, `tests/pipeline/test_silver_clean.py` và `tests/pipeline/test_gold_signals.py` sẽ **tự động skip an toàn** kèm thông báo hướng dẫn chạy trong Docker.

### B. Chạy toàn bộ test (unit test + PySpark thật) trong Docker Linux
```powershell
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint pytest pyspark-etl -v
# Hoặc chỉ chạy nhóm test pipeline / một file cụ thể:
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint pytest pyspark-etl tests/pipeline -v
```
> Thư mục `tests/` đã được bind-mount vào `/app/tests` trong `docker-compose.yml`, nên khi bạn sửa hoặc thêm test mới **không cần rebuild image** (chỉ cần chạy lại lệnh `build pyspark-etl` khi thay đổi `docker/Dockerfile.pyspark`).

---

## 7. Dừng hạ tầng khi không dùng
```powershell
# Dừng container nhưng giữ nguyên dữ liệu trong volume
docker compose --env-file .env -f docker/docker-compose.yml down

# (Tùy chọn) Xóa sạch cả volume Postgres & MinIO để làm lại từ đầu
# docker compose --env-file .env -f docker/docker-compose.yml down -v
```
