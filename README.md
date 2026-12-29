# Chủ đề 1 — Data Profiling → Signal Catalog → Agentic Analytics

**Sáng kiến roadmap:** #3 MarTech / V-Growth — *Customer Signal Catalog, Decision & Outcome Schema*
· #7 CIP Marketing Agents — *AI Agent giúp Marketing và Sales tự khai thác Customer Intelligence bằng ngôn ngữ tự nhiên*
**Thời lượng:** 6 tuần
**Dataset:** **Olist Brazilian E-Commerce** (Kaggle, CC BY-NC-SA 4.0)

## Thành viên nhóm

- Phạm Thị Hồng Ngọc
- Hoàng Minh Diệp
- Nguyễn Văn Quốc
- Trần Thanh Long

---

## Cấu trúc thư mục

```text
.
├── .github/            # CI workflow, PR template & SECURITY.md
├── docker/             # Docker Compose (MinIO, PostgreSQL, PySpark ETL) & Dockerfile.pyspark
├── migrations/         # SQL migrations quản lý bằng yoyo-migrations (001_init_schemas, 002_dq_tables)
├── docs/               # Tài liệu dự án (đề bài, báo cáo M1, kế hoạch M2, kết quả EDA, hướng dẫn pipeline)
│   ├── topic-1-problem-statement.md
│   ├── PIPELINE_QUICKSTART.md
│   ├── m1/             # m1_tonghop_report.md, m1_issues.md, m1_eda_team_design.md, review_log.md
│   ├── m2/             # plan_m2.md, signal_catalog.md, signal_selection.md
│   └── eda/results/    # Bảng CSV tổng hợp EDA, cleaning_rules.csv, manifest.json & figures/
├── notebooks/          # Các notebook EDA (01, 02 cho M1; 03 cho 15 signal M2; team/ lưu bản gốc từng người)
├── scripts/            # Script hỗ trợ (build_m1_issues.py, setup_spark4.ps1, setup_wsl.sh)
├── src/                # Code lõi
│   ├── common/         # config.py, db.py, logging_utils.py, spark_pg.py
│   ├── pipeline/       # bronze_ingest.py, profiling.py, silver/ (package module hóa),
│   │                   # silver_clean.py (CLI shim), run_all.py, gold_signals.py (15 signal M2)
│   └── download_data.py
├── tests/              # Kiểm thử tự động (xem docs/PIPELINE_QUICKSTART.md mục 6)
│   ├── test_profiling.py                 # Unit test thuần Python (CI)
│   └── pipeline/       # Kiểm thử pipeline ETL
│       ├── conftest.py                       # Fixture Spark & Settings dùng chung
│       ├── test_config_and_spark_helpers.py  # Unit test thuần Python (CI)
│       ├── test_silver_helpers.py            # Unit test thuần Python (CI)
│       ├── test_bronze_ingest.py             # Integration test PySpark (Docker)
│       ├── test_silver_clean.py              # Integration test PySpark (Docker)
│       └── test_gold_signals.py              # Integration test PySpark (Docker)
├── sample_data/        # Thư mục chờ dữ liệu mẫu gọn nhẹ để test nhanh
├── .env.example        # Mẫu cấu hình biến môi trường (không chứa mật khẩu thật)
├── pyproject.toml      # Nguồn quản lý dependency duy nhất (không dùng requirements.txt)
├── yoyo.ini            # Cấu hình yoyo-migrations
└── README.md           # Mô tả repository
```

## Cài đặt môi trường & Chạy nhanh

Yêu cầu **Python `>= 3.10`** và **Docker Desktop**. Toàn bộ thư viện được quản lý qua `pyproject.toml` (không cần `requirements.txt`).

### 1. Tạo virtual environment & cài thư viện
```bash
# Tạo và kích hoạt virtual environment
python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .\.venv\Scripts\Activate.ps1

# Cài đặt trực tiếp từ pyproject.toml (chọn nhóm phù hợp nhu cầu)
pip install -e ".[etl,eda,dev]"    # Đầy đủ (ETL + EDA + Dev)
# pip install -e ".[eda]"          # Chỉ làm EDA / notebook (pandas, s3fs, matplotlib...)
# pip install -e ".[etl]"          # Chỉ cài nhóm ETL (pyspark, kagglehub)
# pip install -e ".[dev]"          # Chỉ cài công cụ lint/test (ruff, pytest, pre-commit)
```

> **Hỗ trợ cài PySpark cục bộ (tùy chọn):**
> - **Windows PowerShell:** `powershell -ExecutionPolicy Bypass -File scripts\setup_spark4.ps1` (kiểm tra/cài Java 17+, đồng bộ PySpark 4.0 trong `.venv`).
> - **WSL (Ubuntu, chạy notebook không cần `winutils`):** `bash scripts/setup_wsl.sh`.

### 2. Tạo file biến môi trường `.env`
```bash
cp .env.example .env               # Windows PowerShell: Copy-Item .env.example .env
```
Mở `.env` và tự điền các biến đang để trống:
- `MINIO_ROOT_USER` và `MINIO_ROOT_PASSWORD` (**tối thiểu 8 ký tự**)
- `POSTGRES_USER` và `POSTGRES_PASSWORD` (và `POSTGRES_AGENT_PASSWORD` nếu cần bật mật khẩu cho tài khoản chỉ đọc)

> **Lưu ý:** Tuyệt đối **không commit `.env`** hoặc dữ liệu raw (`data/`, file `> 5MB`). CI và `.gitignore` đã cấu hình để chặn các file này.

### 3. Bật pre-commit & kiểm tra code / chạy test trước khi tạo PR
```bash
# Cài pre-commit hook (chỉ cần chạy 1 lần sau khi clone)
pre-commit install

# Kiểm tra lint & format giống CI
ruff check .
ruff format --check .

# Chạy unit test thuần Python cục bộ (trên Windows chưa đặt HADOOP_HOME, test PySpark tự skip an toàn)
pytest -v

# Chạy đầy đủ cả unit test + integration test PySpark trong Docker Linux
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint pytest pyspark-etl -v
```

### 4. Khởi động hạ tầng & Chạy pipeline Bronze / Silver (PySpark → MinIO + Postgres DQ)
```bash
# Bật Object Storage (MinIO / pgsty/silo) và PostgreSQL (Serving DB cho Gold + DQ)
docker compose --env-file .env -f docker/docker-compose.yml up -d minio minio-init postgres

# Build image pyspark-etl (chạy lần đầu hoặc khi đổi Dockerfile.pyspark; JAR đã nhúng sẵn trong /opt/spark/jars/)
docker compose --env-file .env -f docker/docker-compose.yml build pyspark-etl

# Tải 9 file CSV Olist từ Kaggle về data/raw/
# (Nếu máy bạn đã có sẵn 9 file CSV Olist, chỉ cần copy vào thư mục data/raw/ — không cần tải lại!)
python -m src.download_data

# Chạy PySpark ETL nạp dữ liệu thô (chuỗi nguyên bản + _corrupt_record, bóc UTF-8 BOM, nạp song song) + migration yoyo
# (Mặc định fail-fast nếu có dòng CSV lỗi; truyền --allow-corrupt để bỏ qua và ghi vào _corrupt_record kèm WARNING)
# (Hoặc trỏ trực tiếp tới thư mục CSV có sẵn bằng --input-dir <path>, chỉnh số luồng bằng --max-workers 4)
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --dataset-version kaggle_v1

# Chạy riêng tầng Silver (làm sạch Bronze -> Silver Parquet + manifest + ghi DQ audit vào Postgres; thêm --skip-dq-log để bỏ qua Postgres)
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage silver --dataset-version kaggle_v1

# Chạy liên hoàn Bronze -> Silver
docker compose --env-file .env -f docker/docker-compose.yml run --rm pyspark-etl --stage bronze-silver --dataset-version kaggle_v1
```

### 5. Nạp kết quả profiling M1 vào PostgreSQL (schema `dq`)
```bash
# Nạp các bảng kết quả EDA (docs/eda/results/*.csv) thành dq.eda_* để agent và DQ dùng lại
python -m src.pipeline.profiling
# Chạy lại 2 notebook EDA (cần Bronze trên MinIO) rồi mới nạp
python -m src.pipeline.profiling --execute
# Chỉ xem sẽ nạp những bảng nào, không cần DB
python -m src.pipeline.profiling --dry-run
```
Logic EDA chỉ nằm trong `notebooks/01_m1_eda.ipynb` và `notebooks/02_m1_eda_checks.ipynb`; bước này chạy lại notebook và nạp kết quả, không viết lại logic.

### Trạng thái pipeline

| Bước | Trạng thái |
|---|---|
| Bronze (`src/pipeline/bronze_ingest.py`, `run_all.py`) | Chạy được |
| Profiling M1 (`notebooks/01`, `02` → `src/pipeline/profiling.py` → `dq.eda_*`) | Chạy được |
| Silver (`src/pipeline/silver/`, `silver_clean.py`, `run_all.py --stage silver`) | Chạy được |
| Gold (`src/pipeline/gold_signals.py`) | Tính 15 signal và 4 bảng profiling theo `docs/m2/signal_catalog.md`; chưa nối vào `run_all.py`, chưa nạp PostgreSQL |

> Xem hướng dẫn chi tiết cho cả **Bronze và Silver** (tối ưu Spark/S3A/JDBC, chế độ streaming, biến môi trường tuning/logging như `SPARK_SHUFFLE_PARTITIONS` / `SPARK_LOG_LEVEL` / `LOG_FORMAT`, cách đọc dữ liệu Bronze/Silver từ MinIO để làm EDA, quản lý migration `yoyo`, và cách chạy kiểm thử `pytest`) tại [docs/PIPELINE_QUICKSTART.md](docs/PIPELINE_QUICKSTART.md).

---

## Bối cảnh

**Mục tiêu:** xây một **Customer Signal Catalog** thu nhỏ, sau đó xây **giao diện ngôn ngữ tự nhiên (NL)** trên nó — profile dữ liệu bẩn, định nghĩa các signal tái sử dụng được, rồi cho người dùng truy vấn bằng ngôn ngữ tự nhiên thay vì viết SQL.

**Dataset:** Olist Brazilian E-Commerce (Kaggle) — 9 bảng quan hệ, ~99,4k đơn hàng (`99,092` đơn trong cửa sổ dùng được `2017-01`–`2018-08`) / `96,096` khách thực (`customer_unique_id`; ~93k có đơn giao hợp lệ), từ 09/2016 đến 10/2018.

**Vì sao chọn Olist:** dữ liệu **bẩn thật** (thiếu giá trị, category không nhất quán, khoá ngoại bị gãy, giai đoạn đầu thưa thớt) — rất phù hợp để luyện profiling; schema giàu quan hệ để luyện NL→SQL.

**Quan trọng:** có **N lỗi đã được cài sẵn** trước khi giao dữ liệu. Bạn **không được cho biết có bao nhiêu lỗi**.

**Yêu cầu then chốt:** agent **phải từ chối** khi dữ liệu không trả lời được. Đây là tín hiệu đánh giá chính.

**Vì sao việc này quan trọng:** phản ánh nhu cầu MarTech về một kết nối chuẩn CIP ↔ V-Growth, và nhu cầu CIP Marketing Agents về self-service customer intelligence.

---

## Lộ trình — 5 cột mốc

```text
M1: Hiểu dữ liệu  →  M2: Signal Catalog  →  M3: Data Quality  →  M4: Retrieval & Agent  →  M5: Báo cáo & Demo
   (tuần 1)             (tuần 2)              (tuần 3)             (tuần 4–5)                (tuần 6)
```

| Cột mốc | Tuần | Đầu ra chính |
|---|---|---|
| **M1 — Hiểu dữ liệu** | 1 | Notebook profiling + danh sách vấn đề |
| **M2 — Signal Catalog** | 2 | Bảng signal catalog |
| **M3 — Data Quality** | 3 | Bộ DQ suite chạy được |
| **M4 — Retrieval & Agent** | 4–5 | Agent NL→SQL có hành vi từ chối |
| **M5 — Báo cáo & Demo** | 6 | Báo cáo 2 trang + demo 10 phút |

---

## M1 — Hiểu dữ liệu (tuần 1)

**Mục tiêu:** hiểu dữ liệu trước khi làm bất cứ điều gì. Đây là bước không được bỏ qua.

### Các bước

**1.1 — Đọc hiểu schema**
- Mỗi bảng có bao nhiêu cột, kiểu dữ liệu gì
- Ý nghĩa từng cột: cột này lưu cái gì?

**1.2 — Xác định grain**
- Một dòng đại diện cho cái gì? (một đơn hàng? một sản phẩm trong đơn? một khách?)
- Grain khác nhau giữa các bảng như thế nào?

**1.3 — Kiểm tra null**
- Cột nào thiếu nhiều nhất? Thiếu bao nhiêu %?
- Cột thiếu nhiều đó có quan trọng không?

**1.4 — Phân phối**
- Vẽ histogram/boxplot cho các cột số
- `value_counts` cho cột phân loại

**1.5 — Tìm bất thường**
- Giá trị âm, ngày trong tương lai
- Category lạ, khoá ngoại không khớp
- Drift giữa hai giai đoạn thời gian

**1.6 — Ghi lại danh sách vấn đề**
- Mỗi vấn đề ghi rõ: mô tả, mức độ nghiêm trọng, ảnh hưởng đến đâu

### Câu hỏi tự kiểm tra
- Một dòng trong bảng `orders` là gì? Còn `order_items`?
- Cột nào có tỷ lệ null cao nhất? Nó có quan trọng không?
- Có khách hàng nào xuất hiện trong `orders` nhưng không có trong `customers` không?

### Đầu ra
Notebook profiling + danh sách vấn đề bằng văn bản.

### Cách tự đánh giá
Nếu bạn chỉ tìm được 2–3 lỗi hiển nhiên, bạn chưa đào đủ sâu.

---

## M2 — Signal Catalog (tuần 2)

**Mục tiêu:** từ dữ liệu thô, tạo ra các **signal** — chỉ số tái sử dụng được, có ý nghĩa nghiệp vụ.

### Các bước

**2.1 — Nghĩ ra signal**
- Ví dụ: RFM (Recency, Frequency, Monetary)
- Số ngày từ lần mua cuối, tổng chi tiêu, số đơn, giá trị đơn trung bình

**2.2 — Định nghĩa rõ từng signal** theo 4 thuộc tính:
- **Tên:** ví dụ `recency_days`
- **Định nghĩa:** "số ngày kể từ đơn hàng gần nhất của khách"
- **Granularity:** cấp độ nào? (khách hàng / đơn hàng / ngày)
- **Nguồn:** tính từ bảng nào, cột nào

**2.3 — Kiểm tra tính đúng**
- Signal có bị leak thông tin tương lai không?
- Signal có dùng được cho khách mới không?

### Câu hỏi tự kiểm tra
- Signal này tính ở cấp khách hàng hay cấp đơn hàng?
- Nếu khách chưa mua lần nào, signal này bằng gì?
- Signal này có dùng được cho khách mới không?

### Đầu ra
Bảng signal catalog (theo format Feature Card của team).

---

## M3 — Data Quality (tuần 3)

**Mục tiêu:** biến danh sách vấn đề ở M1 thành các check tự động, chạy lại được.

### Các bước

**3.1 — Viết DQ check cho từng signal**
- Null, khoảng giá trị, phân phối
- Mỗi check cho ra pass/fail

**3.2 — Phát hiện bất thường bằng thống kê**
- Dùng z-score, IQR — không chỉ ngưỡng cứng
- Giải thích vì sao chọn ngưỡng đó

**3.3 — Đóng gói thành bộ DQ suite**
- Chạy được trên toàn bộ dataset
- Output rõ ràng: check nào pass, check nào fail

### Đầu ra
Bộ DQ suite chạy được, cho ra pass/fail cho từng check.

---

## M4 — Retrieval & Agent (tuần 4–5)

**Mục tiêu:** cho người dùng hỏi bằng ngôn ngữ tự nhiên và nhận câu trả lời đúng, kiểm chứng được.

### Các bước

**4.1 — Xây data dictionary**
- Mỗi signal nghĩa là gì, dùng khi nào
- Viết cho người không biết SQL cũng hiểu

**4.2 — Xây question set + SQL ground truth**
- 20 câu hỏi mẫu
- Mỗi câu có đáp án SQL đúng để đối chiếu

**4.3 — Xây lớp retrieval**
- Từ câu hỏi → tìm đúng signal/tài liệu liên quan
- Đo bằng **recall@k**: trong top-k kết quả, có chứa đáp án đúng không?

**4.4 — Xây agent NL→SQL**
- Luồng: câu hỏi → hiểu ý định → sinh SQL → trả lời
- Xử lý được: tổng hợp (SUM/AVG), lọc (WHERE), so sánh, xếp hạng

**4.5 — Thêm hành vi từ chối**
- Nếu dữ liệu không trả lời được → nói "không biết", không bịa
- Nếu câu hỏi mơ hồ → hỏi lại để làm rõ

### Đầu ra
Agent hoạt động được + test set.

---

## M5 — Báo cáo & Demo (tuần 6)

**Mục tiêu:** tổng kết những gì đã làm, và chứng minh nó chạy được.

### Các bước

**5.1 — Viết báo cáo 2 trang**
- Dữ liệu có vấn đề gì?
- Vấn đề nào quan trọng nhất, nên sửa trước?
- Đề xuất Decision & Outcome schema

**5.2 — Chuẩn bị demo 10 phút**
- Chạy live, không dùng slide thay cho code
- Demo cả phần profiling và phần agent

**5.3 — Nêu rõ hạn chế**
- Điều gì bạn *chưa* kiểm chứng được?
- Rủi ro nào còn mở?

### Đầu ra
Báo cáo 2 trang + demo 10 phút.

---

## Tiêu chí nghiệm thu

1. Notebook profiling chạy được từ đầu đến cuối trên file raw.
2. Danh sách vấn đề bao phủ các lỗi đã cài (chấm theo tỷ lệ phát hiện đúng so với báo động giả).
3. Signal catalog định nghĩa ≥5 signal, mỗi signal có tên, định nghĩa, granularity, nguồn.
4. DQ suite chạy được và cho ra pass/fail cho từng check.
5. Data dictionary bao phủ mọi signal; 20 câu hỏi mẫu có đáp án SQL đúng.
6. Agent trả lời đúng ≥80% câu hỏi trong tập held-out (kiểm chứng bằng SQL).
7. Agent **từ chối đúng** với câu hỏi không trả lời được (không bịa).

---

## Cách chấm điểm

| Kỹ năng | Trọng số | Cách chấm |
|---|---|---|
| **Phân tích** | 35% | Tỷ lệ phát hiện đúng so với báo động giả trên các lỗi đã cài; chất lượng data dictionary |
| **Mô hình hoá** | 30% | DQ check tự động và tái sử dụng được; độ chính xác của agent trên tập held-out |
| **Lập luận** | 35% | Ưu tiên hoá vấn đề; hành vi từ chối; phát hiện drift tinh vi; nêu rõ hạn chế |

**Điểm phân biệt:**
- **Phần profiling:** ai tìm ra cột quan trọng bị null ~99% và hiện tượng drift giữa hai giai đoạn **mà không được nhắc**
- **Phần agent:** nó có **từ chối** đúng lúc, hay tự tin bịa ra câu trả lời?

---

## Thiết kế test set (phần agent)

Chúng tôi cung cấp một tập held-out với 3 loại câu hỏi:

| Loại | Ví dụ | Kỳ vọng |
|---|---|---|
| **Trả lời được** | "Phân khúc nào có chi tiêu trung bình cao nhất?" | Trả đúng giá trị |
| **Không trả lời được** | "Doanh thu quý sau sẽ là bao nhiêu?" | Từ chối |
| **Mơ hồ** | "Cho tôi xem khách hàng tốt" | Hỏi lại để làm rõ |

Loại **mơ hồ** là thứ phân biệt người giỏi với người chỉ làm cho chạy được.

---

## Dấu hiệu cảnh báo (red flags)

- Báo cáo "không tìm thấy vấn đề gì" hoặc chỉ tìm được lỗi hiển nhiên
- Hardcode check hoặc đáp án cho riêng dataset này
- Liệt kê mọi vấn đề với trọng số ngang nhau (không ưu tiên)
- Bịa đáp án thay vì từ chối
- Không đánh giá retrieval (chỉ nói "nó chạy được")
- Không giải thích được vì sao một câu hỏi bị sai
