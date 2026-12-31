# Hướng dẫn truy cập Neon PostgreSQL chỉ đọc (M4 Agent & EDA)

Tài liệu này dành cho thành viên xây dựng **Agent NL→SQL (M4)** hoặc cần truy vấn SQL / EDA / BI **chỉ đọc** trực tiếp trên cơ sở dữ liệu PostgreSQL managed (**Neon**, database `neondb`).

## 1. Mục đích & Phạm vi

- **Không cần cài Docker, PySpark hay MinIO** để truy vấn dữ liệu Gold và DQ trên Neon — chỉ cần Python `>= 3.10` (hoặc SQL client như `psql`, DBeaver, DataGrip, TablePlus).
- **Phân biệt 2 nhóm tài khoản (nhận thông tin đăng nhập qua kênh riêng, tuyệt đối không commit lên Git):**

| Nhóm người dùng | Tài khoản sử dụng | Quyền hạn | Cách kết nối |
|---|---|---|---|
| **Thành viên M4 / EDA / BI (mặc định)** | **`agent_reader`** | **Chỉ đọc (`SELECT`)** trên `gold.*` và `dq.*` | Kết nối trực tiếp qua Python / SQL client (theo hướng dẫn bên dưới). **Không** xin hoặc dùng mật khẩu owner (`POSTGRES_USER`). |
| **Người bảo trì ETL / migration** | Tài khoản owner (`POSTGRES_USER`) | Quyền ghi / DDL | Dùng `.env.neon` + [docker-compose.neon.yml](../../docker/docker-compose.neon.yml) (xem Bước 6 của [PIPELINE_QUICKSTART.md](../PIPELINE_QUICKSTART.md)). Bắt buộc dùng host **direct** (không `-pooler`) và điền đủ `POSTGRES_AGENT_PASSWORD` để đồng bộ mật khẩu `agent_reader`. |

---

## 2. Quyền truy cập & Guardrail cấp DB của `agent_reader`

Đã kiểm chứng trên Neon (`neondb`, `dataset_version = kaggle_v1`, `as_of_date = 2018-08-31`):

| Schema / Đối tượng | Quyền của `agent_reader` | Ghi chú |
|---|---|---|
| `gold.customer_signals`, `gold.order_signals`, `gold.product_signals`, `gold.seller_signals` | `USAGE` + `SELECT` | 4 bảng nền tầng Gold theo snapshot `(as_of_date, <key>)` |
| `gold.v_customer_actions`, `gold.v_order_alerts`, `gold.v_product_actions`, `gold.v_seller_actions` | `USAGE` + `SELECT` | 4 view hành động ở snapshot `MAX(as_of_date)` |
| `gold.state_ref`, `gold.city_ref`, `gold.snapshot_registry` | `USAGE` + `SELECT` | Bảng tham chiếu địa lý (`pg_trgm`) và truy vết snapshot |
| `dq.pipeline_runs`, `dq.dq_check_results` | `USAGE` + `SELECT` | Audit lịch sử chạy pipeline và kết quả 24 check DQ Gold |
| `staging.*` | **Không có quyền (bị chặn)** | Vùng tạm nội bộ khi nạp batch |
| Ghi / DDL (`INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`) | **Bị chặn** | Do phân quyền và `default_transaction_read_only = on` |

**4 guardrail cấp DB** được áp dụng từ [007_gold_hardening.sql](../../migrations/007_gold_hardening.sql):

- `statement_timeout = '10s'` — tự hủy truy vấn chạy quá 10 giây.
- `idle_in_transaction_session_timeout = '30s'` — đóng transaction nhàn rỗi quá 30 giây.
- `work_mem = '32MB'` — giới hạn bộ nhớ cho sort/hash mỗi bước thực thi.
- `default_transaction_read_only = on` — chặn toàn bộ thao tác ghi ở cấp session.

---

## 3. Cài đặt tối thiểu & Cấu hình `.env`

### 3.1 Cài thư viện Python

Trong [pyproject.toml](../../pyproject.toml), nhóm dependencies gốc đã bao gồm `psycopg[binary]`, `sqlalchemy`, `python-dotenv` và `pandas`:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1   # macOS/Linux: source .venv/bin/activate
pip install -e .
```

### 3.2 Tạo `.env` từ mẫu

```powershell
Copy-Item .env.example .env    # macOS/Linux: cp .env.example .env
```

> **Bảo mật:** `.gitignore` đã chặn `.env` và `.env.*` (chỉ giữ `.env.example`). Tuyệt đối không commit mật khẩu, chuỗi kết nối hoặc file `.env.neon` lên Git.

Điền tối thiểu **6 biến** sau (nhận giá trị từ người quản lý Neon qua kênh riêng):

```env
POSTGRES_HOST=<neon-host>
POSTGRES_PORT=5432
POSTGRES_DB=neondb
POSTGRES_AGENT_USER=agent_reader
POSTGRES_AGENT_PASSWORD=<mat-khau-agent_reader>
POSTGRES_SSLMODE=require
```

Với luồng chỉ đọc M4, có thể để trống `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `POSTGRES_USER` và `POSTGRES_PASSWORD`.

### 3.3 Hai lưu ý kỹ thuật quan trọng về `src/common/config.py`

1. [src/common/config.py](../../src/common/config.py) chỉ tự động nạp **`.env`**, **không** tự nạp `.env.neon` (file `.env.neon` chỉ được nạp khi chạy Docker Compose kèm [docker-compose.neon.yml](../../docker/docker-compose.neon.yml)). Nếu chạy Python trực tiếp trên máy host với tên file `.env.neon`, hãy gọi `load_dotenv(".env.neon", override=True)`.
2. Hàm `get_settings()` yêu cầu bắt buộc 4 biến: `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `POSTGRES_USER`, `POSTGRES_PASSWORD`.
   - **Khuyến nghị cho Agent M4:** kết nối trực tiếp bằng `psycopg` / `SQLAlchemy` từ các biến `POSTGRES_*` ở mục 3.2 (không cần MinIO, không cần gọi `get_settings()`).
   - **Nếu cần gọi helper nội bộ** như `get_connection()` trong [src/common/db.py](../../src/common/db.py) hoặc `LocationResolver.from_postgres()` trong [src/common/location.py](../../src/common/location.py): các hàm này mặc định đọc `POSTGRES_USER` / `POSTGRES_PASSWORD`. Thành viên chỉ đọc có thể truyền rõ `get_connection(user=cfg.postgres_agent_user, password=cfg.postgres_agent_password)` hoặc tạm đặt `POSTGRES_USER=agent_reader`, `POSTGRES_PASSWORD=<mat-khau-agent_reader>` (kèm giá trị giả cho `MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD` nếu không dùng MinIO).

---

## 4. Bốn cách kết nối sẵn dùng (copy-paste)

### Cách 1 — Python `psycopg` (khuyến nghị cho tool/script Agent M4)

```python
import os
import psycopg
from dotenv import load_dotenv

load_dotenv()

with psycopg.connect(
    host=os.environ["POSTGRES_HOST"],
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    dbname=os.getenv("POSTGRES_DB", "neondb"),
    user=os.getenv("POSTGRES_AGENT_USER", "agent_reader"),
    password=os.environ["POSTGRES_AGENT_PASSWORD"],
    sslmode=os.getenv("POSTGRES_SSLMODE", "require"),
    connect_timeout=15,
) as conn:
    with conn.cursor() as cur:
        cur.execute("SHOW default_transaction_read_only;")
        print("read_only:", cur.fetchone()[0])

        cur.execute("SHOW statement_timeout;")
        print("statement_timeout:", cur.fetchone()[0])

        cur.execute(
            """
            SELECT as_of_date, dataset_version, run_id,
                   customer_rows, order_rows, product_rows, seller_rows, total_gmv_brl
            FROM gold.snapshot_registry
            ORDER BY as_of_date DESC
            LIMIT 1;
            """
        )
        print("latest snapshot:", cur.fetchone())
```

### Cách 2 — Python `SQLAlchemy` (+ `pandas` / LangChain `SQLDatabase`)

Dùng `URL.create()` để tự động encode an toàn nếu mật khẩu chứa ký tự đặc biệt (`@`, `:`, `/`, `#`, `%`):

```python
import os
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

load_dotenv()

db_url = URL.create(
    drivername="postgresql+psycopg",
    username=os.getenv("POSTGRES_AGENT_USER", "agent_reader"),
    password=os.environ["POSTGRES_AGENT_PASSWORD"],
    host=os.environ["POSTGRES_HOST"],
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    database=os.getenv("POSTGRES_DB", "neondb"),
    query={"sslmode": os.getenv("POSTGRES_SSLMODE", "require")},
)

engine = create_engine(db_url, connect_args={"connect_timeout": 15}, pool_pre_ping=True)

df = pd.read_sql(
    "SELECT action, COUNT(*) AS cnt FROM gold.v_customer_actions GROUP BY action;", engine
)
print(df)
```

### Cách 3 — `psql` / DBeaver / DataGrip / TablePlus

Chuỗi URI kết nối mẫu (nếu mật khẩu có ký tự đặc biệt, phải URL-encode trước khi dán vào URI):

```text
postgresql://agent_reader:<POSTGRES_AGENT_PASSWORD>@<POSTGRES_HOST>:5432/neondb?sslmode=require
```

Trên giao diện DBeaver / DataGrip / TablePlus, nhập rời các trường `Host`, `Port = 5432`, `Database = neondb`, `User = agent_reader`, `Password`, và **bắt buộc chọn `SSL Mode = require`**.

### Cách 4 — Khởi tạo `LocationResolver` từ `gold.state_ref` & `gold.city_ref`

Tải dữ liệu tham chiếu địa lý trực tiếp bằng `psycopg` (không cần MinIO hay `get_settings()`):

```python
import os
import psycopg
from dotenv import load_dotenv
from src.common.location import CityRef, LocationResolver, StateRef

load_dotenv()

with psycopg.connect(
    host=os.environ["POSTGRES_HOST"],
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    dbname=os.getenv("POSTGRES_DB", "neondb"),
    user=os.getenv("POSTGRES_AGENT_USER", "agent_reader"),
    password=os.environ["POSTGRES_AGENT_PASSWORD"],
    sslmode=os.getenv("POSTGRES_SSLMODE", "require"),
    connect_timeout=15,
) as conn:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT state_code, state_name, state_name_norm, region, region_pt,
                   capital_city, capital_city_norm
            FROM gold.state_ref
            ORDER BY state_code;
            """
        )
        states = [StateRef(*row) for row in cur.fetchall()]

        cur.execute(
            """
            SELECT city_norm, state_code, display_city,
                   customer_count, seller_count, is_capital
            FROM gold.city_ref
            ORDER BY customer_count DESC, seller_count DESC, state_code ASC, city_norm ASC;
            """
        )
        cities = [CityRef(*row) for row in cur.fetchall()]

resolver = LocationResolver(cities=cities, states=states)
print(resolver.resolve("sao paulo"))
```

*(Nếu đã cấu hình đủ biến môi trường cho `get_settings()` với `POSTGRES_USER=agent_reader` và `POSTGRES_PASSWORD=<mat-khau-agent_reader>`, có thể gọi gọn `LocationResolver.from_postgres()`.)*

---

## 5. SQL kiểm tra nhanh & Baseline đối chiếu trên Neon

Chạy đoạn SQL sau để xác nhận kết nối chỉ đọc, snapshot mới nhất, số dòng 4 view hành động và trạng thái DQ gần nhất:

```sql
-- 1. Kiểm tra snapshot mới nhất
SELECT as_of_date, dataset_version, run_id, loaded_at,
       customer_rows, order_rows, product_rows, seller_rows, total_gmv_brl
FROM gold.snapshot_registry
ORDER BY as_of_date DESC
LIMIT 5;

-- 2. Đếm dòng 4 view hành động
SELECT 'v_customer_actions' AS obj, COUNT(*) AS rows FROM gold.v_customer_actions
UNION ALL SELECT 'v_order_alerts', COUNT(*) FROM gold.v_order_alerts
UNION ALL SELECT 'v_product_actions', COUNT(*) FROM gold.v_product_actions
UNION ALL SELECT 'v_seller_actions', COUNT(*) FROM gold.v_seller_actions;

-- 3. Kiểm tra kết quả DQ của lần chạy gold_batch mới nhất
WITH latest_run AS (
    SELECT run_id, status, started_at
    FROM dq.pipeline_runs
    WHERE ingest_mode = 'gold_batch'
    ORDER BY started_at DESC
    LIMIT 1
)
SELECT lr.run_id,
       lr.status,
       COUNT(*) AS total_checks,
       COUNT(*) FILTER (WHERE r.passed) AS passed_checks,
       COUNT(*) FILTER (WHERE NOT r.passed) AS failed_checks
FROM latest_run AS lr
JOIN dq.dq_check_results AS r ON r.run_id = lr.run_id
GROUP BY lr.run_id, lr.status;
```

**Baseline đã xác minh trên Neon (`kaggle_v1`, `as_of_date = 2018-08-31`, run `gold_20261230T021411Z_a2c1a0c1`):**

| Bảng / View / Chỉ số | Số dòng / Giá trị chuẩn |
|---|---:|
| `gold.customer_signals` | `94,703` (`SUM(monetary_total) = 13,168,033.51 BRL`) |
| `gold.order_signals` | `97,905` |
| `gold.product_signals` | `32,578` |
| `gold.seller_signals` | `3,029` |
| `gold.v_customer_actions` | `94,703` |
| `gold.v_order_alerts` | `1,797` |
| `gold.v_product_actions` | `1,402` |
| `gold.v_seller_actions` | `3,029` |
| `gold.city_ref` | `4,376` |
| `gold.state_ref` | `27` |
| `gold.snapshot_registry` | `1` |
| DQ `gold_batch` | `24/24 passed (0 failed)` |

*(Báo cáo đối chiếu chi tiết hơn nằm tại [scripts/gold_snapshot_report.sql](../../scripts/gold_snapshot_report.sql).)*

---

## 6. Lỗi thường gặp & Cách xử lý

| Thông báo lỗi / hiện tượng | Nguyên nhân & cách xử lý |
|---|---|
| `no pg_hba.conf entry ... no encryption` | Thiếu TLS. Thêm `POSTGRES_SSLMODE=require` vào `.env` hoặc `?sslmode=require` vào URI / cấu hình SSL Mode của SQL client. |
| `canceling statement due to statement timeout` | Truy vấn vượt ngưỡng `10s` của `agent_reader`. Tối ưu SQL: lọc `as_of_date`, ưu tiên view `gold.v_*`, tránh cross-join lớn và thêm `LIMIT`. |
| `cannot execute ... in a read-only transaction` hoặc `permission denied for schema staging` | Hành vi bảo vệ đúng của `agent_reader`. Tài khoản này chỉ có quyền `SELECT` trên `gold.*` và `dq.*`. |
| Lần kết nối đầu tiên bị chậm hoặc timeout | Neon có thể đang tự đánh thức (cold start). Đặt `connect_timeout=15` và thử lại sau 1–3 giây. |
| `Missing required environment variable 'MINIO_ROOT_USER'` | Code đang gọi `get_settings()` trong khi chưa cấu hình MinIO. Hãy kết nối trực tiếp bằng `psycopg` / `SQLAlchemy` như Cách 1–2 (không cần MinIO). |

---

## 7. Tài liệu liên quan cho Agent M4

- [gold_data_dictionary.md](../m2/gold_data_dictionary.md) — Schema 4 bảng nền, 4 view `gold.v_*`, bảng tham chiếu, phân quyền `agent_reader` và **15 quy tắc từ chối / hỏi lại bắt buộc** của Agent M4.
- [signal_catalog.md](../m2/signal_catalog.md) — Định nghĩa nghiệp vụ và công thức Spark SQL của 15 signal M2.
- [gold_dq_checks.md](../pipeline/gold_dq_checks.md) — Chi tiết 24 check DQ tầng Gold (`22 P0` + `2 P1`) và SQL kiểm tra nhanh.
- [PIPELINE_QUICKSTART.md](../PIPELINE_QUICKSTART.md) — Hướng dẫn chạy toàn bộ pipeline ETL và `docker-compose.neon.yml`.
- [migrations/README.md](../../migrations/README.md) — Chỉ mục migration và vị trí định nghĩa view `gold.v_*` mới nhất.
- [scripts/gold_snapshot_report.sql](../../scripts/gold_snapshot_report.sql) — Script SQL đối chiếu snapshot chỉ đọc.
