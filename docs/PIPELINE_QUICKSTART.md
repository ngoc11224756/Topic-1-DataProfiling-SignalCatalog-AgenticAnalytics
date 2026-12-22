# PySpark + PostgreSQL Pipeline Quickstart (For Team & EDA)

## 1. Prerequisites
- Docker Desktop
- Python `>= 3.10` (for local notebooks / EDA)

## 2. Start PostgreSQL & Apply Migrations (`yoyo`)
```powershell
Copy-Item .env.example .env
docker compose -f docker/docker-compose.yml up -d postgres
```

Apply schema migrations with **yoyo** (either via Python module or `yoyo` CLI):
```powershell
python -m src.common.db
# or directly with yoyo CLI:
# yoyo apply --database postgresql+psycopg://olist_admin:olist_dev_password@localhost:5432/olist_analytics migrations
```

## 3. Download Olist CSVs & Run PySpark ETL
```powershell
python -m src.download_data

# Run PySpark Bronze -> Silver -> Gold + DQ inside Docker (works identically on Windows & macOS):
docker compose -f docker/docker-compose.yml run --rm pyspark-etl --as-of 2018-08-31

# Or run a streaming micro-batch ingestion into raw.orders:
docker compose -f docker/docker-compose.yml run --rm pyspark-etl --mode stream --stream-table orders --landing-dir data/lake/landing/orders
```

## 4. Connect for EDA (Teammates)
Use the read-only account (`agent_reader` / `agent_readonly_pw`) or admin account on `localhost:5432`, database `olist_analytics`:

### From Python (`pandas` + `sqlalchemy`)
```python
import pandas as pd
from sqlalchemy import create_engine

engine = create_engine("postgresql+psycopg://agent_reader:agent_readonly_pw@localhost:5432/olist_analytics")

# Raw dirty tables (for M1 EDA)
orders_raw = pd.read_sql("SELECT * FROM raw.orders LIMIT 1000", engine)

# Clean + flagged tables (for M2/M3)
orders_clean = pd.read_sql("SELECT * FROM silver.clean_orders WHERE is_valid_delivered_as_of", engine)

# Customer Signals (for M2/M4/M5)
signals = pd.read_sql("SELECT * FROM gold.customer_signals", engine)
```
