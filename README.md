# Topic 1: Data Profiling, Signal Catalog & Agentic Analytics

Repository lưu trữ bài làm, tài liệu phân tích và mã nguồn cho **Topic 1: Data Profiling, Signal Catalog & Agentic Analytics**.

## Cấu trúc thư mục

```text
.
├── docs/           # Lưu trữ các tài liệu (báo cáo, thiết kế, phân tích,...)
├── notebooks/      # Lưu trữ các notebook EDA
├── src/            # Lưu trữ các code core
├── sample_data/    # Lưu trữ các data ví dụ
├── pyproject.toml  # Khai báo cấu hình dự án và các dependency
└── README.md       # Mô tả repository
```

## Cài đặt môi trường

Yêu cầu Python `>= 3.10`.

```bash
# Tạo và kích hoạt virtual environment
python -m venv .venv
source .venv/bin/activate

# Cài đặt các dependency chính
pip install -e .

# Hoặc cài đặt kèm các thư viện EDA và dev
pip install -e ".[eda,dev]"
```
