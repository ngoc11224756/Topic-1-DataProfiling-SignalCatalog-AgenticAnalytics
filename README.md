# Topic 1 — Data Profiling → Signal Catalog → Agentic Analytics

Dự án xây dựng **Customer Signal Catalog** và **Agent NL→SQL có cơ chế từ chối & hỏi lại làm rõ** trên bộ dữ liệu **Olist Brazilian E-Commerce** (9 bảng quan hệ, có cài sẵn $N$ lỗi dữ liệu).

## Thành viên nhóm

- Phạm Thị Hồng Ngọc
- Hoàng Minh Diệp
- Nguyễn Văn Quốc
- Trần Thanh Long

## Cấu trúc Repo

```text
PhamThiHongNgoc-Topic-1/
├── docs/               # Tài liệu phân tích, kế hoạch, Issue Log, Signal Catalog, Data Dictionary, Báo cáo
├── notebooks/          # Các notebook EDA & Data Profiling
├── src/                # Code core (xử lý signal, bộ DQ suite, lớp retrieval & agent)
├── sample_data/        # Dữ liệu ví dụ (nhỏ gọn) để minh họa schema / chạy thử
├── pyproject.toml      # Khai báo thông tin dự án và các Python dependencies
└── README.md           # Mô tả tổng quan repo & hướng dẫn chạy
```

> **Lưu ý:** Dữ liệu raw đầy đủ (9 file CSV Olist) đặt tại thư mục cục bộ `data/raw/` (được ignore bởi `.gitignore`, không push lên GitHub).

## Lộ trình 5 Cột mốc

| Cột mốc | Tuần | Đầu ra chính | Vị trí trong Repo |
|---|---|---|---|
| **M1 — Hiểu dữ liệu** | 1 | Notebook profiling + Issue Log ưu tiên hóa | `notebooks/01_data_profiling.ipynb`, `docs/m1_issues_log.md` |
| **M2 — Signal Catalog** | 2 | Bảng Signal Catalog (Feature Cards) + Data Handling Policy | `docs/m2_signal_catalog.md`, `src/signals/` |
| **M3 — Data Quality** | 3 | Bộ DQ suite chạy tự động (PASS/FAIL, z-score/IQR, drift) | `src/dq/`, `docs/m3_dq_spec.md` |
| **M4 — Retrieval & Agent** | 4–5 | Data Dictionary, 20 câu hỏi + SQL ground truth, Retrieval (`recall@k`), Agent NL→SQL | `docs/m4_data_dictionary.md`, `src/agent/` |
| **M5 — Báo cáo & Demo** | 6 | Báo cáo 2 trang (Decision & Outcome Schema) + Demo live 10 phút | `docs/m5_final_report.md` |

Xem kế hoạch & đầu mục công việc chi tiết tại [docs/PLANNING.md](docs/PLANNING.md).

## Cài đặt môi trường

```bash
# Tạo virtual environment và cài dependencies từ pyproject.toml
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```
