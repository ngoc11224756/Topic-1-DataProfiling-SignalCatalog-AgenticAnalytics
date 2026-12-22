# Thiết kế EDA M1 (Spark, đọc Bronze)

Quy ước chung cho hai notebook EDA của nhóm, áp dụng trên pipeline nhánh `Long/pyspark-bronze-pipeline`.

## 1. Nguồn đọc

```text
CSV ──bronze_ingest──▶ MinIO bronze/<dataset_version>/<bảng>  (chuỗi thô + _source_file, _dataset_version, _ingested_at)
                              │
                              ▼
            01_m1_eda.ipynb: tự suy luận kiểu → kiểm tra → sổ vấn đề
                              │
                              ▼
            02_m1_eda_checks.ipynb: giả thuyết → kiểm chứng → quy tắc làm sạch ──▶ Silver (M2)
```

- EDA đọc **Bronze**, vì Bronze chưa bị làm sạch nên thấy được cả giá trị thiếu ẩn và giá trị không ép được kiểu. Silver là tầng M2, làm sạch theo kết quả EDA.
- Đọc qua cấu hình chung: `src/common/config.get_settings()`, `src/common/spark_pg.get_spark()`, `cfg.lake_uri("bronze", bảng)`. Không có MinIO thì đặt `EDA_LAKE_ROOT` trỏ tới thư mục chứa `bronze/<dataset_version>/<bảng>`.
- EDA chỉ đọc. Ép kiểu, lọc, gộp đều làm trên view trong notebook, không ghi lại lakehouse.

## 2. Hai notebook

| Notebook | Nội dung |
|---|---|
| `01_m1_eda.ipynb` | Theo bước của README: 00 Thiết lập · 01 Tổng quan (1.1) · 02 Grain và khoá (1.2) · 03 Thiếu dữ liệu (1.3) · 04 Phân phối (1.4) · 05 Bất thường: quan hệ, thời gian, drift, quy tắc Olist (1.5) · 06 Khám phá nghiệp vụ · 07 Danh sách vấn đề (1.6) · 08 Trả lời câu hỏi tự kiểm tra. Mỗi mục kết thúc bằng dòng "Nhận xét" in từ code |
| `02_m1_eda_checks.ipynb` | Với mỗi bất thường quan trọng: câu hỏi → giả thuyết → kiểm chứng bằng số liệu → kết luận → quy tắc làm sạch |

Mỗi notebook tự chứa code (không tách module), markdown ngắn 1–3 dòng mỗi ô.

## 3. Quy ước

- **Mã phân tích:** mỗi câu hỏi có mã cố định `EDA-<nhóm>-<số>` (ví dụ `EDA-TIM-02`), dùng trong tiêu đề, tên hình và sổ vấn đề.
- **Phần tổng quát và phần Olist:** mục 01–05.3 không gắn tên bảng, ngưỡng nằm trong `CFG`. Quy tắc riêng của Olist viết thành danh sách SQL, bảng thiếu thì tự bỏ qua.
- **Spark:** mọi phép tính chạy trên Spark (bật ANSI như Spark 4, ép kiểu bằng `try_cast`, múi giờ UTC). Chỉ đưa kết quả tổng hợp nhỏ về pandas; cột nhiều giá trị chỉ hiện top N.
- **Đơn vị quan sát:** gộp bảng con về mức đơn trước khi nối, tránh nhân dòng. Mã và ZIP giữ dạng chuỗi.
- **Sổ vấn đề:** mỗi phát hiện có độ nặng, nhận định (`lỗi thật` / `đặc thù tự nhiên` / `cần xác nhận`), cách xử lý, ưu tiên P0/P1/P2 và tiêu chí chất lượng (Đầy đủ, Duy nhất, Hợp lệ, Nhất quán, Độ phủ thời gian). Nguyên tắc: gắn cờ, không xoá.

## 4. Đầu ra (`docs/eda/results/`)

| File | Nội dung |
|---|---|
| `issues.csv` | Sổ vấn đề của notebook 01 (có cột ảnh hưởng `impact`); notebook 02 thêm kết luận cuối. `python scripts/build_m1_issues.py` sinh `docs/m1_issues.md` từ file này |
| `cleaning_rules.csv` | Quy tắc làm sạch từ notebook 02, giao cho Silver |
| `profile.csv`, `grain.csv`, `numeric.csv`, `categorical.csv`, `links.csv`, `fk_orphans.csv`, `coverage.csv`, `drift.csv` | Bảng tổng hợp theo chủ đề |
| `figures/<mã phân tích>_*.png` | Hình |
| `manifest.json` | `run_id`, nguồn, `dataset_version`, số dòng từng bảng, số phát hiện theo ưu tiên |

## 5. Còn để ngỏ

- Tiền đang tính bằng `double`; chuyển sang decimal nếu cần số báo cáo chính xác đến xu.
- Kết quả ghi đè mỗi lần chạy; giữ lịch sử thì đổi thư mục thành `docs/eda/<run_id>/`.
