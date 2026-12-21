# Sổ tay Ghi chú Nhanh (Cheat Sheet)

Tài liệu tóm tắt cực gọn để mở xem lại nhanh khi quên cấu trúc file hoặc logic dữ liệu Olist.

---

## 1. File nào nằm ở đâu? (Bản đồ Repo)

| Bạn cần xem gì? | Mở file này |
|---|---|
| Kế hoạch & checklist đầu việc 6 tuần | [docs/PLANNING.md](PLANNING.md) |
| Sơ đồ trực quan (Lộ trình 6 tuần, Dependency 3 tuần đầu, Luồng Agent) | [docs/PLANNING_DIAGRAM.md](PLANNING_DIAGRAM.md) |
| Kết quả Profiling M1, ERD 9 bảng & Issue Log ưu tiên `P0/P1/P2` | [docs/m1_issues_log.md](m1_issues_log.md) |
| Data Handling Policy & bảng 10 Customer Signals (M2 Feature Cards) | [docs/m2_signal_catalog.md](m2_signal_catalog.md) |
| Notebook chạy Profiling trực tiếp trên 9 file CSV raw | [notebooks/01_data_profiling.ipynb](../notebooks/01_data_profiling.ipynb) |
| Script tạo Clean Layer (DuckDB/Parquet) & tính 10 Signals (M2) | [src/signals/build_signals.py](../src/signals/build_signals.py) |
| Script tải 9 file CSV Olist từ Kaggle về `data/raw/` & `sample_data/` | [src/download_data.py](../src/download_data.py) |
| Khai báo thư viện Python | [pyproject.toml](../pyproject.toml) |

---

## 2. Ghi chú nhanh về Dữ liệu Olist (Dễ quên nhất)

### A. Tại sao `customers` ↔ `orders` là `1:1` (không phải `1:N`)?
- Mỗi lần đặt **1 đơn mới**, Olist sinh ra **1 `customer_id` mới** (99,441 đơn = 99,441 `customer_id` → **`1:1`**).
- **Khách hàng thật** được định danh bằng **`customer_unique_id`** (chỉ có 96,096 người).
- **Quy tắc nhớ:** Tính RFM / số đơn / chi tiêu của khách **bắt buộc `GROUP BY customer_unique_id`**. Nếu dùng `customer_id`, mọi khách sẽ có `Frequency = 1`.

### B. Tại sao `order_items` → `products` là `N:1`?
- **`olist_products` (Dimension / Danh mục):** Cuốn catalogue SKU (32,951 sản phẩm), mỗi mã `product_id` chỉ có **1 dòng duy nhất** lưu thuộc tính tĩnh (danh mục, cân nặng, kích thước).
- **`olist_order_items` (Fact / Giao dịch):** Từng món hàng bán ra trong mọi đơn (112,650 dòng). Nhiều đơn cùng mua 1 SKU → nhiều dòng `order_items` (`N`) trỏ về 1 dòng `products` (`1`).

### C. 3 Bẫy Join gây nhân đôi số liệu (Fan-out Traps)
1. **`geolocation`:** 1 mã zip có trung bình >50 dòng + 261,831 dòng trùng → **bắt buộc dedup/lấy median theo zip** trước khi join.
2. **`order_payments` vs `order_items`:** Cả 2 đều là `1:N` với `orders` → **không bao giờ join trực tiếp với nhau**; phải `GROUP BY order_id` trước.
3. **`order_reviews`:** `review_id` không duy nhất (1 review có thể gắn nhiều đơn, 1 đơn có thể có >1 review) → **aggregate về 1 dòng/`order_id`** trước khi join.

### D. Khung thời gian & Drift cần nhớ
- **Khung thời gian ổn định:** `2017-01` → `2018-08` (tránh `2016-09..12` quá thưa, tháng 11/2016 = 0 đơn; và `2018-09..10` bị cắt snapshot, 95% đơn hủy).
- **`review_comment_title`:** Null **~100% trước 04/2018**, tụt xuống ~61% sau 04/2018 (đổi UI) → không dùng để phân tích xuyên giai đoạn.

---

## 3. Giải thích nhanh 10 Customer Signals cốt lõi (`customer_signals`)

Mỗi dòng = **1 khách hàng thực** (`customer_unique_id`), chốt tại `as_of_date = 2018-08-31`:

| # | Tên Signal | Nghĩa dễ hiểu | Lưu ý Cold-start / Biên |
|---:|---|---|---|
| 1 | `recency_days` | Số ngày kể từ **đơn giao thành công gần nhất** đến `as_of_date` | Trống (`NULL`) nếu chưa có đơn giao |
| 2 | `frequency_orders` | Tổng **số đơn giao thành công** của khách | `0` nếu chưa có đơn giao |
| 3 | `monetary_total` | **Tổng chi tiêu gộp** (`tiền hàng + phí ship`, BRL) của các đơn giao thành công | `0.00` nếu chưa có đơn giao |
| 4 | `avg_order_value` | **Giá trị đơn TB (AOV)** = `monetary_total / frequency_orders` | `NULL` nếu chưa có đơn giao (tránh kéo tụt `AVG`) |
| 5 | `avg_review_score` | **Điểm đánh giá TB** (1–5 sao) từ các đơn hợp lệ | `NULL` nếu khách chưa từng review |
| 6 | `late_delivery_rate` | **Tỷ lệ đơn bị giao trễ** so với ngày dự kiến (`0.0` → `1.0`) | `NULL` nếu chưa có đơn giao hợp lệ |
| 7 | `favorite_category` | **Ngành hàng mua nhiều nhất** (tên tiếng Anh đã chuẩn hóa) | `'no_delivered_orders'` nếu chưa có đơn giao |
| 8 | `cancel_rate` | **Tỷ lệ đơn hủy / không khả dụng** trên tổng số đơn từng tạo | Tính trên mọi đơn (`total_orders_all_statuses`) |
| 9 | `customer_tenure_days` | **Thâm niên:** số ngày từ đơn đầu tiên (mọi trạng thái) đến `as_of_date` | `0` nếu vừa đặt đơn đầu tiên đúng ngày chốt |
| 10 | `rfm_segment` | **Phân khúc RFM** (7 nhóm: `Champions`, `Loyal_Repeat`, `Recent_High_Value`, `Recent_Active`, `Needs_Attention`, `At_Risk_Hibernating`, `No_Completed_Order`) | `'No_Completed_Order'` cho khách chưa có đơn giao |
