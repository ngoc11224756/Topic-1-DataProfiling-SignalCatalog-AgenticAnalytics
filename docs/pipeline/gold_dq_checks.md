# Tài liệu Kiểm tra Chất lượng Dữ liệu (DQ) — Tầng Gold

Tài liệu tham khảo cho **24 check DQ tự động** chạy trong hàm `evaluate_gold_dq()` tại [`src/pipeline/gold_signals.py`](../../src/pipeline/gold_signals.py). Kết quả được ghi vào bảng `dq.dq_check_results` và liên kết với `dq.pipeline_runs` qua `run_id`.

Pipeline còn kiểm tra đầu vào, từng khúc tính, gộp, lưu và so theo tháng: xem [step_trace.md](step_trace.md) và [month_change.md](../m3/month_change.md).

## Mức độ nghiêm trọng & Quy tắc fail

| Mức độ | Số lượng | Hành vi |
|---|---:|---|
| **`P0`** | 22 | Cổng kiểm tra bắt buộc (hard gate). Bất kỳ check nào fail sẽ raise `ValueError` qua `_raise_if_p0_failed()` và dừng pipeline trước khi ghi đè snapshot. |
| **`P1`** | 2 | Theo dõi thông tin (monitoring). Luôn ghi `passed = true` để các khoảng trống dữ liệu thô đã biết không làm fail pipeline; cột `failed_row_count` lưu số dòng bị ảnh hưởng. |

> Nói ngắn gọn: **"24/24 passed (0 failed)"** nghĩa là toàn bộ 4 bảng Gold đều hợp lệ về khóa chính, miền giá trị, khóa ngoại và khớp doanh thu tuyệt đối với Silver.

---

## `P0` — Kiểm tra toàn vẹn trên từng bảng

Chạy trên cả 4 bảng Gold (`gold.customer_signals`, `gold.order_signals`, `gold.product_signals`, `gold.seller_signals`).

| `rule_name` | Bảng áp dụng | Điều kiện đạt | Ý nghĩa kiểm tra |
|---|---|---|---|
| `non_empty_table` | Cả 4 bảng | `COUNT(*) > 0` | Đảm bảo bảng có dữ liệu, không bị rỗng sau khi build. |
| `null_primary_key` | Cả 4 bảng | `0` dòng | Không có giá trị `NULL` ở khóa chính `(as_of_date, <entity_key>)`. |
| `pk_unique` | Cả 4 bảng | `0` trùng lặp | Không có bản ghi trùng `<entity_key>` trong cùng một snapshot. |
| `value_range_valid` | Cả 4 bảng | `0` vi phạm | Mọi dòng đều thỏa mãn `NOT NULL` và giới hạn số (CHECK bounds) trong `_RANGE_VIOLATION_SPECS` (ví dụ không âm với tiền/tỷ lệ). |
| `enum_domain_valid` | `customer_signals`, `order_signals`, `product_signals` | `0` vi phạm | Các cột phân loại chỉ chứa giá trị hợp lệ theo `_ENUM_SPECS`: `customer_signals` (`customer_sector`, `installment_preference`, `customer_status`), `order_signals` (`basket_type`, `region_late_risk`, `delivery_state`), `product_signals` (`product_growth`, `category_growth`, `sector`). |

## `P0` — Kiểm tra chéo giữa các bảng

| `rule_name` | `target_table` | Điều kiện đạt | Ý nghĩa kiểm tra |
|---|---|---|---|
| `monetary_reconcile_silver` | `gold.customer_signals` | `gold_money == silver_money` (`diff = 0.00`) | Đối soát `SUM(customer_signals.monetary_total)` với `SUM(order_items.price)` ở Silver cho các đơn đã giao (`delivered_ts IS NOT NULL`). Đảm bảo không bị nhân đôi GMV hay mất dòng khi join. |
| `orders_customer_fk_coverage` | `gold.order_signals` | `0` dòng thiếu | Mọi `customer_unique_id` trong `order_signals` đều tồn tại trong `gold.customer_signals` (kiểm tra bằng left-anti join). |
| `products_main_seller_fk_coverage` | `gold.product_signals` | `0` dòng thiếu | Mọi `main_seller_id` trong `product_signals` đều khác `NULL` và tồn tại trong `gold.seller_signals.seller_id` (kiểm tra bằng left-anti join). |

## `P1` — Theo dõi dữ liệu thiếu đã biết (không làm fail pipeline)

| `rule_name` | `target_table` | Hành vi | Ý nghĩa kiểm tra |
|---|---|---|---|
| `unknown_sector_share` | `gold.customer_signals` | Luôn `passed = true` | Đếm số khách hàng có `customer_sector = 'unknown'` (do sản phẩm thiếu danh mục trong dữ liệu Olist gốc). |
| `unknown_category_share` | `gold.product_signals` | Luôn `passed = true` | Đếm số sản phẩm có `category = 'unknown'` (dữ liệu Olist gốc có 610 sản phẩm thiếu thông tin danh mục). |

---

## Kết quả baseline đã kiểm chứng trên Neon (`kaggle_v1`, `as_of_date = 2018-08-31`)

Lần chạy: `gold_20261230T021411Z_a2c1a0c1` — **`SUCCESS`**, **24/24 đạt (0 fail)** (`elapsed = 92.89s`).

| Bảng / Chỉ số | Kết quả |
|---|---|
| `gold.customer_signals` | `94,703` dòng |
| `gold.order_signals` | `97,905` dòng |
| `gold.product_signals` | `32,578` dòng |
| `gold.seller_signals` | `3,029` dòng |
| `gold.city_ref` / `gold.state_ref` | `4,376` / `27` dòng |
| `monetary_reconcile_silver` | `gold = 13168033.51`, `silver = 13168033.51`, `diff = 0.00` |
| `unknown_sector_share` (`P1`) | `1,321 / 94,703 (1.39%)` |
| `unknown_category_share` (`P1`) | `600 / 32,578 (1.84%)` |

## Các câu SQL kiểm tra nhanh

```sql
-- Xem các lần chạy pipeline gần nhất
SELECT run_id, dataset_version, as_of_date, status, started_at, finished_at, orders_count, customers_count
FROM dq.pipeline_runs
ORDER BY started_at DESC
LIMIT 5;

-- Lọc các check DQ bị fail của lần chạy gold_batch gần nhất (nếu có)
WITH latest_run AS (
    SELECT run_id
    FROM dq.pipeline_runs
    WHERE ingest_mode = 'gold_batch'
    ORDER BY started_at DESC
    LIMIT 1
)
SELECT r.run_id, r.rule_name, r.target_table, r.severity, r.passed, r.failed_row_count, r.details
FROM dq.dq_check_results AS r
JOIN latest_run AS lr ON lr.run_id = r.run_id
WHERE NOT r.passed
ORDER BY r.severity, r.target_table, r.rule_name;

-- Xem toàn bộ 24 check của lần chạy gold_batch gần nhất
WITH latest_run AS (
    SELECT run_id
    FROM dq.pipeline_runs
    WHERE ingest_mode = 'gold_batch'
    ORDER BY started_at DESC
    LIMIT 1
)
SELECT r.run_id, r.rule_name, r.target_table, r.severity, r.passed, r.failed_row_count, r.details
FROM dq.dq_check_results AS r
JOIN latest_run AS lr ON lr.run_id = r.run_id
ORDER BY r.target_table, r.severity, r.rule_name;
```
