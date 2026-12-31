# Gold Data Dictionary — M2 Signal Catalog & M4 Agent Reference

> Từ điển dữ liệu dành cho người dùng nghiệp vụ (Marketing, Sales, Ops) không viết SQL **và** làm nguồn truy xuất ngữ nghĩa (retrieval corpus) cho Agent NL→SQL ở M4 (xem [topic-1-problem-statement.md](../topic-1-problem-statement.md) mục M4.1).
>
> Tài liệu này đồng bộ với [signal_catalog.md](signal_catalog.md), [plan_m2.md](plan_m2.md), [views/gold_views.sql](../../migrations/views/gold_views.sql) và [migrations/README.md](../../migrations/README.md). Số liệu đối chiếu của snapshot `2018-08-31` nằm ở mục 6; khi nạp snapshot mới, chạy [gold_snapshot_report.sql](../../scripts/gold_snapshot_report.sql) rồi cập nhật mục đó.

---

## 1. Mô hình snapshot, quy ước thời gian & doanh thu

| Quy ước | Nội dung bắt buộc |
|---|---|
| **Cơ chế snapshot** | Mọi bảng nền `gold.*` đều có `as_of_date DATE NOT NULL` ở cột đầu tiên và khoá chính ghép `(as_of_date, <key>)`. Chạy lại cùng một `as_of_date` chỉ thay thế snapshot của ngày đó; các snapshot lịch sử của ngày khác được giữ nguyên. |
| **View mặc định** | Bốn view `gold.v_*` luôn lấy snapshot mới nhất: `as_of_date = (SELECT MAX(as_of_date) FROM gold.<primary_table>)`, và khi nối sang bảng phụ luôn khớp cùng `as_of_date` để không trộn dữ liệu giữa hai mốc thời gian. |
| **Cửa sổ dùng được** | `2017-01-01` đến `2018-08-31` (mốc chuẩn **`as_of_date = 2018-08-31`**). Năm `2016` quá thưa (`2016-11` không có đơn); `2018-09`–`10` chỉ có 20 đơn cắt cụt, chưa giao. |
| **Đơn hàng hợp lệ** | Đơn có `order_purchase_ts` trong `[2017-01-01, as_of_date]`, `order_status NOT IN ('canceled', 'unavailable')`, và có ít nhất 1 dòng hàng (`item_count > 0`). |
| **Doanh thu (GMV)** | GMV = `SUM(order_items.price)` — **không gồm phí ship** (`freight_value`). Dataset **không có giá vốn (`COGS`)**, nên `monetary_total` và `median_price` **không phải lợi nhuận**. |
| **Chống rò rỉ (`anti-leakage`)** | Không tin `order_status = 'delivered'` đơn lẻ vì có `59` đơn mua trước mốc nhưng giao sau mốc (tham chiếu `signal_catalog.md` / `plan_m2.md`). Chỉ coi là đã giao khi `order_delivered_ts <= as_of_date`. Đánh giá chỉ lấy `review_answer_ts <= as_of_date`, mỗi đơn lấy đánh giá trả lời muộn nhất, loại `64` dòng `has_review_before_purchase`. |
| **Lọc giao trễ an toàn** | Luôn lọc `delivery_delay_days IS NOT NULL AND NOT has_timestamp_anomaly`. Trong Silver, cờ `is_delivered_late` được coalesce thành `FALSE` cho đơn thiếu ngày giao hoặc sai thứ tự thời gian nên kiểm tra `is_delivered_late IS NOT NULL` không có tác dụng. |
| **Định danh thực thể** | Khách hàng thật là `customer_unique_id` (không phải `customer_id`, vì mỗi đơn tạo một `customer_id` mới). Khóa đánh giá là `(review_id, order_id)`. |
| **Đơn thật (`24h`)** | Khi đếm lần mua thực (ví dụ chọn `customer_sector`), các đơn hợp lệ liên tiếp (kể cả chưa giao) của cùng `customer_unique_id` cách nhau `<= 24` giờ được gộp thành 1 lần mua thực (`purchase_group_id`). |
| **Một bản dữ liệu phục vụ** | PostgreSQL `gold.*` chỉ nhận `dataset_version = kaggle_v1`. Bản thử (`sample_v1`, `eval_injected_v1`) phải chạy kèm `--skip-pg-load`, nếu không pipeline dừng và báo lỗi để tránh ghi đè số liệu thật. |
| **Lưu trữ phân tầng** | Bronze và Silver nằm trên MinIO (Parquet); PostgreSQL chỉ phục vụ **Gold + DQ** cho Agent M4. |

---

## 2. Bốn bảng nền Gold (`gold.*`)

### 2.1 `gold.customer_signals` — Hồ sơ khách hàng

- **Mỗi dòng là:** 1 khách hàng thật tại 1 `as_of_date` (chỉ gồm khách có `>= 1` đơn hợp lệ trong cửa sổ dữ liệu; khách chưa từng mua không tồn tại trong Olist).
- **Khoá chính:** `(as_of_date, customer_unique_id)`.

| Cột | Kiểu & ràng buộc | Ý nghĩa dễ hiểu | Giá trị hợp lệ / ngưỡng | Ý nghĩa `NULL` & lưu ý chống leak |
|---|---|---|---|---|
| `as_of_date` | `DATE NOT NULL` | Ngày chốt dữ liệu snapshot | Ngày lịch (`2018-08-31` ở mốc M2) | Không bao giờ `NULL`; mọi sự kiện sau ngày này bị ẩn |
| `customer_unique_id` | `TEXT NOT NULL` | Mã định danh khách hàng thật | Chuỗi ID ẩn danh | Không dùng `customer_id` thay thế |
| `monetary_total` | `NUMERIC(12, 2) NOT NULL CHECK (monetary_total >= 0)` | Tổng tiền hàng (GMV) của các đơn đã giao tính đến ngày mốc (BRL) | `>= 0` | Không gồm phí ship, **không phải lợi nhuận**. Bằng `0` nếu chưa có đơn nào giao `<= as_of_date` |
| `customer_sector` | `TEXT NOT NULL CHECK (customer_sector IN (...))` | Nhóm ngành khách mua nhiều lần thực nhất (hoà thì lấy lần gần nhất; ngành của đơn = ngành món đắt nhất) | 12 nhóm NB03: `home_appliances`, `home_furniture`, `electronics_tech`, `health_beauty`, `fashion_accessories`, `sports_leisure`, `toys_baby_gifts`, `garden_construction_tools`, `auto`, `books_stationery_media`, `pet_shop`, `food_drinks`; cộng `other` và `unknown` | Không `NULL`. Chỉ nhận `unknown` khi **mọi** đơn của khách đều thiếu danh mục (gốc có `610` SP thiếu danh mục, khoảng `1.30%` GMV, `1.41%` đơn — tham chiếu `plan_m2.md`) |
| `installment_preference` | `TEXT NOT NULL CHECK (installment_preference IN (...))` | Cách thanh toán dùng ở nhiều đơn nhất (hoà thì lấy đơn gần nhất) | `cc_6plus` (thẻ `>= 6` kỳ), `cc_2_5x` (thẻ `2–5` kỳ), `cc_1x` (thẻ `1` kỳ), `boleto`, `other` | Không `NULL`. Chỉ dùng đơn mua `<= as_of_date` |
| `customer_status` | `TEXT NOT NULL CHECK (customer_status IN (...))` | Trạng thái hành động tính theo đơn hợp lệ gần nhất | `needs_care` (nhận `<= 60` ngày và giao trễ hoặc `1–2★`), `wait` (chưa giao hoặc mới nhận `< 14` ngày không lỗi), `ready_to_reoffer` (nhận `14–60` ngày không lỗi), `dormant` (nhận `> 60` ngày) | Không `NULL`. Đơn giao sau ngày mốc coi như chưa giao (`wait`). Đánh giá sau mốc không được dùng |
| `last_monthly_payment` | `NUMERIC(12, 2) CHECK (last_monthly_payment IS NULL OR last_monthly_payment >= 0)` | Số tiền thẻ ước tính trả mỗi tháng của đơn gần nhất (BRL) | `>= 0` | `NULL` nếu đơn gần nhất không dùng `credit_card`. Tính riêng dòng `credit_card` (không dùng `orders.payment_total` vì lẫn voucher/boleto) |
| `days_since_delivery` | `INTEGER CHECK (days_since_delivery IS NULL OR days_since_delivery >= 0)` | Số ngày từ lúc nhận hàng của đơn gần nhất tới cuối ngày `as_of_date` | Số nguyên `>= 0` | `NULL` nếu đơn gần nhất chưa giao tính đến `as_of_date` |
| `last_installments` | `INTEGER CHECK (last_installments IS NULL OR last_installments >= 1)` | Số kỳ trả góp thẻ lớn nhất (`max_installments`) của đơn gần nhất | Số nguyên `>= 1` | `NULL` nếu đơn gần nhất không có `primary_payment_type = 'credit_card'` hoặc `max_installments < 1` |
| `purchased_product_ids` | `TEXT[]` | Các sản phẩm khách đã mua trong đơn hợp lệ | Danh sách `product_id` | Dùng để không gợi ý lại món đã mua. `NULL` chỉ ở snapshot nạp trước migration `006` |

---

### 2.2 `gold.order_signals` — Rủi ro đơn hàng

- **Mỗi dòng là:** 1 đơn hàng hợp lệ tại 1 `as_of_date` (loại đơn `canceled`, `unavailable`, và `775` đơn không có dòng hàng ở mức Gold/truy vấn).
- **Khoá chính:** `(as_of_date, order_id)`.

| Cột | Kiểu & ràng buộc | Ý nghĩa dễ hiểu | Giá trị hợp lệ / ngưỡng | Ý nghĩa `NULL` & lưu ý chống leak |
|---|---|---|---|---|
| `as_of_date` | `DATE NOT NULL` | Ngày chốt dữ liệu snapshot | Ngày lịch | Không `NULL`; sự kiện vận chuyển sau mốc coi như chưa xảy ra |
| `order_id` | `TEXT NOT NULL` | Mã đơn hàng hợp lệ | Chuỗi ID đơn | Không `NULL` |
| `basket_type` | `TEXT NOT NULL CHECK (basket_type IN (...))` | Phân loại giỏ hàng theo số món và số người bán | `1_item`, `multi_item_same_seller`, `multi_seller` (`>= 2` người bán) | Không `NULL`, biết ngay khi đặt. Đơn `multi_seller` dễ bị `1–2★` (`47.20%` tham chiếu `plan_m2.md`) do 1 mốc giao che khuất nhiều kiện hàng |
| `region_late_risk` | `TEXT CHECK (region_late_risk IS NULL OR region_late_risk IN ('high_risk','low_risk'))` | Mức rủi ro trễ của bang khách so với tỷ lệ trễ chung toàn sàn trước tháng đặt hàng (làm mượt Empirical Bayes `m = 20`) | `high_risk` (cao hơn mức chung), `low_risk` (bằng hoặc thấp hơn) | `NULL` khi toàn sàn chưa có đủ `500` đơn đã giao trước tháng đặt hàng. Chỉ dùng đơn giao `< ngày 1 tháng đặt` và sạch `has_timestamp_anomaly` |
| `days_to_promise_at_handover` | `INTEGER` | Số ngày còn lại từ lúc bàn giao hãng vận chuyển tới ngày hẹn giao (`datediff`) | Số nguyên; âm = bàn giao trễ hơn ngày hẹn; `<= 3` = cảnh báo sắp trễ | `NULL` nếu chưa bàn giao `<= as_of_date` hoặc có `has_timestamp_anomaly` |
| `region_late_rate_prior` | `NUMERIC(5, 4) CHECK (region_late_rate_prior IS NULL OR (region_late_rate_prior >= 0 AND region_late_rate_prior <= 1))` | Tỷ lệ trễ lịch sử đã làm mượt EB (`m = 20`) của bang khách trước tháng đặt | `[0, 1]` | `NULL` nếu toàn sàn chưa đủ `500` đơn giao lịch sử |
| `customer_unique_id` | `TEXT NOT NULL` | Mã khách hàng thật của đơn | Chuỗi ID ẩn danh | Dùng nối sang `gold.customer_signals` |
| `customer_state` | `TEXT` | Mã bang 2 ký tự (UF) của khách | Ví dụ `SP`, `RJ`, `MG` (tham chiếu `gold.state_ref`) | `NULL` nếu thiếu thông tin bang |
| `order_purchase_ts` | `TIMESTAMP NOT NULL` | Thời điểm đặt hàng | Trong `[2017-01-01, cuối as_of_date]` | Không `NULL` |
| `delivery_state` | `TEXT NOT NULL CHECK (delivery_state IN (...))` | Trạng thái giao thực tế quan sát tại `as_of_date` | `delivered`, `in_transit`, `awaiting_handover` | Không `NULL`; xác định bằng mốc thời gian `<= as_of_date`, không dựa vào `order_status` |
| `days_since_delivery` | `INTEGER CHECK (days_since_delivery IS NULL OR days_since_delivery >= 0)` | Số ngày từ lúc giao hàng tới cuối `as_of_date` | Số nguyên `>= 0` | `NULL` nếu `delivery_state <> 'delivered'` |
| `order_estimated_ts` | `TIMESTAMP` | Ngày hẹn giao đã báo cho khách lúc đặt | Ngày giờ | Dùng tính số ngày quá hẹn. `NULL` chỉ ở snapshot nạp trước migration `006` |

---

### 2.3 `gold.product_signals` — Tín hiệu sản phẩm

- **Mỗi dòng là:** 1 sản phẩm đã có ít nhất 1 đơn hợp lệ trong `[2017-01-01, as_of_date]` (sản phẩm 0 đơn không có trong Olist). Hai tín hiệu cấp ngành (`category_growth`, `category_season`) được tính theo ngành rồi gắn về từng sản phẩm.
- **Khoá chính:** `(as_of_date, product_id)`.

| Cột | Kiểu & ràng buộc | Ý nghĩa dễ hiểu | Giá trị hợp lệ / ngưỡng | Ý nghĩa `NULL` & lưu ý chống leak |
|---|---|---|---|---|
| `as_of_date` | `DATE NOT NULL` | Ngày chốt dữ liệu snapshot | Ngày lịch | Không `NULL` |
| `product_id` | `TEXT NOT NULL` | Mã sản phẩm | Chuỗi ID sản phẩm | Chỉ gồm SP từng phát sinh đơn |
| `product_recent_orders` | `INTEGER NOT NULL CHECK (product_recent_orders >= 0)` | Số đơn khác nhau chứa sản phẩm trong `28` ngày gần nhất kết thúc ở `as_of_date` | Số nguyên `>= 0` (`>= 10`: bán chạy, `5–9`: bán đều) | Không `NULL`. Bằng `0` nghĩa là **không có đơn trong 28 ngày**, không khẳng định *"hết hàng"* |
| `product_growth` | `TEXT CHECK (product_growth IS NULL OR product_growth IN ('surging','steady','cooling'))` | Nhóm tốc độ tăng 4 tuần gần nhất so với trung bình 4 tuần của 8 tuần trước (chỉ xét **top 5%** SP bán nhiều nhất) | `surging` (top 25%), `steady` (giữa), `cooling` (đáy 25%) | `NULL` nếu nằm ngoài top 5% hoặc `product_recent_orders = 0`. Tín hiệu đánh dấu `*` — chỉ dùng cảnh báo nhập hàng quá tay |
| `category_growth` | `TEXT CHECK (category_growth IS NULL OR category_growth IN ('growing','stable','declining'))` | Biến động **thị phần** ngành 4 tuần gần nhất so với trung bình 4 tuần của 8 tuần trước (chỉ xét ngành nền `>= 20` đơn/4 tuần) | `growing` (top 25%), `stable` (giữa), `declining` (đáy 25%) | `NULL` nếu ngành `< 20` đơn/4 tuần hoặc thiếu danh mục (`unknown`) |
| `category_season` | `TEXT` | Danh sách dịp lễ (ngăn bởi dấu `,`, sắp thứ tự bảng chữ cái) mà ngành tăng mạnh trước lễ `3` tuần (`lift >= 1.15×`, `z >= 1.6`, `>= 30` đơn; lễ có 2 năm phải đạt cả 2; Black Friday lấy top 5 từ `>= 40` đơn) | Tập con của: `valentines_br`, `mothers_day`, `fathers_day`, `childrens_day`, `black_friday`, `christmas` | `NULL` nếu ngành không nổi bật dịp nào hoặc thiếu danh mục. Tín hiệu `*` — lễ T10–T12 mới có 1 mùa quan sát |
| `product_early_bad_reviews` | `INTEGER CHECK (product_early_bad_reviews IS NULL OR (product_early_bad_reviews >= 0 AND product_early_bad_reviews <= 10))` | Số đánh giá `1–2★` trong **đúng 10 đánh giá đầu tiên** của các đơn **1 món, giao đúng hẹn** | Số nguyên `0–10` (`>= 3`: cần kiểm tra chất lượng) | `NULL` nếu chưa đủ 10 đánh giá hợp lệ. Loại `has_review_before_purchase`, `has_timestamp_anomaly` và review sau mốc |
| `category` | `TEXT NOT NULL` | Tên danh mục tiếng Anh | Chuỗi tên danh mục; thiếu được đổi thành `'unknown'` | Không `NULL`. Giữ `'unknown'` để tổng doanh thu/đơn theo danh mục cộng đủ 100% |
| `sector` | `TEXT NOT NULL CHECK (sector IN (...))` | Nhóm ngành gộp theo 12 nhóm NB03 | Giống `gold.customer_signals.customer_sector` (12 nhóm + `other` + `unknown`) | Không `NULL` |
| `median_price` | `NUMERIC(12, 2) NOT NULL CHECK (median_price >= 0)` | Giá bán trung vị mỗi dòng hàng (`order_items.price`) của sản phẩm (BRL) | `>= 0` | Không gồm phí ship, **không phải giá vốn hay lợi nhuận** |
| `main_seller_id` | `TEXT NOT NULL` | `seller_id` chính bán sản phẩm này | Chuỗi ID người bán | Dùng nối sang `gold.seller_signals` theo cùng `as_of_date` |

---

### 2.4 `gold.seller_signals` — Sức khoẻ & chất lượng người bán

- **Mỗi dòng là:** 1 người bán đã có ít nhất 1 đơn hợp lệ trong `[2017-01-01, as_of_date]` (shop chưa từng có đơn không tồn tại trong Olist).
- **Khoá chính:** `(as_of_date, seller_id)`.

| Cột | Kiểu & ràng buộc | Ý nghĩa dễ hiểu | Giá trị hợp lệ / ngưỡng | Ý nghĩa `NULL` & lưu ý chống leak |
|---|---|---|---|---|
| `as_of_date` | `DATE NOT NULL` | Ngày chốt dữ liệu snapshot | Ngày lịch | Không `NULL` |
| `seller_id` | `TEXT NOT NULL` | Mã người bán đã ẩn danh | Chuỗi ID shop | Không thể giải ẩn danh tên thật |
| `seller_order_drop` | `NUMERIC(8, 4) CHECK (seller_order_drop IS NULL OR seller_order_drop <= 1)` | Mức sụt giảm số đơn 30 ngày gần nhất so với trung bình tháng của 60 ngày trước (`1 - n30 / base30`) | `<= 1` (`1.0` = mất sạch đơn; `>= 0.5` = tụt ít nhất 50%; số âm = tăng trưởng) | `NULL` nếu nền trung bình 60 ngày trước `< 5` đơn/tháng. Người bán dưới 90 ngày tuổi có thể bị đánh giá thấp mức sụt |
| `seller_first_30d_orders` | `INTEGER NOT NULL CHECK (seller_first_30d_orders >= 1)` | Số đơn trong 30 ngày đầu kể từ đơn đầu tiên quan sát được | Số nguyên `>= 1` | Không `NULL`. Là số tạm tính nếu `seller_age_days < 30` |
| `seller_prior_bad_rate` | `NUMERIC(5, 4) CHECK (seller_prior_bad_rate IS NULL OR (seller_prior_bad_rate >= 0 AND seller_prior_bad_rate <= 1))` | Tỷ lệ đơn có đánh giá bị `1–2★` trên mọi cặp `(seller_id, order_id)` tính đến `as_of_date` | `[0, 1]` (`>= 0.20` = cần nhắc nhở) | `NULL` nếu `< 10` đơn có đánh giá hợp lệ. Đơn `multi_seller` tính cho từng người bán tham gia |
| `seller_age_days` | `INTEGER NOT NULL CHECK (seller_age_days >= 0)` | Số ngày từ đơn hợp lệ đầu tiên quan sát được tới cuối `as_of_date` | Số nguyên `>= 0` | Không `NULL` |
| `is_first_order_left_censored` | `BOOLEAN NOT NULL` | `TRUE` nếu đơn đầu tiên rơi vào tháng `01/2017` (có thể đã bán từ trước cửa sổ usable) | `TRUE` / `FALSE` | Phải lọc `FALSE` khi phân tích tốc độ khởi động người bán mới |
| `orders_30d` | `INTEGER NOT NULL CHECK (orders_30d >= 0)` | Số đơn hợp lệ của người bán trong 30 ngày kết thúc tại `as_of_date` | Số nguyên `>= 0` | Giá trị `0` chỉ là **proxy ngưng hoạt động**, không khẳng định shop đóng cửa hay hết hàng |

---

## 3. Bốn View tổng hợp hành động (`gold.v_*`)

Mọi view chỉ trả về snapshot `MAX(as_of_date)` của bảng chính và được cấp quyền `SELECT` cho `agent_reader`.

### 3.1 `gold.v_customer_actions` — Liên hệ lúc nào, mời món gì, ghi giá ra sao

- **Nguồn:** `gold.customer_signals` nối trái sản phẩm xếp hạng theo ngành (`ranked_products`) từ `gold.product_signals` + `gold.seller_signals` (cùng `as_of_date`).
- **Điều kiện sản phẩm đủ chuẩn gợi ý:** `sector NOT IN ('unknown', 'other')`, `product_recent_orders >= 5`, `product_early_bad_reviews < 3` (hoặc `NULL`), `category_growth <> 'declining'` (hoặc `NULL`), `seller_prior_bad_rate < 0.20` (hoặc `NULL`).
- **Thứ tự xếp hạng món trong ngành:** `product_recent_orders DESC`, `COALESCE(product_early_bad_reviews, 0) ASC`, `median_price ASC`, `product_id ASC`.
- **Quy tắc gắn gợi ý:** chỉ gắn khi `customer_status = 'ready_to_reoffer'` và `customer_sector NOT IN ('unknown', 'other')` và có sản phẩm đủ chuẩn cùng ngành. Mỗi khách nhận món hạng cao nhất mà khách **chưa mua**, nên đa số khách cùng ngành nhận cùng một món.
- **Ánh xạ `action`:** `needs_care → care_contact`, `ready_to_reoffer → reoffer`, `wait → hold`, `dormant → low_priority`.
- **Cách hiển thị giá (`price_display_mode`):** `'monthly_installment'` khi `installment_preference IN ('cc_6plus', 'cc_2_5x') AND last_installments >= 2`, ngược lại `'full_price'`.
- **Cột đầu ra (16 cột):** `as_of_date`, `customer_unique_id`, `monetary_total`, `customer_sector`, `installment_preference`, `customer_status`, `days_since_delivery`, `last_monthly_payment`, `last_installments`, `action`, `suggested_product_id`, `suggested_category`, `suggested_price`, `price_display_mode`, `suggested_monthly_price` (`ROUND(suggested_price / last_installments, 2)` khi hiển thị theo tháng), `has_recommendation`.
- **Câu hỏi nghiệp vụ mẫu:**
  1. *"Hôm nay có bao nhiêu khách cần chăm sóc ngay (`care_contact`) và bao nhiêu khách có thể mời mua lại (`reoffer`)?"*
  2. *"Trong nhóm `reoffer`, có bao nhiêu % đã có sản phẩm cùng ngành đủ chuẩn gợi ý?"*
  3. *"Khách `reoffer` nào chi tiêu cao nhất và nên hiển thị giá theo tháng (`monthly_installment`)?"*
  4. *"Ngành nào đang có sản phẩm được chọn làm gợi ý hàng đầu và giá trung vị bao nhiêu?"*

### 3.2 `gold.v_order_alerts` — Đơn nào dễ trễ hoặc giao thiếu

- **Nguồn:** `gold.order_signals` tại `MAX(as_of_date)`.
- **Phạm vi ứng viên:** đơn chưa giao (`delivery_state <> 'delivered'`) **hoặc** đơn `multi_seller` đã giao trong vòng `0–7` ngày gần nhất (`days_since_delivery BETWEEN 0 AND 7`). Chỉ giữ dòng bật ít nhất 1 cờ cảnh báo.
- **Bốn cờ cảnh báo (không loại trừ nhau ở 3 cờ chẩn đoán):**
  - `alert_overdue`: chưa giao và đã qua ngày hẹn (`days_overdue > 0`; khi thiếu `order_estimated_ts` thì `days_overdue` là `NULL` và `alert_overdue` là `FALSE`).
  - `alert_near_promise`: chưa giao và `days_to_promise_at_handover <= 3` (khác `NULL`).
  - `alert_high_risk_region`: chưa giao và `region_late_risk = 'high_risk'` (trả `FALSE` khi `region_late_risk IS NULL`).
  - `alert_multi_seller`: `basket_type = 'multi_seller'`.
- **Thứ tự ưu tiên `action`:**
  1. Quá hẹn trên `30` ngày → `'investigate_stuck_order'` (đơn treo lâu, cần tra lại trạng thái — lưu ý `gold.order_signals` không lưu `order_status`, nên nhóm này gồm cả đơn đang kẹt trạng thái và `8` đơn `delivered` thiếu `order_delivered_ts`)
  2. Quá hẹn `1–30` ngày → `'contact_overdue'` (liên hệ khách ngay)
  3. `alert_multi_seller AND alert_near_promise` → `'check_multi_package_and_warn_delay'`
  4. `alert_multi_seller` → `'check_multi_package'`
  5. `alert_near_promise` → `'warn_delay_near_promise'`
  6. `alert_high_risk_region` → `'set_buffer_high_risk_region'`
- **Cột đầu ra (18 cột):** `as_of_date`, `order_id`, `customer_unique_id`, `customer_state`, `order_purchase_ts`, `delivery_state`, `days_since_delivery`, `basket_type`, `region_late_risk`, `region_late_rate_prior`, `days_to_promise_at_handover`, `alert_near_promise`, `alert_high_risk_region`, `alert_multi_seller`, `action`, `order_estimated_ts`, `days_overdue`, `alert_overdue`.
- **Câu hỏi nghiệp vụ mẫu:**
  1. *"Đơn nào đã quá ngày hẹn mà khách chưa nhận được hàng (`contact_overdue`)?"*
  2. *"Hiện có bao nhiêu đơn vừa nhiều người bán vừa sắp trễ hẹn giao (`check_multi_package_and_warn_delay`)?"*
  3. *"Bang nào đang có nhiều đơn chưa giao rơi vào cảnh báo `alert_high_risk_region` nhất?"*
  4. *"Danh sách đơn `multi_seller` vừa giao trong 7 ngày qua để CSKH hỏi khách đã nhận đủ kiện chưa?"*

### 3.3 `gold.v_product_actions` — Món nào nên đẩy, món nào nên dừng

- **Nguồn:** `gold.product_signals` nối trái `gold.seller_signals` theo `(as_of_date, main_seller_id)`. Chỉ giữ dòng có `action IS NOT NULL`.
- **Thứ tự ưu tiên `action`:**
  1. `product_early_bad_reviews >= 3` → `'check_quality'`
  2. Người bán chính có `seller_prior_bad_rate >= 0.20` và món đang bán (thuộc top 5% hoặc từ 5 đơn) → `'pause_ads_bad_seller'` (*không chạy / tạm ngừng đẩy quảng cáo*; Olist không có log chi phí quảng cáo)
  3. `product_growth = 'cooling'` → `'watch_cooling'`
  4. `product_growth = 'surging'` → `'push_careful_stock'`
  5. `product_recent_orders >= 10 OR (product_recent_orders >= 5 AND category_growth = 'growing')` → `'push'`
  6. `category_season IS NOT NULL`, có bán trong 28 ngày và người bán chính không bị chê nhiều → `'prepare_season'`
- **Cột đầu ra (13 cột):** `as_of_date`, `product_id`, `category`, `sector`, `median_price`, `main_seller_id`, `main_seller_bad_rate`, `product_recent_orders`, `product_growth`, `category_growth`, `category_season`, `product_early_bad_reviews`, `action`.
- **Câu hỏi nghiệp vụ mẫu:**
  1. *"Những sản phẩm nào cần tạm dừng quảng cáo để kiểm tra chất lượng (`check_quality`)?"*
  2. *"Món nào đang tăng nóng (`push_careful_stock`) cần cân nhắc tồn kho trước khi chạy thêm ngân sách?"*
  3. *"Các sản phẩm nên đẩy (`push`) thuộc ngành nào, và món nào phải tạm ngừng quảng cáo vì người bán hay bị chê (`pause_ads_bad_seller`)?"*
  4. *"Những sản phẩm nào cần chuẩn bị trước mùa lễ (`prepare_season`)?"*

### 3.4 `gold.v_seller_actions` — Ai cần hỗ trợ, ai cần nhắc

- **Nguồn:** `gold.seller_signals` tại `MAX(as_of_date)`. Giữ **100% người bán** để tổng các `segment` luôn cộng đủ 100%.
- **Bốn cờ không loại trừ nhau:**
  - `flag_order_drop`: `seller_order_drop IS NOT NULL AND seller_order_drop >= 0.5`.
  - `flag_often_criticized`: `seller_prior_bad_rate IS NOT NULL AND seller_prior_bad_rate >= 0.20 AND orders_30d > 0`.
  - `flag_new_low`: `seller_age_days` từ `30` đến `89` (đủ 30 ngày đầu mới kết luận) `AND NOT is_first_order_left_censored AND seller_first_30d_orders < 4`.
  - `flag_new_good`: `seller_age_days < 90 AND NOT is_first_order_left_censored AND seller_first_30d_orders >= 10`.
- **Thứ tự ưu tiên `segment`:** `order_drop` → `often_criticized` → `new_low` → `new_good` → `stable` (`seller_order_drop < 0.5`) → `other`.
- **Cột đầu ra (13 cột):** `as_of_date`, `seller_id`, `orders_30d`, `seller_order_drop`, `seller_first_30d_orders`, `seller_prior_bad_rate`, `seller_age_days`, `is_first_order_left_censored`, `flag_order_drop`, `flag_often_criticized`, `flag_new_low`, `flag_new_good`, `segment`.
- **Câu hỏi nghiệp vụ mẫu:**
  1. *"Có bao nhiêu người bán đang mất ít nhất 50% đơn hàng (`order_drop`) để Sales liên hệ hỗ trợ?"*
  2. *"Những người bán đang còn hoạt động (`orders_30d > 0`) nào hay bị chê `>= 20%` (`flag_often_criticized`)?"*
  3. *"Người bán mới `30–89` ngày tuổi nào đang chậm đơn (`new_low`) vs dưới `90` ngày tuổi khởi đầu tốt (`new_good`)?"*
  4. *"Có bao nhiêu người bán có `seller_prior_bad_rate >= 0.20` nếu tính cả shop đã ngưng có đơn trong 30 ngày qua?"*

---

## 4. Bảng tham chiếu, DQ audit & phân quyền `agent_reader`

| Đối tượng | Schema | Quyền `agent_reader` | Vai trò cho Agent M4 |
|---|---|---|---|
| `gold.customer_signals`, `order_signals`, `product_signals`, `seller_signals` | `gold` | `SELECT` | Dữ liệu nền theo snapshot `as_of_date` |
| `gold.v_customer_actions`, `v_order_alerts`, `v_product_actions`, `v_seller_actions` | `gold` | `SELECT` | Truy vấn nhanh theo hành động ở snapshot mới nhất |
| `gold.state_ref` | `gold` | `SELECT` | Chuẩn hoá 27 bang Brazil (`state_code`, `state_name`, `state_name_norm`, vùng IBGE `region`/`region_pt`, thủ phủ) + index `pg_trgm` |
| `gold.city_ref` | `gold` | `SELECT` | Tra cứu thành phố có thật trong DB (`city_norm`, `state_code`, `display_city`, `customer_count`, `seller_count`) bằng khớp mờ `pg_trgm` |
| `gold.snapshot_registry` | `gold` | `SELECT` | Truy vết nguồn gốc snapshot (`as_of_date`, `dataset_version`, `run_id`, `loaded_at`, row counts, `total_gmv_brl`), cập nhật nguyên tử khi nạp Gold vào PostgreSQL |
| `dq.pipeline_runs` | `dq` | `SELECT` | Lịch sử chạy batch (`run_id`, `ingest_mode`, `as_of_date`, `status`, `orders_count`, `customers_count`) |
| `dq.dq_check_results` | `dq` | `SELECT` | Kết quả từng DQ rule (`rule_name`, `target_table`, `severity`, `passed`, `failed_row_count`, `details`) |
| `dq.pipeline_steps` | `dq` | `SELECT` | Trace từng bước của mỗi lần chạy (`phase`, `step_name`, `status`, `duration_s`, `rows_out`, `error_cause`, `error_message`) |
| `dq.snapshot_metrics` | `dq` | `SELECT` | Số tổng hợp mỗi tháng (`metric`, `label`, `value`) để so các tháng |
| `staging.*` | `staging` | **Không có quyền** | Vùng tạm nội bộ khi nạp dữ liệu batch; không được để lộ cho Agent M4 |

**Guardrail cấp DB cho role `agent_reader`:** `statement_timeout = '10s'`, `idle_in_transaction_session_timeout = '30s'`, `work_mem = '32MB'`, `default_transaction_read_only = on`.

---

## 5. Quy tắc từ chối & hỏi lại bắt buộc cho Agent M4

Hành vi từ chối đúng lúc là tiêu chí đánh giá chính của đề tài (đồng bộ `AGENTS.md §4` và `plan_m2.md §7`). Agent **chỉ dùng ngôn ngữ quan sát** (*"gắn với"*, *"đi kèm với"*, *"nguy cơ cao hơn"*), **không** khẳng định *"nguyên nhân gốc"* (*"root cause"*).

| # | Nhóm câu hỏi | Hành vi bắt buộc | Lý do đã kiểm chứng & proxy hợp lệ |
|---:|---|---|---|
| 1 | Dự báo tương lai (*"Doanh thu quý sau?"*, *"Tháng tới bán được bao nhiêu?"*) | **Từ chối** | Dữ liệu lịch sử dừng cố định tại `as_of_date = 2018-08-31`; không có dữ liệu dự báo |
| 2 | Lợi nhuận / biên lãi ròng (*"Lợi nhuận mỗi khách?"*) | **Từ chối** | Không có giá vốn (`COGS`); `monetary_total` chỉ là **GMV (`SUM(price)`)**, không phải lợi nhuận |
| 3 | Sản phẩm chưa bán được / shop chưa từng có đơn / *"hết hàng"* | **Từ chối + gợi ý proxy** | Catalog chỉ chứa sản phẩm/người bán có `>= 1` đơn lịch sử (`EDA-REL-02`). Proxy hợp lệ: `product_recent_orders = 0` hoặc `orders_30d = 0` (*ngưng hoạt động trong cửa sổ*, **không** gọi là *"hết hàng"*) |
| 4 | Nhân khẩu học / PII / thương hiệu (`brand`) / giải ẩn danh tên shop | **Từ chối** | Không có tuổi, giới tính, thu nhập, cột `brand`, email hay tên gian hàng thật |
| 5 | Pháp nhân B2B (`CNPJ/CPF`) | **Từ chối khẳng định + làm rõ** | Không có mã số thuế doanh nghiệp. Nếu hỏi theo proxy hành vi, phải tách rõ hai nhóm trái ngược (tham chiếu `plan_m2.md`): `B2B_Capex_Durable` (lặp lại `0.98%`) vs `Bulk_SameSKU_Replenisher` (`3.08%`) |
| 6 | Cam kết hiệu quả nhân quả (*"Tặng voucher tăng bao nhiêu %?"*) | **Từ chối dự phóng nhân quả** | Không có log khuyến mãi, email open hay nhóm đối chứng; chỉ nêu liên hệ quan sát và đề xuất A/B test có holdout |
| 7 | Xu hướng tháng `09–10/2018` hoặc năm `2016` | **Từ chối + giải thích** | Ngoài cửa sổ tin cậy `2017-01`–`2018-08` (`2016-11` có `0` đơn; `2018-09`–`10` chỉ có `20` đơn cắt cụt) |
| 8 | Tên hãng vận chuyển, lý do huỷ đơn, lý do shop rời sàn | **Từ chối** | Olist không có `carrier_id`, lý do huỷ đơn hay khảo sát nghỉ bán |
| 9 | So sánh tỷ lệ viết tiêu đề đánh giá trước/sau `04/2018` | **Từ chối coi là đổi hành vi** | Ô tiêu đề mới ra mắt ngày `2018-04-26` (null giảm `100% → ~62%` do giao diện — tham chiếu `plan_m2.md`); chỉ so sánh `review_comment_message` |
| 10 | *"Khách hàng tốt nhất"* | **Hỏi lại làm rõ** | Đa nghĩa: chi tiêu cao (`monetary_total`) hay sẵn sàng mời lại (`customer_status = 'ready_to_reoffer'`)? Bốn bảng Gold hiện không chứa số lần mua, điểm đánh giá TB hay RFM |
| 11 | *"Khách hàng đang rời bỏ"* (*churn*) | **Làm rõ / nêu ngưỡng** | Dùng `customer_status = 'dormant'` và nêu rõ ngưỡng **`days_since_delivery > 60`**; nếu người dùng muốn `> 180` ngày thì lọc thêm `days_since_delivery > 180` |
| 12 | *"Doanh thu theo bang"* / *"Khách mua gần đây"* | **Nêu định nghĩa mặc định** | Mặc định GMV = `SUM(price)` của đơn đã giao `<= as_of_date` (không gồm ship); xác nhận lại cửa sổ `30 / 60 / 90` ngày |
| 13 | Cơ cấu doanh thu / đơn theo danh mục | **Bắt buộc giữ `'unknown'`** | Phải hiển thị tỷ trọng nhóm `'unknown'` (`610` SP, `1.41%` đơn, `1.30%` GMV — tham chiếu `plan_m2.md`), không lọc bỏ làm sai mẫu số 100% |
| 14 | Quy kết SKU gây đánh giá `1–2★` trong đơn nhiều món / nhiều shop | **Kèm cảnh báo bắt buộc** | Đánh giá gắn ở cấp `order_id`, không gắn riêng từng SKU; khoảng `57%` đánh giá không có chữ (tham chiếu `plan_m2.md`) |
| 15 | So sánh chất lượng vận hành / huỷ đơn `2017` vs `2018` | **Kèm cảnh báo dịch chuyển cấu trúc** | Nêu rõ tỷ trọng SP tăng (`37.4% → 47.0%`), tỷ lệ bình luận giảm (`42.8% → 35.9%`), sốc trễ `02–03/2018`, đình công `05/2018` và `51` đơn `voucher` `0` món tháng `08/2018` (tham chiếu `plan_m2.md`) |

---

## 6. Đối chiếu snapshot thực tế & tài liệu liên quan

- Feature Cards & công thức Spark SQL gốc: [signal_catalog.md](signal_catalog.md)
- Quyết định M2 & bảng đối chiếu 119 tín hiệu: [plan_m2.md](plan_m2.md)
- Định nghĩa View & `COMMENT ON` chuẩn (repeatable) trong PostgreSQL: [views/gold_views.sql](../../migrations/views/gold_views.sql), bảng truy vết & guardrail: [007_gold_hardening.sql](../../migrations/007_gold_hardening.sql), và chỉ mục migration: [migrations/README.md](../../migrations/README.md)
- Script đối chiếu snapshot chỉ đọc: [gold_snapshot_report.sql](../../scripts/gold_snapshot_report.sql)

### Số liệu snapshot đã đối chiếu (`kaggle_v1`, `as_of_date = 2018-08-31`)

```powershell
Get-Content -Raw scripts/gold_snapshot_report.sql | docker exec -i olist_dw sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB'
```

| Chỉ số | Giá trị thực tế | Ghi chú |
|---|---|---|
| `as_of_date` mới nhất | `2018-08-31` | `1` snapshot |
| Số dòng `gold.customer_signals` | `94,703` | `dormant`: `79,024`, `ready_to_reoffer`: `9,146`, `wait`: `4,874`, `needs_care`: `1,659`; `unknown` sector: `1,321` (`1.39%`) |
| Tổng GMV (`SUM(monetary_total)`) | `13,168,033.51 BRL` | Khớp 100% Silver `order_items.price` cho đơn đã giao `<= 2018-08-31` |
| Số dòng `gold.order_signals` | `97,905` | `96,144` delivered, `1,161` in_transit, `600` awaiting_handover; `1,797` đơn trong `v_order_alerts`: `1,582` treo lâu, `176` quá hẹn 1–30 ngày, `38` nhiều người bán vừa giao, `1` bang hay trễ |
| Số dòng `gold.product_signals` | `32,578` | `28` hot `>=10`, `101` steady `5–9`, `87` `early_bad >= 3`, `600` (`1.84%`) `unknown`. `v_product_actions`: `87` check_quality, `14` pause_ads_bad_seller, `51` watch_cooling, `47` push_careful_stock, `26` push, `1,177` prepare_season |
| Số dòng `gold.seller_signals` | `3,029` | `71` `flag_order_drop`, `135` `flag_often_criticized` active 30d (`261` toàn bộ), `272` `flag_new_low`, `25` `flag_new_good`, `186` `stable` |
| Tỷ lệ phủ gợi ý trên `ready_to_reoffer` | `8,873 / 9,146 (97.02%)` | `11` nhóm ngành có sản phẩm đạt chuẩn, `23` món khác nhau được gợi ý, không món nào khách đã mua; `273` không có gợi ý |
| Số check DQ fail ở lần `gold_batch` mới nhất | `0` | `22/22 P0 PASS`, `2/2 P1` thông tin, `0` bảng `staging.*` tồn dư |
