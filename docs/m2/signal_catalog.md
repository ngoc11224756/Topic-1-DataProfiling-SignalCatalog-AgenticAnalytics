# Signal Catalog

Catalog gồm 15 signal thuộc 4 profiling: khách hàng, đơn hàng, sản phẩm và người bán. Mọi giá trị tính tại ngày mốc 31/08/2018. Mỗi signal có một Feature Card gồm định nghĩa, nguồn, cách xử lý khi thiếu dữ liệu và câu SQL. Lý do chọn từng signal xem [signal_selection.md](signal_selection.md). Schema PostgreSQL đầy đủ (kèm 4 view hành động `gold.v_*`, ràng buộc `CHECK`, phân quyền `agent_reader` và quy tắc từ chối cho M4) xem [gold_data_dictionary.md](gold_data_dictionary.md).

## 1. Bảng catalog

| # | Signal | Ý nghĩa | Dùng để | Granularity |
|---:|---|---|---|---|
| 1 | `monetary_total` | Tổng tiền khách đã mua | Ưu tiên khách chi nhiều | `customer_unique_id` |
| 2 | `customer_sector` | Nhóm ngành khách hay mua nhất | Gợi ý món cùng ngành | `customer_unique_id` |
| 3 | `installment_preference` | Cách trả tiền khách hay dùng | Ghi giá theo tháng hoặc giá trả một lần | `customer_unique_id` |
| 4 | `customer_status` | Khách cần chăm sóc, nên chờ hay mời lại được | Chọn lúc liên hệ | `customer_unique_id` |
| 5 | `basket_type` \* | Đơn có mấy món, của mấy người bán | Hỏi khách mua của nhiều người bán đã nhận đủ hàng chưa | `order_id` |
| 6 | `region_late_risk` \* | Bang của khách có hay bị giao trễ không | Hẹn ngày giao sát thực tế | `order_id` |
| 7 | `days_to_promise_at_handover` \* | Khi gửi hàng còn mấy ngày là tới hẹn | Báo khách khi đơn sắp trễ | `order_id` |
| 8 | `product_recent_orders` | Món bán được bao nhiêu đơn gần đây | Chọn món để quảng cáo | `product_id` |
| 9 | `product_growth` \* | Món bán chạy đang tăng hay chậm lại | Tránh nhập quá nhiều món vừa tăng vọt | `product_id` |
| 10 | `category_growth` | Ngành đang tăng hay giảm | Chọn ngành để đẩy và tìm thêm người bán | `product_id` |
| 11 | `category_season` \* | Ngành bán chạy trước dịp lễ nào | Chuẩn bị hàng trước lễ khoảng 3 tuần | `product_id` |
| 12 | `product_early_bad_reviews` \* | Số lần bị 1–2 sao trong 10 đánh giá đầu | Kiểm tra lại hàng trước khi quảng cáo | `product_id` |
| 13 | `seller_order_drop` | Người bán đang mất bao nhiêu đơn | Sales gọi hỏi người bán đang tụt đơn | `seller_id` |
| 14 | `seller_first_30d_orders` | Người bán mới có bao nhiêu đơn | Hỗ trợ người bán mới ít đơn | `seller_id` |
| 15 | `seller_prior_bad_rate` \* | Người bán hay bị chê không | Nhắc người bán, tạm ngừng quảng cáo | `seller_id` |

\* Tín hiệu còn yếu hoặc mới có ít dữ liệu, chỉ nên dùng để nhắc hoặc cảnh báo.

## 2. Quy ước chung

- **Đơn hợp lệ:** mua từ 01/01/2017 đến hết 31/08/2018, có ít nhất một món, không bị huỷ hoặc hết hàng.
- **Đã giao:** có ngày giao đến hết 31/08/2018. Không dựa vào trạng thái `delivered`, vì 59 đơn mua trước mốc nhưng giao sau mốc.
- **Giao trễ:** giao sau ngày hẹn. Không xét đơn sai thứ tự thời gian (`has_timestamp_anomaly`).
- **Đánh giá:** mỗi đơn lấy đánh giá trả lời muộn nhất tính đến ngày mốc.
- **Khách chưa mua lần nào:** không có trong dữ liệu Olist, nên agent phải từ chối thay vì trả `0`.
- **SQL:** viết cho Spark SQL trên các bảng Silver. Mốc `2018-09-01` trong câu lệnh là đầu ngày sau ngày mốc.
- **Khoá chính snapshot & cột phụ ở PostgreSQL (`gold.*`):** Mỗi bảng nền có `as_of_date DATE NOT NULL` ở cột đầu tiên và **khoá chính ghép `(as_of_date, <key>)`** (chạy lại một ngày chỉ thay thế snapshot của ngày đó, giữ nguyên lịch sử). Ngoài 15 signal, `gold_signals.py` và `migrations/004_gold_signals.sql` lưu thêm các cột phụ để nối bảng và dựng 4 view hành động mà không cần quay lại Silver:
  - `gold.customer_signals` — PK `(as_of_date, customer_unique_id)`: `last_monthly_payment`, `days_since_delivery`, **`last_installments`**, **`purchased_product_ids`**.
  - `gold.order_signals` — PK `(as_of_date, order_id)`: `region_late_rate_prior`, **`customer_unique_id`**, **`customer_state`**, **`order_purchase_ts`**, **`delivery_state`**, **`days_since_delivery`**, **`order_estimated_ts`**.
  - `gold.product_signals` — PK `(as_of_date, product_id)`: `category`, **`sector`**, **`median_price`**, **`main_seller_id`**.
  - `gold.seller_signals` — PK `(as_of_date, seller_id)`: `seller_age_days`, `is_first_order_left_censored`, **`orders_30d`**.
  Chi tiết kiểu dữ liệu, miền giá trị và ý nghĩa `NULL` của từng cột xem [gold_data_dictionary.md](gold_data_dictionary.md).

## 3. Khách hàng

Bốn signal dưới đây nằm trong bảng `gold.customer_signals`, khoá chính ghép `(as_of_date, customer_unique_id)` (mỗi dòng là một khách tại một ngày mốc). Cột phụ: `last_monthly_payment`, `days_since_delivery`, `last_installments`, `purchased_product_ids`.

### 1. `monetary_total`

| Mục | Nội dung |
|---|---|
| Tên | `monetary_total` |
| Định nghĩa | Tổng tiền hàng của các đơn đã giao, không gồm phí ship. Đây là doanh thu, không phải lợi nhuận |
| Giá trị | Số tiền BRL |
| Granularity | `customer_unique_id` |
| Nguồn (Silver) | `orders.items_price_total`, `orders.order_delivered_ts`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `0` nếu chưa có đơn nào giao |
| Đối tượng mới | Có, từ đơn đầu đã giao |
| Kiểm tra leak | Đơn giao sau ngày mốc không được tính, kể cả khi trạng thái là `delivered` |
| Vấn đề M1 liên quan | `EDA-OLI-01-003`, `EDA-OLI-04-007`, `EDA-OLI-01-009` |

```sql
SELECT customer_unique_id,
       CAST(COALESCE(SUM(CASE WHEN order_delivered_ts < TIMESTAMP '2018-09-01'
                              THEN items_price_total END), 0) AS DECIMAL(12, 2)) AS monetary_total
FROM orders
WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
  AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
GROUP BY customer_unique_id;
```

### 2. `customer_sector`

| Mục | Nội dung |
|---|---|
| Tên | `customer_sector` |
| Định nghĩa | Nhóm ngành khách mua nhiều lần nhất; nếu bằng nhau thì lấy lần gần nhất. Ngành của đơn là ngành của món đắt nhất. Chỉ chọn `unknown` khi mọi đơn đều thiếu danh mục |
| Giá trị | 12 nhóm ngành trong câu SQL, `other` hoặc `unknown` |
| Granularity | `customer_unique_id` |
| Nguồn (Silver) | `order_items.price`, `order_items.order_item_id`, `products.product_category_name_en`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `unknown` nếu mọi đơn đều thiếu danh mục |
| Đối tượng mới | Có, từ đơn đầu |
| Kiểm tra leak | Chỉ dùng đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-NUL-01-053`, `EDA-REL-01-026` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
main_item AS (  -- danh mục của món đắt nhất trong đơn
    SELECT i.order_id, max_by(p.product_category_name_en, struct(i.price, -i.order_item_id)) AS cat
    FROM order_items i LEFT JOIN products p USING (product_id)
    GROUP BY i.order_id
),
order_sector AS (
    SELECT o.customer_unique_id, o.order_id, o.order_purchase_ts AS ts,
           CASE WHEN cat IS NULL THEN 'unknown'
             WHEN cat RLIKE '^(home_appliances|small_appliances|air_conditioning|portable_kitchen)' THEN 'home_appliances'
             WHEN cat RLIKE '^(bed_bath_table|furniture|housewares|home_comfort|kitchen_dining|office_furniture|christmas_supplies|party_supplies|flowers|la_cuisine)' THEN 'home_furniture'
             WHEN cat RLIKE '^(computers|electronics|telephony|fixed_telephony|tablets|audio|consoles_games|pc_gamer|cine_photo)' THEN 'electronics_tech'
             WHEN cat RLIKE '^(health_beauty|perfumery|diapers)' THEN 'health_beauty'
             WHEN cat RLIKE '^(watches_gifts|fashion|luggage)' THEN 'fashion_accessories'
             WHEN cat RLIKE '^(sports_leisure|musical_instruments)' THEN 'sports_leisure'
             WHEN cat RLIKE '^(toys|baby|cool_stuff)' THEN 'toys_baby_gifts'
             WHEN cat RLIKE '^(garden_tools|construction_tools|home_construction|signaling_and_security|agro_industry|industry_commerce|security_and_services)' THEN 'garden_construction_tools'
             WHEN cat RLIKE '^(auto)' THEN 'auto'
             WHEN cat RLIKE '^(stationery|books|art|dvds|music|cds_)' THEN 'books_stationery_media'
             WHEN cat RLIKE '^(pet_shop)' THEN 'pet_shop'
             WHEN cat RLIKE '^(food|drinks)' THEN 'food_drinks'
             ELSE 'other' END AS sector,
           LAG(o.order_purchase_ts) OVER (
               PARTITION BY o.customer_unique_id ORDER BY o.order_purchase_ts, o.order_id) AS prev_ts
    FROM valid_orders o JOIN main_item m USING (order_id)
),
purchases AS (  -- các đơn cách nhau tối đa 24 giờ là một lần mua
    SELECT customer_unique_id, sector, ts,
           SUM(CASE WHEN ts <= prev_ts + INTERVAL 24 HOURS THEN 0 ELSE 1 END) OVER (
               PARTITION BY customer_unique_id ORDER BY ts, order_id) AS purchase_no
    FROM order_sector
),
by_sector AS (
    SELECT customer_unique_id, sector, COUNT(DISTINCT purchase_no) AS n, MAX(ts) AS last_ts
    FROM purchases GROUP BY customer_unique_id, sector
)
SELECT customer_unique_id,
       max_by(sector, struct(sector <> 'unknown', n, last_ts, sector)) AS customer_sector
FROM by_sector
GROUP BY customer_unique_id;
```

### 3. `installment_preference`

| Mục | Nội dung |
|---|---|
| Tên | `installment_preference` |
| Định nghĩa | Cách trả của nhiều đơn nhất; nếu bằng nhau thì lấy đơn gần nhất. Cột phụ `last_monthly_payment` là tiền thẻ phải trả mỗi tháng của đơn gần nhất |
| Giá trị | `cc_6plus` (thẻ, từ 6 kỳ), `cc_2_5x` (thẻ, 2–5 kỳ), `cc_1x` (thẻ, 1 kỳ), `boleto`, `other` |
| Granularity | `customer_unique_id` |
| Nguồn (Silver) | `orders.primary_payment_type`, `orders.max_installments`, `order_payments.payment_type`, `order_payments.payment_value`, `order_payments.payment_installments`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `other` nếu không trả bằng thẻ hoặc boleto; `last_monthly_payment` là `null` nếu đơn gần nhất không dùng thẻ |
| Đối tượng mới | Có, từ đơn đầu |
| Kiểm tra leak | Chỉ dùng đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-07-067`, `EDA-OLI-07-070`, `EDA-OLI-01-018` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
styled AS (
    SELECT customer_unique_id, order_id, order_purchase_ts AS ts,
           CASE WHEN primary_payment_type = 'credit_card' AND max_installments >= 6 THEN 'cc_6plus'
                WHEN primary_payment_type = 'credit_card' AND max_installments >= 2 THEN 'cc_2_5x'
                WHEN primary_payment_type = 'credit_card' THEN 'cc_1x'
                WHEN primary_payment_type = 'boleto' THEN 'boleto'
                ELSE 'other' END AS pay_style
    FROM valid_orders
),
by_style AS (
    SELECT customer_unique_id, pay_style, COUNT(*) AS n, MAX(ts) AS last_ts
    FROM styled GROUP BY customer_unique_id, pay_style
),
preference AS (
    SELECT customer_unique_id,
           max_by(pay_style, struct(n, last_ts, pay_style)) AS installment_preference
    FROM by_style GROUP BY customer_unique_id
),
last_order AS (
    SELECT customer_unique_id, max_by(order_id, struct(ts, order_id)) AS order_id
    FROM styled GROUP BY customer_unique_id
),
card AS (  -- chỉ phần trả bằng thẻ
    SELECT order_id, SUM(payment_value) / GREATEST(MAX(payment_installments), 1) AS monthly
    FROM order_payments WHERE payment_type = 'credit_card' GROUP BY order_id
)
SELECT p.customer_unique_id, p.installment_preference,
       CAST(c.monthly AS DECIMAL(12, 2)) AS last_monthly_payment
FROM preference p
JOIN last_order l USING (customer_unique_id)
LEFT JOIN card c ON c.order_id = l.order_id;
```

### 4. `customer_status`

| Mục | Nội dung |
|---|---|
| Tên | `customer_status` |
| Định nghĩa | Trạng thái theo đơn gần nhất. Cột phụ `days_since_delivery` là số ngày từ khi nhận hàng |
| Giá trị | `needs_care`: nhận hàng trong 60 ngày, giao trễ hoặc bị 1–2 sao<br>`wait`: chưa nhận hàng, hoặc mới nhận dưới 14 ngày và không gặp lỗi<br>`ready_to_reoffer`: nhận hàng 14–60 ngày trước, không gặp lỗi<br>`dormant`: nhận hàng quá 60 ngày |
| Granularity | `customer_unique_id` |
| Nguồn (Silver) | `orders.order_delivered_ts`, `orders.delivery_delay_days`, `orders.has_timestamp_anomaly`, `order_reviews.review_score`, `order_reviews.review_answer_ts`, `order_reviews.has_review_before_purchase`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `wait` nếu chưa nhận hàng |
| Đối tượng mới | Có, từ đơn đầu |
| Kiểm tra leak | Đơn giao sau ngày mốc coi như chưa giao; chỉ lấy đánh giá trả lời đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-03-020`, `EDA-NUL-01-042`, `EDA-REL-02-052` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
reviews AS (  -- mỗi đơn lấy đánh giá trả lời muộn nhất
    SELECT order_id,
           max_by(CAST(review_score <= 2 AS INT), struct(review_answer_ts, review_id)) AS is_bad,
           MAX(review_answer_ts) AS answer_ts
    FROM order_reviews
    WHERE review_answer_ts < TIMESTAMP '2018-09-01'
      AND NOT has_review_before_purchase AND review_score BETWEEN 1 AND 5
    GROUP BY order_id
),
ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY customer_unique_id ORDER BY order_purchase_ts DESC, order_id DESC) AS rn
    FROM valid_orders
),
last_order AS (
    SELECT o.customer_unique_id,
           o.order_delivered_ts < TIMESTAMP '2018-09-01' AS is_delivered,
           COALESCE(r.is_bad = 1, FALSE)
               OR COALESCE(NOT o.has_timestamp_anomaly AND o.delivery_delay_days > 0, FALSE) AS has_problem,
           CAST(FLOOR((unix_timestamp(TIMESTAMP '2018-09-01') - 1
                       - unix_timestamp(o.order_delivered_ts)) / 86400) AS INT) AS days_since
    FROM ranked o LEFT JOIN reviews r USING (order_id)
    WHERE o.rn = 1
)
SELECT customer_unique_id,
       CASE WHEN is_delivered IS NOT TRUE THEN 'wait'
            WHEN has_problem AND days_since <= 60 THEN 'needs_care'
            WHEN days_since < 14 THEN 'wait'
            WHEN days_since <= 60 THEN 'ready_to_reoffer'
            ELSE 'dormant' END AS customer_status,
       CASE WHEN is_delivered THEN days_since END AS days_since_delivery
FROM last_order;
```

## 4. Đơn hàng

Ba signal dưới đây nằm trong bảng `gold.order_signals`, khoá chính ghép `(as_of_date, order_id)` (mỗi dòng là một đơn tại một ngày mốc). Cột phụ: `region_late_rate_prior`, `customer_unique_id`, `customer_state`, `order_purchase_ts`, `delivery_state`, `days_since_delivery`, `order_estimated_ts`.

### 5. `basket_type`

| Mục | Nội dung |
|---|---|
| Tên | `basket_type` |
| Định nghĩa | Phân loại đơn theo số món và số người bán |
| Giá trị | `1_item`: 1 món<br>`multi_item_same_seller`: nhiều món, một người bán<br>`multi_seller`: từ 2 người bán |
| Granularity | `order_id` |
| Nguồn (Silver) | `orders.distinct_seller_count`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | Không xảy ra, vì đơn không có món đã bị loại |
| Đối tượng mới | Có, ngay khi đặt hàng |
| Kiểm tra leak | Biết ngay khi đặt hàng |
| Vấn đề M1 liên quan | `EDA-OLI-01-009`, `EDA-OLI-01-040` |

```sql
SELECT order_id,
       CASE WHEN distinct_seller_count >= 2 THEN 'multi_seller'
            WHEN item_count >= 2 THEN 'multi_item_same_seller'
            ELSE '1_item' END AS basket_type
FROM orders
WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
  AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0;
```

### 6. `region_late_risk`

| Mục | Nội dung |
|---|---|
| Tên | `region_late_risk` |
| Định nghĩa | So tỷ lệ giao trễ của bang với tỷ lệ chung của sàn, tính trên các đơn đã giao trước tháng đặt hàng. Tỷ lệ của bang ít đơn được kéo về mức chung. Cột phụ `region_late_rate_prior` là tỷ lệ đã tính |
| Giá trị | `high_risk`: cao hơn mức chung<br>`low_risk`: bằng hoặc thấp hơn |
| Granularity | `order_id` |
| Nguồn (Silver) | `orders.customer_state`, `orders.order_delivered_ts`, `orders.delivery_delay_days`, `orders.has_timestamp_anomaly`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `null` nếu toàn sàn chưa có đủ 500 đơn đã giao trước đó |
| Đối tượng mới | Có, dùng lịch sử của bang |
| Kiểm tra leak | Chỉ dùng đơn đã giao trước ngày 1 của tháng đặt hàng |
| Vấn đề M1 liên quan | `EDA-TIM-01-011`, `EDA-DIS-02-065` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
delivered AS (
    SELECT customer_state, order_delivered_ts, CAST(delivery_delay_days > 0 AS INT) AS is_late
    FROM valid_orders
    WHERE order_delivered_ts < TIMESTAMP '2018-09-01'
      AND NOT has_timestamp_anomaly AND delivery_delay_days IS NOT NULL
),
months AS (
    SELECT DISTINCT date_trunc('MONTH', order_purchase_ts) AS m FROM valid_orders
),
state_history AS (  -- đơn của bang đã giao trước tháng đặt hàng
    SELECT months.m, d.customer_state, SUM(d.is_late) AS n_late, COUNT(*) AS n
    FROM months JOIN delivered d ON d.order_delivered_ts < months.m
    GROUP BY months.m, d.customer_state
),
overall AS (  -- tỷ lệ trễ chung của sàn, cần từ 500 đơn đã giao
    SELECT m, SUM(n_late) / SUM(n) AS rate
    FROM state_history GROUP BY m HAVING SUM(n) >= 500
),
state_rate AS (  -- kéo bang ít đơn về tỷ lệ chung
    SELECT s.m, s.customer_state, (s.n_late + 20 * a.rate) / (s.n + 20) AS rate
    FROM state_history s JOIN overall a USING (m)
)
SELECT o.order_id,
       CASE WHEN s.rate > a.rate THEN 'high_risk'
            WHEN a.rate IS NOT NULL THEN 'low_risk' END AS region_late_risk,
       CAST(COALESCE(s.rate, a.rate) AS DECIMAL(5, 4)) AS region_late_rate_prior
FROM valid_orders o
LEFT JOIN overall a ON a.m = date_trunc('MONTH', o.order_purchase_ts)
LEFT JOIN state_rate s ON s.m = a.m AND s.customer_state = o.customer_state;
```

### 7. `days_to_promise_at_handover`

| Mục | Nội dung |
|---|---|
| Tên | `days_to_promise_at_handover` |
| Định nghĩa | Số ngày từ lúc bàn giao cho hãng vận chuyển đến ngày hẹn giao |
| Giá trị | Số nguyên, âm nếu bàn giao sau ngày hẹn. Từ 3 ngày trở xuống là sắp trễ |
| Granularity | `order_id` |
| Nguồn (Silver) | `orders.order_estimated_ts`, `orders.order_carrier_ts`, `orders.has_timestamp_anomaly`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `null` nếu chưa bàn giao hoặc đơn sai thứ tự thời gian |
| Đối tượng mới | Có, từ lúc bàn giao |
| Kiểm tra leak | Bàn giao sau ngày mốc thì trả `null` |
| Vấn đề M1 liên quan | `EDA-TIM-02-019`, `EDA-TIM-02-023`, `EDA-NUL-01-047` |

```sql
SELECT order_id,
       CASE WHEN order_carrier_ts < TIMESTAMP '2018-09-01' AND NOT has_timestamp_anomaly
            THEN datediff(CAST(order_estimated_ts AS DATE), CAST(order_carrier_ts AS DATE))
       END AS days_to_promise_at_handover
FROM orders
WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
  AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0;
```

## 5. Sản phẩm

Năm signal dưới đây nằm trong bảng `gold.product_signals`, khoá chính ghép `(as_of_date, product_id)` (mỗi dòng là một sản phẩm tại một ngày mốc). Cột phụ: `category`, `sector`, `median_price`, `main_seller_id`.

### 8. `product_recent_orders`

| Mục | Nội dung |
|---|---|
| Tên | `product_recent_orders` |
| Định nghĩa | Số đơn có sản phẩm trong 28 ngày gần nhất |
| Giá trị | Số nguyên. Từ 10 đơn là bán chạy, 5–9 đơn là bán đều |
| Granularity | `product_id` |
| Nguồn (Silver) | `order_items.product_id`, `order_items.order_id`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `0` nếu không có đơn trong 28 ngày |
| Đối tượng mới | Có, nhưng món bán chưa đủ 28 ngày sẽ có số thấp hơn thực tế |
| Kiểm tra leak | Chỉ dùng đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-01-040`, `EDA-REL-02-089` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
)
SELECT i.product_id,
       CAST(COUNT(DISTINCT CASE WHEN o.order_purchase_ts >= TIMESTAMP '2018-09-01' - INTERVAL 28 DAYS
                                THEN o.order_id END) AS INT) AS product_recent_orders
FROM valid_orders o JOIN order_items i USING (order_id)
GROUP BY i.product_id;
```

### 9. `product_growth`

| Mục | Nội dung |
|---|---|
| Tên | `product_growth` |
| Định nghĩa | So số đơn 4 tuần gần nhất với trung bình 4 tuần của 8 tuần trước. Chỉ xét top 5% món bán nhiều nhất |
| Giá trị | `surging`: 25% tăng mạnh nhất<br>`cooling`: 25% tăng thấp nhất<br>`steady`: còn lại |
| Granularity | `product_id` |
| Nguồn (Silver) | `order_items.product_id`, `order_items.order_id`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `null` nếu nằm ngoài top 5% |
| Đối tượng mới | Hạn chế, vì món mới chưa có đủ 8 tuần để so |
| Kiểm tra leak | Chỉ dùng đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-TIM-01-015` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
product_orders AS (
    SELECT DISTINCT i.product_id, o.order_id, o.order_purchase_ts AS ts
    FROM valid_orders o JOIN order_items i USING (order_id)
),
counts AS (  -- n28: 4 tuần gần nhất; base28: trung bình 4 tuần của 8 tuần trước đó
    SELECT product_id,
           COUNT(CASE WHEN ts >= TIMESTAMP '2018-09-01' - INTERVAL 28 DAYS THEN 1 END) AS n28,
           COUNT(CASE WHEN ts < TIMESTAMP '2018-09-01' - INTERVAL 28 DAYS
                       AND ts >= TIMESTAMP '2018-09-01' - INTERVAL 84 DAYS THEN 1 END) / 2 AS base28
    FROM product_orders GROUP BY product_id
),
ranked AS (
    SELECT product_id, n28 / (base28 + 0.5) AS growth,
           n28 >= percentile(n28, 0.95) OVER () AS is_top5
    FROM counts WHERE n28 > 0
),
top5 AS (
    SELECT product_id, growth,
           percentile(growth, 0.25) OVER () AS p25, percentile(growth, 0.75) OVER () AS p75
    FROM ranked WHERE is_top5
)
SELECT c.product_id,
       CASE WHEN t.growth >= t.p75 THEN 'surging'
            WHEN t.growth <= t.p25 THEN 'cooling'
            WHEN t.growth IS NOT NULL THEN 'steady' END AS product_growth
FROM counts c LEFT JOIN top5 t USING (product_id);
```

### 10. `category_growth`

| Mục | Nội dung |
|---|---|
| Tên | `category_growth` |
| Định nghĩa | So thị phần của ngành trong 4 tuần gần nhất với 8 tuần trước. Chỉ xét ngành có trung bình từ 20 đơn mỗi 4 tuần |
| Giá trị | `growing`: 25% tăng mạnh nhất<br>`declining`: 25% thấp nhất<br>`stable`: còn lại |
| Granularity | `product_id` (tính theo ngành rồi gắn vào từng sản phẩm) |
| Nguồn (Silver) | `products.product_category_name_en`, `order_items.product_id`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `null` nếu ngành ít đơn hoặc sản phẩm thiếu danh mục |
| Đối tượng mới | Có, lấy theo ngành |
| Kiểm tra leak | Chỉ dùng đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-NUL-01-053`, `EDA-REL-01-026` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
sold_products AS (
    SELECT DISTINCT i.product_id, p.product_category_name_en AS cat
    FROM valid_orders o
    JOIN order_items i USING (order_id)
    LEFT JOIN products p USING (product_id)
),
category_orders AS (
    SELECT DISTINCT o.order_id, p.product_category_name_en AS cat, o.order_purchase_ts AS ts
    FROM valid_orders o
    JOIN order_items i USING (order_id)
    JOIN products p USING (product_id)
    WHERE p.product_category_name_en IS NOT NULL
),
counts AS (  -- n_now: 4 tuần gần nhất; n_base: trung bình 4 tuần của 8 tuần trước đó
    SELECT cat,
           COUNT(CASE WHEN ts >= TIMESTAMP '2018-09-01' - INTERVAL 28 DAYS THEN 1 END) AS n_now,
           COUNT(CASE WHEN ts < TIMESTAMP '2018-09-01' - INTERVAL 28 DAYS THEN 1 END) / 2 AS n_base
    FROM category_orders
    WHERE ts >= TIMESTAMP '2018-09-01' - INTERVAL 84 DAYS
    GROUP BY cat
),
shares AS (
    SELECT cat, n_base,
           (n_now / SUM(n_now) OVER ()) / NULLIF(n_base / SUM(n_base) OVER (), 0) AS ratio
    FROM counts
),
ranked AS (
    SELECT cat, ratio,
           percentile(ratio, 0.25) OVER () AS p25, percentile(ratio, 0.75) OVER () AS p75
    FROM shares WHERE n_base >= 20
)
SELECT s.product_id,
       CASE WHEN r.ratio >= r.p75 THEN 'growing'
            WHEN r.ratio <= r.p25 THEN 'declining'
            WHEN r.ratio IS NOT NULL THEN 'stable' END AS category_growth
FROM sold_products s LEFT JOIN ranked r ON r.cat = s.cat;
```

### 11. `category_season`

| Mục | Nội dung |
|---|---|
| Tên | `category_season` |
| Định nghĩa | So thị phần của ngành trong 3 tuần trước lễ (dừng trước lễ 5 ngày) với các tuần xung quanh. Ngành cần từ 30 đơn, tăng ít nhất 1,15 lần và z từ 1,6. Dịp có 2 năm dữ liệu phải đạt cả 2 năm. Riêng Black Friday lấy 5 ngành tăng mạnh nhất, từ 40 đơn |
| Giá trị | Danh sách dịp lễ: `valentines_br`, `mothers_day`, `fathers_day`, `childrens_day`, `black_friday`, `christmas` |
| Granularity | `product_id` (tính theo ngành rồi gắn vào từng sản phẩm) |
| Nguồn (Silver) | `products.product_category_name_en`, `order_items.product_id`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `null` nếu ngành không đạt dịp nào hoặc sản phẩm thiếu danh mục |
| Đối tượng mới | Có, lấy theo ngành |
| Kiểm tra leak | Chỉ xét dịp lễ đã qua và đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-06-091`, `EDA-NUL-01-053` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
sold_products AS (
    SELECT DISTINCT i.product_id, p.product_category_name_en AS cat
    FROM valid_orders o
    JOIN order_items i USING (order_id)
    LEFT JOIN products p USING (product_id)
),
category_orders AS (
    SELECT DISTINCT o.order_id, p.product_category_name_en AS cat, o.order_purchase_ts AS ts
    FROM valid_orders o
    JOIN order_items i USING (order_id)
    JOIN products p USING (product_id)
    WHERE p.product_category_name_en IS NOT NULL
),
holidays AS (
    SELECT event, CAST(day AS TIMESTAMP) AS day
    FROM VALUES ('valentines_br', '2017-06-12'), ('valentines_br', '2018-06-12'),
                ('mothers_day', '2017-05-14'), ('mothers_day', '2018-05-13'),
                ('fathers_day', '2017-08-13'), ('fathers_day', '2018-08-12'),
                ('childrens_day', '2017-10-12'), ('christmas', '2017-12-25') AS t(event, day)
),
counts AS (  -- x1: 3 tuần trước lễ; x0: 6 tuần trước và 6 tuần sau đợt đó
    SELECT h.event, h.day, c.cat,
           COUNT(CASE WHEN c.ts >= h.day - INTERVAL 25 DAYS
                       AND c.ts < h.day - INTERVAL 4 DAYS THEN 1 END) AS x1,
           COUNT(CASE WHEN c.ts < h.day - INTERVAL 25 DAYS
                        OR c.ts >= h.day + INTERVAL 5 DAYS THEN 1 END) AS x0
    FROM holidays h JOIN category_orders c
      ON c.ts >= h.day - INTERVAL 67 DAYS AND c.ts < h.day + INTERVAL 48 DAYS
    GROUP BY h.event, h.day, c.cat
),
totals AS (
    SELECT *, SUM(x1) OVER (PARTITION BY event, day) AS n1,
           SUM(x0) OVER (PARTITION BY event, day) AS n0
    FROM counts
),
passed AS (  -- lift >= 1,15 và z >= 1,6
    SELECT event, cat, COUNT(*) AS n_pass
    FROM totals
    WHERE x1 >= 30 AND x0 > 0 AND x1 / n1 >= 1.15 * x0 / n0
      AND x1 / n1 - x0 / n0 >= 1.6 * sqrt(
          (x1 + x0) / (n1 + n0) * (1 - (x1 + x0) / (n1 + n0)) * (1 / n1 + 1 / n0))
    GROUP BY event, cat
),
black_friday AS (  -- 5 ngành tăng mạnh nhất trong 24–26/11/2017
    SELECT 'black_friday' AS event, cat
    FROM (
        SELECT cat, COUNT(CASE WHEN ts >= TIMESTAMP '2017-11-24' THEN 1 END) AS x1,
               COUNT(CASE WHEN ts < TIMESTAMP '2017-11-20' THEN 1 END) AS x0
        FROM category_orders
        WHERE ts >= TIMESTAMP '2017-11-01' AND ts < TIMESTAMP '2017-11-27'
        GROUP BY cat
    )
    WHERE x1 >= 40 AND x0 > 0
    ORDER BY x1 / x0 DESC, cat LIMIT 5
),
labels AS (  -- dịp có 2 năm phải đạt cả 2 năm
    SELECT p.event, p.cat
    FROM passed p
    JOIN (SELECT event, COUNT(*) AS n_year FROM holidays GROUP BY event) y
      ON y.event = p.event AND y.n_year = p.n_pass
    UNION ALL
    SELECT event, cat FROM black_friday
),
seasons AS (
    SELECT cat, concat_ws(',', sort_array(collect_list(event))) AS events
    FROM labels GROUP BY cat
)
SELECT s.product_id, e.events AS category_season
FROM sold_products s LEFT JOIN seasons e ON e.cat = s.cat;
```

### 12. `product_early_bad_reviews`

| Mục | Nội dung |
|---|---|
| Tên | `product_early_bad_reviews` |
| Định nghĩa | Số đánh giá 1–2 sao trong 10 đánh giá đầu. Chỉ tính đơn 1 món, giao đúng hẹn |
| Giá trị | Số nguyên 0–10. Từ 3 trở lên cần kiểm tra |
| Granularity | `product_id` |
| Nguồn (Silver) | `order_items.product_id`, `order_reviews.review_score`, `order_reviews.review_answer_ts`, `order_reviews.has_review_before_purchase`, `orders.order_delivered_ts`, `orders.delivery_delay_days`, `orders.has_timestamp_anomaly`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `null` nếu chưa đủ 10 đánh giá |
| Đối tượng mới | Không, cần đủ 10 đánh giá |
| Kiểm tra leak | Chỉ lấy đánh giá trả lời đến hết ngày mốc; bỏ đánh giá có trước ngày mua |
| Vấn đề M1 liên quan | `EDA-OLI-03-020`, `EDA-OLI-03-044` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
reviews AS (  -- mỗi đơn lấy đánh giá trả lời muộn nhất
    SELECT order_id,
           max_by(CAST(review_score <= 2 AS INT), struct(review_answer_ts, review_id)) AS is_bad,
           MAX(review_answer_ts) AS answer_ts
    FROM order_reviews
    WHERE review_answer_ts < TIMESTAMP '2018-09-01'
      AND NOT has_review_before_purchase AND review_score BETWEEN 1 AND 5
    GROUP BY order_id
),
ranked AS (  -- đơn 1 món, giao đúng hẹn
    SELECT i.product_id, r.is_bad,
           ROW_NUMBER() OVER (
               PARTITION BY i.product_id
               ORDER BY r.answer_ts, o.order_purchase_ts, o.order_id) AS k
    FROM valid_orders o
    JOIN reviews r USING (order_id)
    JOIN order_items i USING (order_id)
    WHERE o.item_count = 1 AND o.order_delivered_ts < TIMESTAMP '2018-09-01'
      AND NOT o.has_timestamp_anomaly AND o.delivery_delay_days <= 0
),
first_10 AS (
    SELECT product_id, CAST(SUM(is_bad) AS INT) AS n_bad
    FROM ranked WHERE k <= 10
    GROUP BY product_id HAVING COUNT(*) = 10
),
sold_products AS (
    SELECT DISTINCT i.product_id FROM valid_orders o JOIN order_items i USING (order_id)
)
SELECT s.product_id, f.n_bad AS product_early_bad_reviews
FROM sold_products s LEFT JOIN first_10 f USING (product_id);
```

## 6. Người bán

Ba signal dưới đây nằm trong bảng `gold.seller_signals`, khoá chính ghép `(as_of_date, seller_id)` (mỗi dòng là một người bán tại một ngày mốc). Cột phụ: `seller_age_days`, `is_first_order_left_censored`, `orders_30d`.

### 13. `seller_order_drop`

| Mục | Nội dung |
|---|---|
| Tên | `seller_order_drop` |
| Định nghĩa | Mức giảm số đơn trong 30 ngày gần nhất so với trung bình tháng của 60 ngày trước |
| Giá trị | Tối đa `1`. Từ `0.5` là mất ít nhất nửa số đơn, số âm là tăng |
| Granularity | `seller_id` |
| Nguồn (Silver) | `order_items.seller_id`, `order_items.order_id`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `null` nếu trước đó có trung bình dưới 5 đơn mỗi tháng |
| Đối tượng mới | Hạn chế. Người bán dưới 90 ngày tuổi chưa đủ dữ liệu để so nên mức giảm có thể bị tính thấp |
| Kiểm tra leak | Chỉ dùng đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-TIM-01-015` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
seller_orders AS (
    SELECT DISTINCT i.seller_id, i.order_id, o.order_purchase_ts AS ts
    FROM order_items i JOIN valid_orders o USING (order_id)
),
counts AS (  -- n30: 30 ngày gần nhất; base30: trung bình tháng của 60 ngày trước đó
    SELECT seller_id,
           COUNT(CASE WHEN ts >= TIMESTAMP '2018-09-01' - INTERVAL 30 DAYS THEN 1 END) AS n30,
           COUNT(CASE WHEN ts < TIMESTAMP '2018-09-01' - INTERVAL 30 DAYS
                       AND ts >= TIMESTAMP '2018-09-01' - INTERVAL 90 DAYS THEN 1 END) / 2 AS base30
    FROM seller_orders GROUP BY seller_id
)
SELECT seller_id,
       CASE WHEN base30 >= 5 THEN CAST(1 - n30 / base30 AS DECIMAL(8, 4)) END AS seller_order_drop
FROM counts;
```

### 14. `seller_first_30d_orders`

| Mục | Nội dung |
|---|---|
| Tên | `seller_first_30d_orders` |
| Định nghĩa | Số đơn trong 30 ngày kể từ đơn đầu tiên. Cột phụ: `seller_age_days` là số ngày từ đơn đầu; `is_first_order_left_censored` đánh dấu người bán có đơn đầu trong 01/2017, có thể đã bán từ trước |
| Giá trị | Số nguyên từ 1 |
| Granularity | `seller_id` |
| Nguồn (Silver) | `order_items.seller_id`, `order_items.order_id`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | Người bán chưa có đơn không có trong bảng |
| Đối tượng mới | Có, nhưng là số tạm tính nếu `seller_age_days` dưới 30 |
| Kiểm tra leak | Chỉ dùng đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-TIM-01-015`, `EDA-REL-02-089` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
seller_orders AS (
    SELECT DISTINCT i.seller_id, i.order_id, o.order_purchase_ts AS ts
    FROM order_items i JOIN valid_orders o USING (order_id)
),
first_order AS (
    SELECT seller_id, MIN(ts) AS first_ts FROM seller_orders GROUP BY seller_id
)
SELECT s.seller_id,
       CAST(COUNT(CASE WHEN s.ts < f.first_ts + INTERVAL 30 DAYS THEN 1 END) AS INT)
           AS seller_first_30d_orders,
       CAST(FLOOR((unix_timestamp(TIMESTAMP '2018-09-01') - 1
                   - unix_timestamp(f.first_ts)) / 86400) AS INT) AS seller_age_days,
       f.first_ts < TIMESTAMP '2017-02-01' AS is_first_order_left_censored
FROM seller_orders s JOIN first_order f USING (seller_id)
GROUP BY s.seller_id, f.first_ts;
```

### 15. `seller_prior_bad_rate`

| Mục | Nội dung |
|---|---|
| Tên | `seller_prior_bad_rate` |
| Định nghĩa | Tỷ lệ đơn bị 1–2 sao trên tổng số đơn có đánh giá. Đơn có nhiều người bán được tính cho từng người |
| Giá trị | 0–1. Từ `0.2` là cần chú ý |
| Granularity | `seller_id` |
| Nguồn (Silver) | `order_items.seller_id`, `order_reviews.review_score`, `order_reviews.review_answer_ts`, `order_reviews.has_review_before_purchase`, `orders.order_purchase_ts`, `orders.order_status`, `orders.item_count` |
| Khi chưa có dữ liệu | `null` nếu chưa đủ 10 đánh giá |
| Đối tượng mới | Không, cần đủ 10 đánh giá |
| Kiểm tra leak | Chỉ lấy đánh giá trả lời đến hết ngày mốc; bỏ đánh giá có trước ngày mua |
| Vấn đề M1 liên quan | `EDA-OLI-03-020`, `EDA-OLI-03-008` |

```sql
WITH valid_orders AS (
    SELECT * FROM orders
    WHERE order_purchase_ts >= TIMESTAMP '2017-01-01' AND order_purchase_ts < TIMESTAMP '2018-09-01'
      AND order_status NOT IN ('canceled', 'unavailable') AND item_count > 0
),
seller_orders AS (
    SELECT DISTINCT i.seller_id, i.order_id, o.order_purchase_ts AS ts
    FROM order_items i JOIN valid_orders o USING (order_id)
),
reviews AS (  -- mỗi đơn lấy đánh giá trả lời muộn nhất
    SELECT order_id,
           max_by(CAST(review_score <= 2 AS INT), struct(review_answer_ts, review_id)) AS is_bad,
           MAX(review_answer_ts) AS answer_ts
    FROM order_reviews
    WHERE review_answer_ts < TIMESTAMP '2018-09-01'
      AND NOT has_review_before_purchase AND review_score BETWEEN 1 AND 5
    GROUP BY order_id
)
SELECT s.seller_id,
       CASE WHEN COUNT(r.is_bad) >= 10
            THEN CAST(AVG(r.is_bad) AS DECIMAL(5, 4)) END AS seller_prior_bad_rate
FROM seller_orders s LEFT JOIN reviews r USING (order_id)
GROUP BY s.seller_id;
```
