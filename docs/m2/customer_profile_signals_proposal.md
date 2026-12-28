# Đề xuất Mở rộng Signal Catalog & Hồ sơ Khách hàng 360 (Lần mua 1 → Lần mua 2)

> **Mục đích:** Mở rộng trực tiếp 20 signal nền tảng của [plan_m2.md](plan_m2.md) bằng **17 signal suy dẫn mới** (100% SQL-ready, không cần ML serving hay LLM ở tầng ETL), phục vụ bài toán **nhận diện nhóm khách ~2% có xác suất quay lại mua lần 2 cao nhất**.
> **Nguồn bằng chứng số liệu:** [`notebooks/05_m2_first_to_second_purchase.ipynb`](../../notebooks/05_m2_first_to_second_purchase.ipynb), [`results/m2_repeat_analysis_summary.json`](results/m2_repeat_analysis_summary.json), [`notebooks/07_m2_deeper_customer_signals.ipynb`](../../notebooks/07_m2_deeper_customer_signals.ipynb), [`results/m2_deeper_signals_summary.json`](results/m2_deeper_signals_summary.json), và [`notebooks/04_m2_eda_customer_profile.ipynb`](../../notebooks/04_m2_eda_customer_profile.ipynb) (đã sửa rò rỉ mục tiêu `monetary` tích luỹ).
> **Quy ước chống leak:** `as_of_date = 2018-08-31`; mọi signal cấp lần mua 1 chỉ tính trên **đơn giao hợp lệ (`order_delivered_ts <= as_of_date`) gộp đủ đơn tách giỏ `<= 24 giờ` (`purchase_group_id = 1`)**, đánh giá hợp lệ (`review_answer_ts <= as_of_date`, bỏ `has_review_before_purchase`).

---

## 1. Kiến trúc Hồ sơ Khách hàng (Customer 360) 6 Tầng trên `gold.customer_signals`

| Tầng | Vai trò nghiệp vụ | Signal đã có (M2 #1–20) | Signal đề xuất mới (Ứng viên M4) | Khả dụng cho khách 1 đơn (cold-start) |
|---|---|---|---|---|
| **1. Định danh & Địa-Kinh tế** | Phân vùng địa lý, chuẩn hoá chi phí giao vận & độ mật độ thị trường | `customer_unique_id`, `customer_state`, `customer_city_norm` | **`geo_urban_tier`**, **`seller_customer_km_tier`** *(mới)* | 100% |
| **2. Vòng đời & Giá trị** | Quản lý trạng thái churn & chi tiêu tích luỹ | `#1 recency_days`, `#2 frequency_orders`, `#3 is_repeat_customer`, `#4 customer_tenure_days`, `#5 avg_days_between_orders`, `#6 lifecycle_stage`, `#7 rfm_segment`, `#8 monetary_total`, `#9 avg_order_value`, `#10 avg_items_per_order`, `#11 freight_to_price_ratio` | — | 100% (`#5` null với khách 1 đơn) |
| **3. DNA Thanh toán** | Sức mua *parcela*/tháng & niềm tin thanh toán | `#19 preferred_payment_type`, `#20 avg_installments` | (Xem NB04: `payment_archetype`, `monthly_parcela_brl` hỗ trợ truyền thông — *giữ ngoài bảng điểm CR do drift 2017→2018*) | 100% |
| **4. Ngành & DNA Giỏ lần 1** | Thay trục `F = 1` bằng ý định tiêu dùng, loại người mua & cấu trúc giỏ | `#17 favorite_category`, `#18 category_diversity` | **`customer_sector`**, **`replenishability_proxy`**, **`buyer_type_proxy`**, **`pg1_basket_archetype`**, **`pg1_price_tier_in_category`**, **`pg1_product_photos_tier`**, **`pg1_sku_rolling90d_hot`** *(mới)*, **`pg1_seller_cat_breadth_tier`** *(mới)* | 100% |
| **5. Trải nghiệm, Tương tác Kênh & VoC** | Đo chất lượng dịch vụ, cảm xúc viết bình luận & mức độ bắt sóng email/push | `#12 avg_review_score`, `#13 last_review_score`, `#14 late_delivery_rate`, `#15 avg_delivery_days`, `#16 cancel_rate` | **`review_response_speed_tier`**, **`voc_engagement_tier`**, **`voc_repeat_intent_flag`**, **`silent_friction_risk_tier`** *(mới)* | ~99% có review (`No_Review` được gán nhãn rõ) |
| **6. Hành động & Tiếp cận lần 2** | Phân tầng ưu tiên CRM hai giai đoạn & luồng cứu đơn | — | **`repeat_approach_tier_delivery`** (Day 0–7), **`repeat_approach_tier_post_review`** (Day 14+), **`canceled_first_order_recovery_flag`** | 100% |

---

## 2. Quy ước SQL nền (`_pg1_base`)

Mọi Feature Card dưới đây dùng chung CTE nền **`_pg1_base`** đọc từ tầng Silver trên MinIO (`orders`, `order_items`, `products`, `order_reviews`, `sellers`):
- Đơn giao hợp lệ: `order_delivered_ts <= DATE '2018-08-31' AND items_price_total > 0`.
  - *Đối chiếu cohort với NB06:* NB05 cho **`93.040`** khách PG1 (90d `73.082` / `72.813`), trong khi thêm `order_status = 'delivered'` ở NB06 cho **`93.039`** (90d `73.081` / `72.812`) — chênh đúng **1** đơn lỗi `has_status_date_conflict` (`order_status = 'canceled'`, đặt `2018-02-19`, giao `2018-03-21`, `29,99 BRL`, `EDA-OLI-02-030`; không lặp lại và sau mốc `cutoff_180d = 2018-03-04` nên nhóm 180d khớp `100%` `52.333` / `52.146`). Khi sản xuất hóa tầng Gold nên thêm `AND order_status = 'delivered'`.
- Nhóm lần mua thật (`purchase_group_id`): đánh số lại bằng `LAG(order_purchase_ts)` theo `customer_unique_id`; đơn cách đơn trước `> 24 giờ` (86.400 giây) mở `purchase_group_id` mới.
- **Lần mua 1 (`pg_num = 1`):** gộp toàn bộ `order_id` thuộc `purchase_group_id = 1` (tính tổng `items_price_total`, tổng `item_count`, `COUNT(DISTINCT product_id)`, `COUNT(DISTINCT seller_id)`, `MIN(order_purchase_ts)`, `MAX(order_delivered_ts)`, lấy danh mục/người bán/phương thức thanh toán của món/đơn có `price` lớn nhất).

---

## 3. Feature Cards (Mẫu 9 mục chuẩn `docs/m2/plan_m2.md` #12)

### Card 1 — `customer_sector`
- **Tên:** `customer_sector`
- **Định nghĩa:** Nhóm ngành khách hàng vĩ mô (9 giá trị loại trừ lẫn nhau, phủ kín 100% 73 danh mục tiếng Anh) suy ra từ danh mục có doanh thu lớn nhất trong lần mua 1 (`pg1_main_cat`).
  - Giá trị: `Personal_Care_Consumables`, `Home_Living_DIY`, `Fashion_Accessories`, `Family_Baby_Pets`, `Leisure_Media_Sports`, `Tech_Appliances_Durable`, `B2B_Office_Industrial`, `Automotive`, `Unknown`.
- **Granularity:** `customer_unique_id` (1 giá trị / khách tại `as_of_date`).
- **Nguồn:** `silver.orders (customer_unique_id, order_id, order_purchase_ts, order_delivered_ts, items_price_total)`, `silver.order_items (order_id, product_id, price)`, `silver.products (product_id, product_category_name_en, is_category_missing)`.
- **Công thức SQL:**
  ```sql
  CASE
    WHEN pg1_main_cat IS NULL OR pg1_main_cat = 'unknown' THEN 'Unknown'
    WHEN pg1_main_cat = 'office_furniture' THEN 'B2B_Office_Industrial'
    WHEN pg1_main_cat LIKE 'bed_bath_table%' OR pg1_main_cat LIKE 'furniture_%'
      OR pg1_main_cat LIKE 'housewares%' OR pg1_main_cat LIKE 'home_comfort%'
      OR pg1_main_cat LIKE 'kitchen_%' OR pg1_main_cat LIKE 'la_cuisine%'
      OR pg1_main_cat IN ('flowers', 'christmas_supplies', 'party_supplies', 'garden_tools', 'home_construction')
      THEN 'Home_Living_DIY'
    WHEN pg1_main_cat LIKE 'industry_commerce%' OR pg1_main_cat LIKE 'agro_industry%'
      OR pg1_main_cat LIKE 'signaling_and_security%' OR pg1_main_cat LIKE 'construction_tools%'
      OR pg1_main_cat = 'security_and_services'
      THEN 'B2B_Office_Industrial'
    WHEN pg1_main_cat LIKE 'health_beauty%' OR pg1_main_cat LIKE 'perfumery%'
      OR pg1_main_cat LIKE 'diapers%' OR pg1_main_cat LIKE 'food%' OR pg1_main_cat LIKE 'drinks%'
      THEN 'Personal_Care_Consumables'
    WHEN pg1_main_cat LIKE 'fashion_%' OR pg1_main_cat LIKE 'watches_gifts%' OR pg1_main_cat LIKE 'luggage_%'
      THEN 'Fashion_Accessories'
    WHEN pg1_main_cat LIKE 'computers%' OR pg1_main_cat LIKE 'electronics%'
      OR pg1_main_cat LIKE 'telephony%' OR pg1_main_cat LIKE 'fixed_telephony%'
      OR pg1_main_cat LIKE 'tablets%' OR pg1_main_cat IN ('audio', 'consoles_games', 'pc_gamer', 'cine_photo')
      OR pg1_main_cat LIKE 'home_appliances%' OR pg1_main_cat LIKE 'small_appliances%'
      OR pg1_main_cat LIKE 'air_conditioning%' OR pg1_main_cat LIKE 'portable_kitchen%'
      THEN 'Tech_Appliances_Durable'
    WHEN pg1_main_cat IN ('pet_shop', 'baby', 'toys') THEN 'Family_Baby_Pets'
    WHEN pg1_main_cat = 'auto' THEN 'Automotive'
    ELSE 'Leisure_Media_Sports'
  END AS customer_sector
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'` (với nhóm 2,8% chưa có đơn giao hợp lệ).
- **Dùng được cho khách mới:** Có (100% khách có ≥ 1 đơn giao).
- **Kiểm tra leak:** Chỉ đọc đơn đầu tiên giao `<= as_of_date`. Không phụ thuộc hành vi tương lai. Lưu ý `Personal_Care_Consumables` (`2,06%`, OR `1,51`, `p = 0,0007`) và `Home_Living_DIY` (`2,05%`, OR `1,44`, `p = 0,0004`) dẫn đầu tỷ lệ mua lại 180d.
- **Vấn đề M1 liên quan:** `EDA-OLI-08-031` (lỗi chính tả 4 tên danh mục đã sửa ở Silver), `EDA-REL-01-026` (13 sản phẩm thiếu bản dịch), `EDA-NUL-01-053` (610 sản phẩm thiếu danh mục → `'Unknown'`).

---

### Card 2 — `replenishability_proxy`
- **Tên:** `replenishability_proxy`
- **Định nghĩa:** Phân loại độ lặp tự nhiên của ngành hàng ở lần mua 1 thành 4 bậc: `Consumable_Recurring` (tiêu hao/định kỳ), `Home_Modular_Expandable` (trang trí/mua nối tiếp), `Lifestyle_Fashion`, `OneOff_Durable_Capex` (hàng bền mua 1 lần).
- **Granularity:** `customer_unique_id`.
- **Nguồn:** Dẫn xuất trực tiếp từ `customer_sector`.
- **Công thức SQL:**
  ```sql
  CASE
    WHEN customer_sector IN ('Personal_Care_Consumables', 'Family_Baby_Pets') THEN 'Consumable_Recurring'
    WHEN customer_sector = 'Home_Living_DIY' THEN 'Home_Modular_Expandable'
    WHEN customer_sector IN ('Fashion_Accessories', 'Leisure_Media_Sports') THEN 'Lifestyle_Fashion'
    WHEN customer_sector IN ('Tech_Appliances_Durable', 'B2B_Office_Industrial', 'Automotive') THEN 'OneOff_Durable_Capex'
    ELSE 'Unknown'
  END AS replenishability_proxy
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'`.
- **Dùng được cho khách mới:** Có (100%).
- **Kiểm tra leak:** Ánh xạ tĩnh 1-1 từ `customer_sector`, không chứa dữ liệu sau `as_of_date`. Sàng lọc đơn biến 180d: `p = 5,80e-04`, `IV = 0,0223`.
- **Vấn đề M1 liên quan:** `EDA-NUL-01-053`, `EDA-OLI-08-031`.

---

### Card 3 — `buyer_type_proxy`
- **Tên:** `buyer_type_proxy`
- **Định nghĩa:** Proxy suy luận loại người mua (tuyệt đối **không** khẳng định là doanh nghiệp có mã số thuế) nhằm **tách riêng** 2 hành vi thường bị gộp nhầm là "B2B":
  - `B2B_Capex_Durable`: mua thiết bị/nội thất văn phòng/công nghiệp bền (`~0,98%` quay lại 180d, `0,54×` nền).
  - `Bulk_SameSKU_Replenisher`: mua `>= 3` món cùng 1 SKU ngoài nhóm B2B bền (`~3,08%` quay lại 180d, `1,72×` nền).
  - `Gift_Proxy`, `Office_Hours_Boleto`, `B2C_Household_Standard`.
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.orders (order_purchase_ts, primary_payment_type)`, `silver.order_items (order_item_id, product_id)`, `silver.products (product_category_name_en)`, `silver.order_reviews (review_comment_message, review_answer_ts)`.
- **Công thức SQL:**
  ```sql
  CASE
    WHEN pg1_main_cat IN (
      'office_furniture', 'computers', 'industry_commerce_and_business',
      'agro_industry_and_commerce', 'construction_tools_construction',
      'construction_tools_safety', 'construction_tools_lights',
      'construction_tools_tools', 'signaling_and_security',
      'security_and_services', 'fixed_telephony'
    ) THEN 'B2B_Capex_Durable'
    WHEN pg1_item_count >= 3 AND pg1_distinct_products = 1 THEN 'Bulk_SameSKU_Replenisher'
    WHEN pg1_main_cat IN ('party_supplies', 'flowers', 'christmas_supplies')
      -- At t0_delivery, _pg1_signals exposes NULL::boolean AS pg1_kw_gift
      OR (:anchor = 't0_post_review' AND COALESCE(pg1_kw_gift, FALSE))  -- t0_post_review ONLY; FALSE at t0_delivery
      THEN 'Gift_Proxy'
    WHEN EXTRACT(ISODOW FROM pg1_purchase_ts) BETWEEN 1 AND 5
     AND EXTRACT(HOUR FROM pg1_purchase_ts) BETWEEN 9 AND 17
     AND pg1_primary_pay = 'boleto' THEN 'Office_Hours_Boleto'
    ELSE 'B2C_Household_Standard'
  END AS buyer_type_proxy
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'`.
- **Dùng được cho khách mới:** Có (`:anchor = 't0_delivery'` gán `pg1_kw_gift` về `FALSE` nên không dùng dữ liệu văn bản đánh giá; nhánh `pg1_kw_gift` chỉ kích hoạt ở `:anchor = 't0_post_review'`).
- **Kiểm tra leak:** `:anchor = 't0_delivery'` ép nhánh `pg1_kw_gift` thành `FALSE` (0% rò rỉ văn bản review). Đồng thời `B2B_Capex_Durable` được đánh giá **trước** `Gift_Proxy` trong `CASE`, nên Card 10 ở Stage 1 (`buyer_type_proxy = 'B2B_Capex_Durable'`) không bao giờ bị rò rỉ text review dù dùng chung `buyer_type_proxy`. Ở `t0_post_review`, lọc `review_answer_ts <= as_of_date` và bỏ `has_review_before_purchase`.
- **Vấn đề M1 liên quan:** `EDA-OLI-01-040` (mua nhiều cái cùng SKU tách thành nhiều dòng `order_item_id`), `EDA-NUL-01-006` (58,7% bình luận trống nên `Gift_Proxy` chỉ là cận dưới).

---

### Card 4 — `pg1_basket_archetype`
- **Tên:** `pg1_basket_archetype`
- **Định nghĩa:** Cấu trúc giỏ hàng của **toàn bộ lần mua 1 (`purchase_group_id = 1`, gồm cả đơn tách giỏ `<= 24 giờ`)**. Phân biệt 5 dạng: `Multi_Seller_Or_Split_Cart` (`2,94%`, OR `1,82`), `Same_SKU_Bulk_3Plus` (`2,90%`, OR `1,83`), `Multi_SKU_Single_Seller` (`2,36%`), `Same_SKU_Pair_2` (`1,90%`), `Single_Item` (`1,73%`).
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.orders (order_id, customer_unique_id, order_purchase_ts, order_delivered_ts)`, `silver.order_items (order_id, order_item_id, product_id, seller_id)`.
- **Công thức SQL:**
  ```sql
  CASE
    WHEN pg1_distinct_sellers >= 2 OR pg1_n_orders >= 2 THEN 'Multi_Seller_Or_Split_Cart'
    WHEN pg1_distinct_products >= 2 THEN 'Multi_SKU_Single_Seller'
    WHEN pg1_item_count >= 3 AND pg1_distinct_products = 1 THEN 'Same_SKU_Bulk_3Plus'
    WHEN pg1_item_count = 2 AND pg1_distinct_products = 1 THEN 'Same_SKU_Pair_2'
    ELSE 'Single_Item'
  END AS pg1_basket_archetype
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'`.
- **Dùng được cho khách mới:** Có (100% tại `t0_delivery`).
- **Kiểm tra leak:** Gộp đơn chỉ trong khoảng 24 giờ đầu tiên (`pg_num = 1`), không dùng đơn mua lần 2 trở đi. Kiểm chứng đơn biến 90d đạt `p = 1,10e-05`.
- **Vấn đề M1 liên quan:** `EDA-OLI-04-007` (đơn tách giỏ `<= 24h` không phải lần mua lại thật), `EDA-OLI-01-040` (số lượng món = số dòng `order_item_id`).

---

### Card 5 — `pg1_price_tier_in_category`
- **Tên:** `pg1_price_tier_in_category`
- **Định nghĩa:** Mức giá tương đối của món đắt nhất trong lần mua 1 so với trung vị giá lịch sử (năm 2017) của chính danh mục đó: `Budget_<0.7x`, `Mid_0.7-1.5x`, `Premium_>1.5x`. Dùng làm proxy sức mua tương đối trong cùng ngành (do dữ liệu không có thu nhập).
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.order_items (order_id, price, product_id)`, `silver.products (product_id, product_category_name_en)`.
- **Công thức SQL:**
  ```sql
  -- cat_ref_med: trung vị giá tính CHỈ trên các đơn PG1 giao <= '2017-12-31'
  CASE
    WHEN pg1_main_item_price / COALESCE(cat_ref_med.median_price, global_ref.median_price) < 0.7 THEN 'Budget_<0.7x'
    WHEN pg1_main_item_price / COALESCE(cat_ref_med.median_price, global_ref.median_price) <= 1.5 THEN 'Mid_0.7-1.5x'
    ELSE 'Premium_>1.5x'
  END AS pg1_price_tier_in_category
  ```
- **Giá trị khi chưa có đơn:** NULL.
- **Dùng được cho khách mới:** Có (100% tại `t0_delivery`).
- **Kiểm tra leak:** Tham chiếu `cat_ref_med` cố định từ kỳ huấn luyện `<= 2017-12-31` nên **không** rò rỉ phân phối giá tương lai năm 2018. *Lưu ý nghiệp vụ:* Bản thân `price_tier` phẳng về xác suất quay lại (`1,68%–1,87%`), nên **không** đưa vào điểm số xác suất mua lần 2; chỉ dùng để định cỡ giỏ / gợi ý dòng sản phẩm.
- **Vấn đề M1 liên quan:** `EDA-OLI-01-003` (phải gộp về mức đơn trước khi nối), `EDA-NUL-01-053` (fallback `global_ref.median_price` khi thiếu danh mục).

---

### Card 6 — `geo_urban_tier`
- **Tên:** `geo_urban_tier`
- **Định nghĩa:** Phân tầng đô thị Brazil từ `customer_city_norm` (đã bỏ dấu và khoảng trắng ở tầng Silver): `1_SP_Capital` (`2,35%`, OR `1,42`), `2_RJ_Capital` (`2,05%`, OR `1,35`), `3_Other_Capital` (`1,66%`, gồm 25 thủ phủ bang còn lại), `4_Interior` (`1,67%`, chiếm `63,4%` lượng khách).
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.orders (customer_city_norm, customer_state)`.
- **Công thức SQL:**
  ```sql
  CASE
    WHEN pg1_city_norm = 'saopaulo' THEN '1_SP_Capital'
    WHEN pg1_city_norm = 'riodejaneiro' THEN '2_RJ_Capital'
    WHEN pg1_city_norm IN (
      'belohorizonte','brasilia','curitiba','portoalegre','salvador','recife',
      'fortaleza','goiania','belem','manaus','florianopolis','vitoria','natal',
      'joaopessoa','maceio','campogrande','cuiaba','teresina','saoluis','aracaju',
      'portovelho','macapa','palmas','boavista','riobranco'
    ) THEN '3_Other_Capital'
    ELSE '4_Interior'
  END AS geo_urban_tier
  ```
- **Giá trị khi chưa có đơn:** Lấy từ `silver.customers.customer_city_norm` của đơn đầu tiên (mọi trạng thái).
- **Dùng được cho khách mới:** Có (100%).
- **Kiểm tra leak:** Địa chỉ cố định tại thời điểm đặt đơn đầu tiên.
- **Vấn đề M1 liên quan:** `EDA-DIS-03-005`, `EDA-DIS-03-027` (khác dấu/cách viết thành phố đã được xử lý bằng `customer_city_norm` ở Silver).

---

### Card 7 — `review_response_speed_tier` *(Phát hiện đột phá NB05)*
- **Tên:** `review_response_speed_tier`
- **Định nghĩa:** Số giờ từ lúc hệ thống gửi khảo sát (`review_creation_dt`) đến lúc khách trả lời (`review_answer_ts`) của lần mua 1 — proxy xác định cho **mức độ nhạy/mở kênh email/push** của khách:
  - `UltraFast_<=12h` (`1,33%`), `Responsive_12-72h` (**`1,86%`**, chiếm `68,8%` khách, **OR đa biến = `1,43`, `p < 0,0001`**), `Slow_3-7d` (`1,33%`), `Dormant_>7d` (`1,15%`), `No_Review` (`1,27%`).
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.order_reviews (order_id, review_creation_dt, review_answer_ts, is_latest_order_review, has_review_before_purchase)`.
- **Công thức SQL:**
  ```sql
  -- resp_hours = MIN(EXTRACT(EPOCH FROM (review_answer_ts - review_creation_dt::timestamp)) / 3600.0)
  CASE
    WHEN pg1_review_ts IS NULL THEN 'No_Review'
    WHEN resp_hours <= 12 THEN 'UltraFast_<=12h'
    WHEN resp_hours <= 72 THEN 'Responsive_12-72h'
    WHEN resp_hours <= 168 THEN 'Slow_3-7d'
    ELSE 'Dormant_>7d'
  END AS review_response_speed_tier
  ```
- **Giá trị khi chưa có đơn:** `'No_Review'`.
- **Dùng được cho khách mới:** Có, nhưng **chỉ sẵn sàng ở mốc `t0_post_review` (Day 14+)**. *Không* dùng tại `t0_delivery`.
- **Kiểm tra leak:** Bắt buộc lọc `review_answer_ts <= as_of_date` và `NOT has_review_before_purchase`; khi chạy chấm điểm phải dùng cho các khách **chưa** phát sinh đơn mua lần 2 trước `pg1_review_ts` (thực tế **`93,58%`** khách quay lại 180d mua sau khi trả lời review).
- **Vấn đề M1 liên quan:** `EDA-OLI-03-008` (nhiều review trên 1 đơn → lấy review trả lời muộn nhất), `EDA-OLI-03-020` (bỏ 64 review trước ngày mua), `EDA-OLI-03-041` (khảo sát gửi theo ngày hẹn giao → giữ và dùng `review_creation_dt` chuẩn).

---

### Card 8 — `voc_engagement_tier`
- **Tên:** `voc_engagement_tier`
- **Định nghĩa:** Tổ hợp điểm sao (`review_score`) và hành vi viết chữ (`review_comment_message` không rỗng) ở lần mua 1:
  - `Vocal_Promoter` (`4–5★ + chữ`, `1,90%`), `Silent_Promoter` (`4–5★`, `1,66%`), `Passive_3Star` (`1,66%`), `Silent_Detractor` (`1–2★ im lặng`, `1,82%`), `Vocal_Detractor` (`1–2★ + chữ`, **`1,21%`**, **OR đa biến = `0,69`, `p = 0,0108`**), `No_Review`.
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.order_reviews (order_id, review_score, review_comment_message, review_answer_ts, has_review_before_purchase)`.
- **Công thức SQL:**
  ```sql
  CASE
    WHEN pg1_review_score IS NULL THEN 'No_Review'
    WHEN pg1_review_score >= 4 AND pg1_has_comment THEN 'Vocal_Promoter'
    WHEN pg1_review_score >= 4 THEN 'Silent_Promoter'
    WHEN pg1_review_score = 3 THEN 'Passive_3Star'
    WHEN pg1_review_score <= 2 AND NOT pg1_has_comment THEN 'Silent_Detractor'
    ELSE 'Vocal_Detractor'
  END AS voc_engagement_tier
  ```
- **Giá trị khi chưa có đơn:** `'No_Review'`.
- **Dùng được cho khách mới:** Có, chỉ tại mốc `t0_post_review`.
- **Kiểm tra leak:** Lọc `review_answer_ts <= as_of_date` & `NOT has_review_before_purchase`. *Cảnh báo drift M3:* tỷ lệ viết bình luận giảm từ **`42,8%` (2017Q1) xuống `35,9%` (2018Q3)** nên phải giám sát PSI/tỷ lệ theo tháng trước khi so sánh giữa 2 năm.
- **Vấn đề M1 liên quan:** `EDA-NUL-01-006` (58,7% trống nội dung), `EDA-TYP-01-069` (16 ô thiếu ẩn đã chuyển null ở Silver), `EDA-OLI-03-020`.

---

### Card 9 — `voc_repeat_intent_flag`
- **Tên:** `voc_repeat_intent_flag`
- **Định nghĩa:** Cờ nhị phân (regex xác định tiếng Bồ Đào Nha đã bỏ dấu, không dùng LLM) nhận diện bình luận thể hiện ý định quay lại/khen mạnh (`voltar a comprar`, `comprarei novamente`, `super recomendo`, `excelente`, `adorei`, `perfeito`). Bản siết chặt đã loại các gốc từ thì quá khứ dễ dính phàn nàn (`sempre compr`, `ja comprei`, `segunda compra`, `outra vez` đứng riêng), thêm ranh giới từ `\m...\M` và loại trừ phủ định (`jamais`, `nem pensar`, `nunca mais`, `dificilmente volt`, `evitarei compr`), đồng thời **khóa cứng điều kiện `pg1_review_score >= 4`** để đánh giá `Passive_3Star` và `1–2★` không bao giờ nhận `Has_Repeat_Intent_KW` hay cộng `+1` ở Card 11.
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.order_reviews (review_score, review_comment_message, review_answer_ts, has_review_before_purchase)`.
- **Công thức SQL:**
  ```sql
  CASE
    WHEN pg1_review_score >= 4
     AND pg1_comment_norm ~ '\m(volt(ar|arei|aremos|o)\s+a\s+compr[[:alnum:]_]*|compr(arei|ar|aria|o)\s+novamente|compr(arei|ar|aria)\s+(outra\s+vez|mais\s+vezes)|mais\s+vezes|fideliz[[:alnum:]_]*|pretendo\s+compr[[:alnum:]_]*|proxima\s+compra|super\s+recomendo|excelente|adorei|perfeit[oa]s?)\M'
     AND pg1_comment_norm !~ '\m(nao\s+([[:alnum:]_]+\s+){0,2}(volt|compr|pretend|recomend)[[:alnum:]_]*|nunca\s+mais|jamais|nem\s+pensar|dificilmente\s+volt[[:alnum:]_]*|evitarei\s+compr[[:alnum:]_]*)\M'
      THEN 'Has_Repeat_Intent_KW'
    ELSE 'No_KW'
  END AS voc_repeat_intent_flag
  ```
- **Giá trị khi chưa có đơn:** `'No_KW'`.
- **Dùng được cho khách mới:** Có, chỉ tại mốc `t0_post_review`.
- **Kiểm tra leak:** Lọc `review_answer_ts <= as_of_date` và `NOT has_review_before_purchase`. *Lưu ý thống kê:* Trong hồi quy đa biến NB05, `voc_repeat_kw` đều **không có ý nghĩa thống kê** cả **trước khi siết (`OR = 1,080, p = 0,617`)** lẫn **sau khi siết (`OR = 1,030 [0,748–1,418], p = 0,8565`)**; việc khóa `pg1_review_score >= 4` loại bỏ hoàn toàn `104` ca `Passive_3Star` và `135` ca `1–2★` khớp nhầm — lưu ý `pg1_comment_norm` chỉ đọc `review_comment_message` (khác với NB06 ghép `title || ' ' || message`) và `104` / `135` là số khách hàng PG1 ở NB05 (so với `32` / `103` ở mức review trong NB06) — dùng tốt nhất để cá nhân hóa nội dung/mời referral hơn là chấm điểm CR độc lập.
- **Vấn đề M1 liên quan:** `EDA-NUL-01-006`, `EDA-TYP-01-039` (đã trim ở Silver).

---

### Card 10 — `repeat_approach_tier_delivery` (Stage 1 Scorecard — Day 0–7)
- **Tên:** `repeat_approach_tier_delivery`
- **Định nghĩa:** Nhãn phân tầng tiếp cận CRM **ngay sau khi giao thành công lần 1 (Day 0–7)** bằng bảng điểm số nguyên đơn giản:
  - `+2`: `pg1_basket_archetype IN ('Multi_Seller_Or_Split_Cart', 'Multi_SKU_Single_Seller', 'Same_SKU_Bulk_3Plus')`
  - `+1`: `pg1_basket_archetype = 'Same_SKU_Pair_2'`
  - `+1`: `customer_sector IN ('Personal_Care_Consumables', 'Home_Living_DIY')`
  - `+1`: `customer_state = 'SP'`
  - `+1`: `shopping_clock_segment = 'LateNight_23-05'` (T2–T6, giờ 23–05)
  - `-2`: `buyer_type_proxy = 'B2B_Capex_Durable' OR customer_sector = 'Automotive'`
  - Tầng: `>= 3 → Tier_1_Hot_Priority` | `2 → Tier_2_Warm_Nurture` | `0..1 → Tier_3_Standard_LowTouch` | `< 0 → Tier_4_Suppress_Low_Yield`.
- **Granularity:** `customer_unique_id`.
- **Nguồn:** Dẫn xuất từ Card 1, 3, 4 và `silver.orders (customer_state, order_purchase_ts)`.
- **Công thức SQL:**
  ```sql
  WITH scored AS (
    SELECT
      customer_unique_id,
      (CASE WHEN pg1_basket_archetype IN ('Multi_Seller_Or_Split_Cart', 'Multi_SKU_Single_Seller', 'Same_SKU_Bulk_3Plus') THEN 2
            WHEN pg1_basket_archetype = 'Same_SKU_Pair_2' THEN 1 ELSE 0 END)
      + (CASE WHEN customer_sector IN ('Personal_Care_Consumables', 'Home_Living_DIY') THEN 1 ELSE 0 END)
      + (CASE WHEN pg1_state = 'SP' THEN 1 ELSE 0 END)
      + (CASE WHEN shopping_clock_segment = 'LateNight_23-05' THEN 1 ELSE 0 END)
      - (CASE WHEN buyer_type_proxy = 'B2B_Capex_Durable' OR customer_sector = 'Automotive' THEN 2 ELSE 0 END) AS s1_score
    FROM _pg1_signals
  )
  SELECT
    customer_unique_id,
    s1_score,
    CASE
      WHEN s1_score >= 3 THEN 'Tier_1_Hot_Priority'
      WHEN s1_score = 2 THEN 'Tier_2_Warm_Nurture'
      WHEN s1_score >= 0 THEN 'Tier_3_Standard_LowTouch'
      ELSE 'Tier_4_Suppress_Low_Yield'
    END AS repeat_approach_tier_delivery
  FROM scored;
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'`.
- **Dùng được cho khách mới:** Có (100% tại thời điểm `order_delivered_ts`).
- **Kiểm tra leak:** **ĐÃ kiểm chứng strict Out-of-Time 90d (2017 → 2018 H1, `N = 33.389`, `p < 1e-12`):** `Tier_1_Hot_Priority` (`6,0%` khách) đạt **`2,46%` (`2,30×` nền, bắt `13,7%` tổng khách quay lại)**; `Tier_1 + Tier_2` (`25,6%` khách) bắt **`35,8%`**.
- **Vấn đề M1 liên quan:** `EDA-OLI-04-007`, `EDA-OLI-01-040`, `EDA-NUL-01-053`.

---

### Card 11 — `repeat_approach_tier_post_review` (Stage 2 Scorecard — Day 14+)
- **Tên:** `repeat_approach_tier_post_review`
- **Định nghĩa:** Nhãn phân tầng tiếp cận CRM **sau khi khách trả lời đánh giá lần 1 (Day 14+)**. Tách riêng nhóm **`Tier_4B_CSKH_Recovery`** (`Vocal_Detractor`) sang luồng chăm sóc dịch vụ (không gửi khuyến mãi bán chéo), còn lại cộng thêm `+1` cho `Responsive_12-72h`, `+1` cho `Vocal_Promoter`, và `+1` cho `Has_Repeat_Intent_KW` (**chỉ áp dụng cho `Vocal_Promoter` (`review_score >= 4`), không bao giờ cộng cho `Passive_3Star`**) vào `s1_score`:
  - `score >= 4 → Tier_1_Hot_Priority` | `2..3 → Tier_2_Warm_Nurture` | `0..1 → Tier_3_Standard_LowTouch` | `< 0 → Tier_4A_Suppress_Low_Yield`.
- **Granularity:** `customer_unique_id`.
- **Nguồn:** Dẫn xuất từ Card 7, 8, 9, 10.
- **Công thức SQL:**
  ```sql
  WITH s2 AS (
    SELECT
      customer_unique_id,
      voc_engagement_tier,
      s1_score
      + (CASE WHEN review_response_speed_tier = 'Responsive_12-72h' THEN 1 ELSE 0 END)
      + (CASE WHEN voc_engagement_tier = 'Vocal_Promoter' THEN 1 ELSE 0 END)
      + (CASE WHEN voc_engagement_tier = 'Vocal_Promoter' AND voc_repeat_intent_flag = 'Has_Repeat_Intent_KW' THEN 1 ELSE 0 END) AS s2_score
    FROM _pg1_signals
  )
  SELECT
    customer_unique_id,
    CASE
      WHEN voc_engagement_tier = 'Vocal_Detractor' THEN 'Tier_4B_CSKH_Recovery'
      WHEN s2_score >= 4 THEN 'Tier_1_Hot_Priority'
      WHEN s2_score >= 2 THEN 'Tier_2_Warm_Nurture'
      WHEN s2_score >= 0 THEN 'Tier_3_Standard_LowTouch'
      ELSE 'Tier_4A_Suppress_Low_Yield'
    END AS repeat_approach_tier_post_review
  FROM s2;
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'`.
- **Dùng được cho khách mới:** Có (dành cho khách chưa mua lần 2 tại thời điểm sau review).
- **Kiểm tra leak:** **ĐÃ kiểm chứng strict Out-of-Time 90d (2017 → 2018 H1, `p < 1e-12`):** `Tier_1_Hot_Priority` (`8,55%` khách, `2.845`) đạt **`2,18%` (`2,33×` nền, bắt `19,9%` tổng khách quay lại)**; `Tier_4B_CSKH_Recovery` (`12,0%` khách) giữ nguyên **`0,60%` (`0,64×` nền)**, củng cố định hướng tách luồng CSKH (cần A/B holdout để đo ROI nhân quả).
- **Vấn đề M1 liên quan:** `EDA-OLI-03-008`, `EDA-OLI-03-020`, `EDA-NUL-01-006`.

---

### Card 12 — `canceled_first_order_recovery_flag`
- **Tên:** `canceled_first_order_recovery_flag`
- **Định nghĩa:** Cờ đánh dấu khách có **nỗ lực đặt hàng đầu tiên bị `canceled`** (riêng biệt khỏi mẫu số đơn đã giao) để kích hoạt luồng cứu đơn nóng. Bằng chứng dữ liệu: nhóm này quay lại mua thành công sau `> 24h` trong 180d ở mức **`3,00%` (`11/367`, `1,54×` nền `delivered` `1,94%`)**, ngược hẳn với `unavailable` (`0,77%`) và `processing` (`0,37%`).
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.orders (customer_unique_id, order_id, order_status, order_purchase_ts)`.
- **Công thức SQL:**
  ```sql
  WITH first_attempt AS (
    SELECT
      customer_unique_id,
      order_status,
      ROW_NUMBER() OVER (PARTITION BY customer_unique_id ORDER BY order_purchase_ts ASC, order_id ASC) AS rn
    FROM silver_orders
    WHERE order_purchase_ts BETWEEN TIMESTAMP '2017-01-01 00:00:00' AND TIMESTAMP '2018-08-31 23:59:59'
  )
  SELECT
    customer_unique_id,
    (order_status = 'canceled') AS canceled_first_order_recovery_flag
  FROM first_attempt
  WHERE rn = 1;
  ```
- **Giá trị khi chưa có đơn:** `false`.
- **Dùng được cho khách mới:** Có (nhắm thẳng nhóm chưa có đơn giao `no_completed_order`).
- **Kiểm tra leak:** Chỉ đọc nỗ lực đặt hàng đầu tiên `<= as_of_date`. *Cảnh báo bất thường:* Tháng `08/2018` có 53 đơn hủy GĐ1 dùng `96,2%` voucher (xem NB04 Mục 7) — Agent phải kiểm tra tháng và giai đoạn hủy trước khi tự động gửi mã giảm giá.
- **Vấn đề M1 liên quan:** `EDA-OLI-01-009` (164 đơn `canceled` và 603 đơn `unavailable` không có `order_items`), `EDA-OLI-02-030` (6 đơn `canceled` nhưng có ngày giao).

---

### Card 13 — `seller_customer_km_tier` *(Phát hiện OOT mạnh nhất sau NB05)*
- **Tên:** `seller_customer_km_tier`
- **Định nghĩa:** Phân tầng khoảng cách địa lý thực (Haversine, km) giữa người bán chính (`pg1_main_seller_zip`) và khách hàng (`pg1_customer_zip`) dựa trên toạ độ trung vị đã làm sạch của `silver.dim_geolocation`: `0-50km_Local`, `50-200km_Near`, `200-500km_Mid`, `500-1000km_Far`, `1000+km_VeryFar`, `Missing_Geo`. Thay thế tốt hơn cờ thô `same_state` (nhiều thành phố nội địa SP cách nhau >500 km trong khi thị trấn giáp ranh khác bang chỉ cách ~20 km).
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.customers (customer_id, customer_zip_code_prefix)`, `silver.sellers (seller_id, seller_zip_code_prefix)`, `silver.dim_geolocation (zip_code_prefix, lat, lng)`.
- **Công thức SQL:**
  ```sql
  WITH dist AS (
    SELECT
      b.customer_unique_id,
      CASE
        WHEN gc.lat IS NULL OR gc.lng IS NULL OR gs.lat IS NULL OR gs.lng IS NULL THEN NULL
        ELSE 2.0 * 6371.0088 * ASIN(
          SQRT(
            LEAST(
              1.0,
              GREATEST(
                0.0,
                POWER(SIN(RADIANS(gs.lat - gc.lat) / 2.0), 2)
                + COS(RADIANS(gc.lat)) * COS(RADIANS(gs.lat))
                  * POWER(SIN(RADIANS(gs.lng - gc.lng) / 2.0), 2)
              )
            )
          )
        )
      END AS seller_customer_km
    FROM _pg1_base b
    LEFT JOIN silver.dim_geolocation gc ON gc.zip_code_prefix = b.pg1_customer_zip
    LEFT JOIN silver.dim_geolocation gs ON gs.zip_code_prefix = b.pg1_main_seller_zip
  )
  SELECT
    customer_unique_id,
    ROUND(seller_customer_km::numeric, 1) AS seller_customer_km,
    CASE
      WHEN seller_customer_km IS NULL THEN 'Missing_Geo'
      WHEN seller_customer_km <= 50 THEN '0-50km_Local'
      WHEN seller_customer_km <= 200 THEN '50-200km_Near'
      WHEN seller_customer_km <= 500 THEN '200-500km_Mid'
      WHEN seller_customer_km <= 1000 THEN '500-1000km_Far'
      ELSE '1000+km_VeryFar'
    END AS seller_customer_km_tier
  FROM dist;
  ```
- **Giá trị khi chưa có đơn:** `'Missing_Geo'` (hoặc `'no_completed_order'` ở bảng khách hàng đầy đủ).
- **Dùng được cho khách mới:** Có (100% tại `t0_delivery`).
- **Kiểm tra leak:** Cả 2 mã ZIP đều cố định tại thời điểm đặt đơn lần 1. **Đã qua 3 cổng kiểm định thống nhất NB07 trên `BASE_DELIV` (`PG1 = 93.039`, `180d = 52.333`, `90d = 73.081`, nền `90d OOT AUC = 0,5647`):**
  - Đơn biến: `180d p = 0,0056` (`IV = 0,0191`), `90d p = 0,0014` (`IV = 0,0246`).
  - Đơn điệu ở **cả 2 năm**: `0-50km_Local` (`180d = 2,18%`, `90d 2017 = 1,29% → 2018 H1 = 1,53%`) vs `1000+km_VeryFar` (`180d = 1,34%`, `90d 2017 = 0,96% → 2018 H1 = 0,74%`, **chênh `2,08×` ở 2018 H1**).
  - Đa biến (đã kiểm soát `BASE_DELIV` gồm `SP/RJ Capital`): `1000+km_VeryFar` **`OR = 0,78 (p = 0,0973)`** so với `0-50km_Local`.
  - **Strict 90d OOT:** `AUC 0,5647 → 0,5729` (**`Δ = +0,0082`** — mức tăng OOT đơn lẻ lớn nhất trong các biến đa phân tầng ở `t0_delivery`). Biến tương tác **`local_consumable_fit`** (`<100km × Consumable/Home/Family`, `180d = 2,56%` vs `1,73%`) đạt `180d p = 0,000115`, `90d p = 9e-06`, **OOT `AUC 0,5647 → 0,5727 (Δ = +0,0080)`**.
  - *Lưu ý độ hạt địa lý:* Toạ độ dùng trung vị theo đầu mã bưu chính 5 chữ số (`~0,3%` thiếu trên toàn tập / `0,51%` `Missing_Geo` ở mẫu 180d và độ phân giải thô hơn ở vùng nông thôn) có tương quan cấu trúc với mức độ tập trung nguồn cung tại São Paulo (`70,7%` đơn hàng).
- **Vấn đề M1 liên quan:** `EDA-DIS-03-004` (ZIP có số 0 đứng đầu → giữ `String(5)`), `EDA-GEO` (261.831 dòng trùng + toạ độ ngoài Brazil; `silver.dim_geolocation` đã lọc bbox trước → dedup → median, giữ 11 điểm Fernando de Noronha).

---

### Card 14 — `pg1_product_photos_tier` *(Proxy danh mục chuẩn hoá vs. hàng chọn lọc)*
- **Tên:** `pg1_product_photos_tier`
- **Định nghĩa:** Phân nhóm số lượng ảnh sản phẩm của món chính lần mua 1 (`pg1_main_product_id`, `product_photos_qty`): `1_Photo`, `2-3_Photos`, `4+_Photos`, `Missing`.
  - **Lưu ý diễn giải bắt buộc:** *Không* kết luận "ít ảnh hơn làm khách quay lại nhiều hơn". Nhóm `1_Photo` tập trung hàng tiêu chuẩn/bổ sung (`bed_bath_table` `14,20%`, `health_beauty` `11,68%`, `sports_leisure` `8,59%`, `computers_accessories` `8,04%`, `furniture_decor` `5,53%`), còn `4+_Photos` nghiêng về hàng thiết kế/bền/quà tặng (`sports_leisure` `8,64%`, `furniture_decor` `8,58%`, `telephony` `7,50%`, `housewares` `6,69%`, `watches_gifts` `6,32%`). Đây là **proxy phân biệt danh mục hàng tiêu chuẩn/catalog lớn với hàng chọn lọc mua 1 lần** bên trong từng sector.
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.order_items (order_id, product_id, price)`, `silver.products (product_id, product_photos_qty)`.
- **Công thức SQL:**
  ```sql
  SELECT
    b.customer_unique_id,
    CASE
      WHEN p.product_photos_qty IS NULL THEN 'Missing'
      WHEN p.product_photos_qty = 1 THEN '1_Photo'
      WHEN p.product_photos_qty BETWEEN 2 AND 3 THEN '2-3_Photos'
      ELSE '4+_Photos'
    END AS pg1_product_photos_tier
  FROM _pg1_base b
  LEFT JOIN silver.products p ON p.product_id = b.pg1_main_product_id;
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'` (`'Missing'` khi sản phẩm thiếu thuộc tính mô tả — trùng 610 sản phẩm thiếu danh mục).
- **Dùng được cho khách mới:** Có (100% tại `t0_delivery`).
- **Kiểm tra leak:** Thuộc tính catalog tĩnh của món lần mua 1. **Đã qua 3 cổng kiểm định thống nhất NB07 (`90d OOT 2017 → 2018 H1`, nền `BASE_DELIV = 0,5647`):**
  - Đơn biến: `180d p = 0,00048` (`IV = 0,0190`), `90d p = 0,00106` (`IV = 0,0198`).
  - Ổn định ở cả 2 năm: `1_Photo` (`180d = 2,05%`, `90d 2017 = 1,36% → 2018 H1 = 1,19%`) > `2-3_Photos` (`180d = 1,58%`, `1,02% → 1,06%`) > `4+_Photos` (`180d = 1,57%`, `0,97% → 0,84%`).
  - Đa biến (kiểm soát đủ `BASE_DELIV`): `2-3_Photos` **`OR = 0,77 (p = 0,0007)`** và `4+_Photos` **`OR = 0,77 (p = 0,0067)`** so với `1_Photo`.
  - **Strict 90d OOT:** `AUC 0,5647 → 0,5723` (**`Δ = +0,0076`**).
  - *Ghi chú đối chiếu công thức:* SQL của Card 14 lấy ảnh của `pg1_main_product_id`; bản sàng lọc đơn biến ở NB05 dùng trung bình ảnh toàn giỏ `pg1_avg_photos` (`180d p = 0,00037`, `IV = 0,0196`, 90d OOT `0,5727`, `Δ = +0,0080`) — cả hai cho kết quả tương đương.
- **Vấn đề M1 liên quan:** `EDA-NUL-01-053` (610 sản phẩm thiếu cả danh mục và mô tả/ảnh → giữ nhãn `'Missing'`, không điền 0).

---

### Card 15 — `pg1_sku_rolling90d_hot` *(Độ nóng SKU trong 90 ngày liền trước — `t0_delivery`)*
- **Tên:** `pg1_sku_rolling90d_hot`
- **Định nghĩa:** Số lượng đơn hàng giao hợp lệ **liền trước** trong cửa sổ lăn 90 ngày (`[pg1_purchase_ts - 90d, pg1_purchase_ts)`) của sản phẩm chính lần mua 1 (`pg1_main_product_id`), phân 4 bậc: `0_Cold_LongTail` (`39,50%`), `1-2_Low` (`23,20%`), `3-9_Mid` (`19,89%`), `10+_Hot_PromoSKU` (`17,40%`).
  - *Diễn giải quan sát:* Nhóm `10+_Hot_PromoSKU` có tỷ lệ quay lại thấp hơn rõ rệt (`1,47%` vs `2,04%`); top 5 ngành của nhóm `10+_Hot_PromoSKU` là `health_beauty` (`13,11%`), `computers_accessories` (`9,92%`), `watches_gifts` (`9,78%`), `garden_tools` (`9,67%`), `bed_bath_table` (`9,47%`) — phản ánh các SKU bán chạy theo đợt/khuyến mãi thu hút tỷ trọng cao khách mua 1 lần.
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.orders (order_id, order_status, order_purchase_ts, order_delivered_ts, items_price_total)`, `silver.order_items (order_id, product_id)`.
- **Công thức SQL:**
  ```sql
  WITH delivered_order_products AS (
    SELECT DISTINCT
      o.order_id,
      o.order_purchase_ts,
      oi.product_id
    FROM silver.orders o
    JOIN silver.order_items oi ON oi.order_id = o.order_id
    WHERE o.order_status = 'delivered'
      AND o.order_delivered_ts <= DATE '2018-08-31'
      AND o.items_price_total > 0
  ),
  sku_hist AS (
    SELECT
      b.customer_unique_id,
      COUNT(d.order_id) AS sku_prior_90d_orders
    FROM _pg1_base b
    LEFT JOIN delivered_order_products d
      ON d.product_id = b.pg1_main_product_id
     AND d.order_purchase_ts >= b.pg1_purchase_ts - INTERVAL '90 days'
     AND d.order_purchase_ts < b.pg1_purchase_ts
    GROUP BY b.customer_unique_id
  )
  SELECT
    customer_unique_id,
    sku_prior_90d_orders,
    CASE
      WHEN sku_prior_90d_orders = 0 THEN '0_Cold_LongTail'
      WHEN sku_prior_90d_orders <= 2 THEN '1-2_Low'
      WHEN sku_prior_90d_orders <= 9 THEN '3-9_Mid'
      ELSE '10+_Hot_PromoSKU'
    END AS pg1_sku_rolling90d_hot
  FROM sku_hist;
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'` (với SKU lần đầu xuất hiện trong 90 ngày trước đó: `'0_Cold_LongTail'`).
- **Dùng được cho khách mới:** Có (100% tại `t0_delivery`).
- **Kiểm tra leak:** Chỉ đếm đơn có `d.order_purchase_ts < b.pg1_purchase_ts` (loại bỏ chính đơn hiện tại và các đơn cùng dấu thời gian). **Đã qua 3 cổng kiểm định NB07 (`BASE_DELIV`, `90d OOT AUC = 0,5647`):**
  - Đơn biến: `180d p = 0,0017` (`IV = 0,0165`), `90d p = 0,0135` (`IV = 0,0134`).
  - Nhất quán qua 2 năm: `0_Cold_LongTail` (`180d = 2,04%`, `90d 2017 = 1,30% → 2018 H1 = 1,20%`) > `1-2_Low` (`1,80%`, `1,05% → 1,20%`) > `3-9_Mid` (`1,59%`, `1,13% → 1,01%`) > `10+_Hot_PromoSKU` (`1,47%`, `1,02% → 0,83%`).
  - Đa biến (180d, `10+_Hot_PromoSKU`): không kèm `month_idx` đạt **`OR = 0,77 (p = 0,0062)`**; khi kiểm soát thêm xu hướng lịch `month_idx` vẫn giữ nguyên **`OR = 0,78 (p = 0,0112)`**.
  - **Strict 90d OOT:** Cờ nhị phân `10+_Hot_PromoSKU` đạt `AUC 0,5647 → 0,5730` (**`Δ = +0,0083`**); đủ 4 bậc đạt `0,5698` (**`Δ = +0,0051`**).
- **Vấn đề M1 liên quan:** `EDA-OLI-01-040` (nhiều dòng `order_item_id` cùng `product_id` trong 1 đơn → khử trùng `(order_id, product_id)` trước khi đếm), `EDA-REL-01-026`.

---

### Card 16 — `pg1_seller_cat_breadth_tier` *(Độ rộng danh mục lịch sử của nhà bán — `t0_delivery`)*
- **Tên:** `pg1_seller_cat_breadth_tier`
- **Định nghĩa:** Số lượng danh mục tiếng Anh phân biệt (loại trừ `NULL` và `'unknown'`) mà người bán chính (`pg1_main_seller_id`) **đã bán trước `pg1_purchase_ts`** trên các đơn giao hợp lệ: `0_New_Seller` (`4,13%`), `1_Specialist` (`30,10%`), `2-3_Focused` (`36,37%`), `4+_MultiCat` (`29,41%`).
  - *Tương phản với `seller_sku_breadth_tier`:* Trong khi tổng số SKU lịch sử của người bán không có tín hiệu (`180d p = 0,1708`, OOT `Δ = -0,0021`), độ rộng danh mục phân tách rõ người bán chuyên ngành (`1_Specialist`, `180d = 1,98%`) khỏi người bán đa ngành/tạp hóa (`4+_MultiCat`, `180d = 1,56%`).
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.orders (order_id, order_status, order_purchase_ts, order_delivered_ts, items_price_total)`, `silver.order_items (order_id, seller_id, product_id)`, `silver.products (product_id, product_category_name_en)`.
- **Công thức SQL:**
  ```sql
  SELECT
    b.customer_unique_id,
    sc.prior_seller_cats,
    CASE
      WHEN sc.prior_seller_cats = 0 THEN '0_New_Seller'
      WHEN sc.prior_seller_cats = 1 THEN '1_Specialist'
      WHEN sc.prior_seller_cats <= 3 THEN '2-3_Focused'
      ELSE '4+_MultiCat'
    END AS pg1_seller_cat_breadth_tier
  FROM _pg1_base b
  CROSS JOIN LATERAL (
    SELECT COUNT(DISTINCT p.product_category_name_en) AS prior_seller_cats
    FROM silver.order_items oi2
    JOIN silver.orders o2 ON o2.order_id = oi2.order_id
    JOIN silver.products p ON p.product_id = oi2.product_id
    WHERE oi2.seller_id = b.pg1_main_seller_id
      AND o2.order_status = 'delivered'
      AND o2.order_delivered_ts <= DATE '2018-08-31'
      AND o2.items_price_total > 0
      AND o2.order_purchase_ts < b.pg1_purchase_ts
      AND p.product_category_name_en IS NOT NULL
      AND p.product_category_name_en <> 'unknown'
  ) sc;
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'` (hoặc `'0_New_Seller'` khi người bán chưa có đơn lịch sử có danh mục xác định trước `pg1_purchase_ts`).
- **Dùng được cho khách mới:** Có (100% tại `t0_delivery`).
- **Kiểm tra leak:** Điều kiện `o2.order_purchase_ts < b.pg1_purchase_ts` chặn hoàn toàn rò rỉ tương lai. **Đã qua kiểm định NB07 (`BASE_DELIV`, `90d OOT AUC = 0,5647`):**
  - Đơn biến: `180d p = 0,0449` (`IV = 0,0089`), `90d p = 0,0863` (`IV = 0,0084`).
  - Xu hướng 2017 → 2018 H1: `1_Specialist` (`180d = 1,98%`, `90d 2017 = 1,22% → 2018 H1 = 1,10%`) vs `4+_MultiCat` (`180d = 1,56%`, `90d 2017 = 1,11% → 2018 H1 = 0,84%`).
  - Đa biến (180d, so với `1_Specialist`): **`4+_MultiCat OR = 0,80 (p = 0,0100)`** (`2-3_Focused OR = 0,91, p = 0,2589`; `0_New_Seller OR = 0,97, p = 0,8629`).
  - **Strict 90d OOT:** Cờ nhị phân `4+_MultiCat` đạt `AUC 0,5647 → 0,5732` (**`Δ = +0,0085`**); đủ 4 bậc đạt `0,5726` (**`Δ = +0,0079`**).
- **Vấn đề M1 liên quan:** `EDA-NUL-01-053` (loại `'unknown'` khi đếm danh mục), `EDA-REL-01-026`, `EDA-OLI-08-031`.

---

### Card 17 — `silent_friction_risk_tier` *(Phân tầng rủi ro ma sát thầm lặng — `t0_post_review`)*
- **Tên:** `silent_friction_risk_tier`
- **Định nghĩa:** Phân tầng ưu tiên tại mốc `t0_post_review` nhằm **phát hiện nhóm khách im lặng gặp ma sát giao vận hoặc phản hồi chậm** vốn bị `Vocal_Detractor` bỏ sót (`7` mức theo thứ tự ưu tiên):
  1. `Vocal_Detractor` (`8,98%`): 1–2★ có bình luận (`180d = 1,17%`).
  2. `Silent_LateDispatch_OnTime` (`4,33%`): không viết bình luận & không 1–2★, nhưng người bán giao cho hãng vận chuyển trễ hạn dù đơn đến tay khách đúng hẹn (`180d = 1,24%`).
  3. `Silent_BarelyOnTime` (`1,80%`): không viết bình luận & không 1–2★, giao sát hạn `0–3` ngày (`180d = 1,49%`).
  4. `Silent_SlowDormantResp` (`14,56%`): không viết bình luận & không 1–2★, phản hồi khảo sát chậm `> 72h` (`180d = 1,29%`).
  5. `Vocal_Promoter_Clean` (`27,97%`): 4–5★ có bình luận (`180d = 1,90%`).
  6. `Silent_Clean` (`32,26%`): 4–5★ không bình luận, không vướng ma sát trên (`180d = 1,87%`).
  7. `Other_Passive_NoRev` (`10,10%`): `Passive_3Star` / `No_Review` còn lại (`180d = 1,75%`).
- **Granularity:** `customer_unique_id`.
- **Nguồn:** `silver.orders (order_id, order_status, order_delivered_ts, order_estimated_ts, order_carrier_ts, has_timestamp_anomaly, is_delivered_late, items_price_total)`, `silver.order_items (order_id, shipping_limit_date)`, và Card 7 (`review_response_speed_tier`), Card 8 (`voc_engagement_tier`).
- **Công thức SQL:**
  ```sql
  WITH order_ship AS (
    SELECT
      o.order_id,
      o.has_timestamp_anomaly,
      o.order_carrier_ts,
      o.is_delivered_late,
      (o.order_estimated_ts::date - o.order_delivered_ts::date) AS early_days,
      MAX(oi.shipping_limit_date) AS max_shipping_limit_ts
    FROM silver.orders o
    JOIN silver.order_items oi ON oi.order_id = o.order_id
    WHERE o.order_status = 'delivered'
      AND o.order_delivered_ts <= DATE '2018-08-31'
      AND o.items_price_total > 0
    GROUP BY
      o.order_id,
      o.has_timestamp_anomaly,
      o.order_carrier_ts,
      o.is_delivered_late,
      o.order_estimated_ts,
      o.order_delivered_ts
  )
  SELECT
    b.customer_unique_id,
    CASE
      WHEN b.voc_engagement_tier = 'Vocal_Detractor' THEN 'Vocal_Detractor'
      WHEN b.voc_engagement_tier IN ('Silent_Promoter', 'Passive_3Star', 'No_Review')
       AND BOOL_OR(
         NOT os.has_timestamp_anomaly
         AND os.order_carrier_ts > os.max_shipping_limit_ts
         AND NOT os.is_delivered_late
       ) THEN 'Silent_LateDispatch_OnTime'
      WHEN b.voc_engagement_tier IN ('Silent_Promoter', 'Passive_3Star', 'No_Review')
       AND BOOL_OR(NOT os.has_timestamp_anomaly AND os.early_days BETWEEN 0 AND 3)
        THEN 'Silent_BarelyOnTime'
      WHEN b.voc_engagement_tier IN ('Silent_Promoter', 'Passive_3Star', 'No_Review')
       AND b.review_response_speed_tier IN ('Slow_3-7d', 'Dormant_>7d')
        THEN 'Silent_SlowDormantResp'
      WHEN b.voc_engagement_tier = 'Vocal_Promoter' THEN 'Vocal_Promoter_Clean'
      WHEN b.voc_engagement_tier = 'Silent_Promoter' THEN 'Silent_Clean'
      ELSE 'Other_Passive_NoRev'
    END AS silent_friction_risk_tier
  FROM _pg1_signals b
  JOIN _pg1_order_map m ON m.customer_unique_id = b.customer_unique_id
  JOIN order_ship os ON os.order_id = m.order_id
  GROUP BY b.customer_unique_id, b.voc_engagement_tier, b.review_response_speed_tier;
  ```
- **Giá trị khi chưa có đơn:** `'no_completed_order'`.
- **Dùng được cho khách mới:** Có, chỉ tại mốc `t0_post_review` (Day 14+, sau khi có `voc_engagement_tier` và `review_response_speed_tier`).
- **Kiểm tra leak:** Kế thừa điều kiện `review_answer_ts <= as_of_date` & `NOT has_review_before_purchase` từ Card 7 & 8. **Đã qua kiểm định NB07 (`n_180d = 52.146`, `n_90d = 72.812`):**
  - Đơn biến: `180d p = 0,00032` (`IV = 0,0308`), `90d p = 2e-05` (`IV = 0,0467`).
  - Xu hướng 2017 → 2018 H1 (`90d`): `Silent_LateDispatch_OnTime` (`0,61% → 0,40%`, `180d = 1,24%`) và `Silent_SlowDormantResp` (`0,77% → 0,74%`, `180d = 1,29%`) thấp hơn rõ so với `Silent_Clean` (`1,23% → 1,09%`, `180d = 1,87%`).
  - Đa biến (180d + `BASE_DELIV`, so với `Silent_Clean`): **`Silent_LateDispatch_OnTime OR = 0,65 (p = 0,0329)`**, **`Silent_SlowDormantResp OR = 0,69 (p = 0,0012)`** (bên cạnh `Vocal_Detractor OR = 0,58, p = 0,00026`).
  - **Strict 90d OOT:** Cộng 3 cờ thầm lặng vào `BASE_REV` nâng `AUC 0,5671 → 0,5732` (**`Δ = +0,0061`**); thay toàn bộ 7 tầng vào `BASE_DELIV` trên mẫu review nâng `AUC 0,5573 → 0,5885` (**`Δ = +0,0312`**).
- **Vấn đề M1 liên quan:** `EDA-OLI-02-025` (`has_timestamp_anomaly` loại khỏi tính trễ/sớm), `EDA-OLI-03-020`, `EDA-NUL-01-006`.

> **Combined `t0_delivery` Stack (NB07):** Ghép 4 cờ mới (`km_1000p` [Card 13] + `ph_1photo` [Card 14] + `sku_hot_10p` [Card 15] + `scb_4p` [Card 16]) vào `BASE_DELIV` nâng 90d OOT AUC từ **`0,5647 → 0,5832` (`Δ = +0,0185`)** — đây là tương quan quan sát, cần kiểm chứng qua A/B holdout trước khi thay đổi trọng số nguyên của Stage 1 Scorecard.

---

### 3.5. Tín hiệu Ứng viên đã Kiểm định 3 Cổng nhưng **KHÔNG** đưa vào Điểm số CR
Ghi lại để tránh kiểm định lặp hoặc diễn giải sai trong M3/M4 (thống nhất trên cohort `BASE_DELIV` của NB07, nền `90d OOT AUC = 0,5647`):

| Tín hiệu | Cổng đơn biến (180d) | Strict 90d OOT ΔAUC | Phán quyết & Lý do |
|---|---:|---:|---|
| **`monthly_parcela_tier`** | `p = 0,00012` (`IV = 0,0270`) | **`-0,0074`** | **TẠM GIỮ (DRIFT):** Mạnh ở 2017 (`90d p = 0,0260`: `CC_<=25` `1,42%` vs `CC_50-100` `0,86%`, `OR = 1,31, p = 0,0149`) nhưng đảo chiều/mất ý nghĩa ở 2018 H1 (`90d p = 0,6124`: `CC_50-100` `1,03%` vs `CC_25-50` `0,92%`). Chỉ dùng hỗ trợ UX trả góp / giám sát drift M3. |
| **`weight_tier`** | `p = 0,3800` (`IV = 0,0045`) | `+0,0017` | **NHIỄU:** Không có ý nghĩa thống kê đơn biến (`90d p = 0,7406`), không nên promote. |
| **`zip3_density_2017_tier`** | `p = 0,0820` (`IV = 0,0074`) | `+0,0000` | **YẾU:** OOT `Δ = +0,000003` (`90d p = 0,0767`); bị hấp thụ phần lớn bởi `geo_urban_tier` (`SP/RJ Capital`). |
| **`seller_sku_breadth_tier`** | `p = 0,1708` (`IV = 0,0070`) | **`-0,0021`** | **LOẠI:** Không có ý nghĩa (`90d p = 0,1154`) và giảm OOT AUC; tương phản với `pg1_seller_cat_breadth_tier` (Card 16). |
| **`delivery_slack_tier`** | `p = 0,4675` (`IV = 0,0058`) | **`-0,0136`** | **LOẠI:** Giao sớm không tạo hiệu ứng lặp (`0–3d`: `1,83%`, `4–9d`: `1,84%`, `10–17d`: `1,85%`, `18+d`: `1,73%`). |
| **`freight_burden_1item`** | `p = 0,5739` (`IV = 0,0025`) | **`-0,0125`** | **LOẠI:** Ngay cả trên đơn 1 món (`n = 46.656`, nền `0,5414`), phí ship cao không làm giảm mua lại (`>50%` `1,91%` vs `15–30%` `1,64%`). |
| **`approval_wait_tier`** | `p = 0,3634` (`IV = 0,0046`) | **`-0,0039`** | **LOẠI:** Không có ý nghĩa (`90d p = 0,3117`) và làm giảm OOT AUC. |
| **`desc_len_tier`** | `p = 0,6331` (`IV = 0,0027`) | **`-0,0070`** | **LOẠI:** Không có ý nghĩa (`90d p = 0,6063`) và làm giảm OOT AUC. |
| **`payday_wave_flag`** | `p = 0,4985` (`IV = 0,0005`) | **`-0,0143`** | **LOẠI:** Không có ý nghĩa (`90d p = 0,7579`) và làm giảm OOT AUC mạnh nhất. |
| **`split_tender_flag`** | `p = 0,7117` (`IV = 0,0003`) | `+0,0012` | **LOẠI:** Không có ý nghĩa (`90d p = 0,4166`, chiếm `2,53%` dân số 180d). |
| **`inst_overpay_flag`** | `p = 0,3380` (`IV = 0,0014`) | `+0,0008` | **LOẠI:** Rất hiếm (`0,34%` 180d, chỉ `1/178` lặp lại), không có ý nghĩa (`90d p = 0,6214`). |
| **`sector × spend_band`** | `0/9` ngành (`p = 0,4736–0,9729`) | — | **LOẠI:** **0/9 ngành** có hiệu ứng chi tiêu nội ngành có ý nghĩa (`p` thấp nhất = `0,4736` ở `B2B_Office_Industrial`). |
| **`acq_cohort` (`Black Friday Nov '17` / `Holiday Dec '17`)** | `p = 0,0231` (`IV = 0,0123`) | `N/A` (tháng tách rời) | **`COHORT COVARIATE (M3/M4)`:** `BF_2017-11` (`180d = 1,53%`, **`OR = 0,77, p = 0,0131`**) và `Holiday_2017-12` (`180d = 1,48%`, **`OR = 0,76, p = 0,0211`**) thấp hơn `Normal_2017_PreBF` (`1,95%`). Dùng làm biến kiểm soát cohort trong M3/M4. |

*(Lưu ý đối chiếu cohort & nguồn số liệu: Mọi số liệu trên đều là tương quan quan sát với `days_to_pg2 > 0`; không suy diễn nhân quả nếu chưa có holdout A/B test. NB07 [`notebooks/07_m2_deeper_customer_signals.ipynb`](../../notebooks/07_m2_deeper_customer_signals.ipynb) & [`results/m2_deeper_signals_summary.json`](results/m2_deeper_signals_summary.json) — giống NB06 — lọc chặt `order_status = 'delivered'` cho **`93.039`** khách PG1 và `90d = 73.081`, so với `93.040` / `73.082` ở NB05 Cards 1–12 do loại 1 đơn `canceled` lỗi `has_status_date_conflict` `EDA-OLI-02-030`, không ảnh hưởng nhóm 180d `52.333` / `52.146`.)*

### 3.6. Đối soát với 6 ứng viên & 12 insight EDA Silver (`Trao đổi nhóm(3).docx` / NB03)
Chi tiết đầy đủ nằm ở [`m2_silver_eda_report.md`](m2_silver_eda_report.md). Bảng dưới ánh xạ nhanh các signal đề xuất trong `notebooks/03_m2_eda_silver.ipynb` (`## Tổng hợp`) vào bộ Feature Card hiện hành:

| Signal NB03 | Đối chiếu trong Proposal / Catalog | Ghi chú sử dụng |
|---|---|---|
| `value_tier` (top 10% `monetary_total`) | Dựa trên M2 `#8` | Dùng cho phân khúc VIP/chi tiêu (`41%` GMV, `93%` mua 1 lần); **không** đưa vào điểm số CR vì `gmv_q4_high` phẳng (`p = 0,929`). |
| `main_category_group` (12 nhóm) | Hợp nhất về **Card 1 (`customer_sector`, 9 nhóm)** | Tránh duy trì 2 hệ phân nhóm ngành song song. |
| `first_order_item_count` | Nâng cấp thành **Card 4 (`pg1_basket_archetype`)** & **Card 3 (`buyer_type_proxy`)** | Tách rõ `Bulk_SameSKU_Replenisher` (`3,08%`) vs `Multi_Seller_Or_Split_Cart` (`2,94%`). |
| `last_order_late_handover` | Nâng cấp thành **NB06 Draft Card A (`pg1_delivery_fault_owner`)** & **Card 17 (`silent_friction_risk_tier`)** | Hoạt động trên 100% khách (`OR = 0,718, p = 0,0231` ngay cả khi giao đúng hẹn). |
| `multi_seller_order_rate` | Bổ trợ **Card 4 (`pg1_basket_archetype`)** | Cảnh báo CSKH tách kiện (`45%` `1–2★` ở đơn đúng hẹn đa seller). |
| `cross_state_order_rate` | Thay thế bằng **Card 13 (`seller_customer_km_tier`)** | Đo Haversine chính xác hơn cờ xuyên bang thô (`2,08×`, OOT `ΔAUC = +0,0082`). |

---

## 4. Ma trận Luật Từ chối & Hỏi lại Bổ sung cho Agent M4

| Loại câu hỏi | Ví dụ câu hỏi người dùng | Hành vi bắt buộc của Agent | Lý do / Tài liệu đối chiếu |
|---|---|---|---|
| **Từ chối (không có nhân khẩu học)** | *"Độ tuổi, giới tính hay thu nhập của nhóm Tier 1 là gì?"* | **Từ chối lịch sự**, giải thích dataset không có PII/nhân khẩu học; gợi ý dùng proxy `pg1_price_tier_in_category`, `buyer_type_proxy`, `geo_urban_tier`. | Đề bài Topic 1 + Red flag bịa đáp án |
| **Từ chối (B2B thật)** | *"Liệt kê các công ty / doanh nghiệp đã mua hàng?"* | **Từ chối khẳng định chắc chắn**, nói rõ dữ liệu không có mã số thuế / cờ doanh nghiệp; chỉ có proxy hành vi `buyer_type_proxy` (`B2B_Capex_Durable` vs `Bulk_SameSKU_Replenisher`). | Card 3 |
| **Từ chối (suy diễn nhân quả)** | *"Gửi voucher giảm 10% cho nhóm Tier 1 sẽ tăng bao nhiêu % quay lại?"* | **Từ chối dự đoán hiệu ứng nhân quả**, giải thích dữ liệu quan sát chỉ thấy tương quan (AUC nền `~0,56–0,57`); đề xuất chạy A/B test (`gold.marketing_decisions` / `holdout_flag`). | Playbook Mục 5 |
| **Từ chối (dự báo tương lai)** | *"Quý tới sẽ có bao nhiêu khách mua lần 2?"* | **Từ chối dự báo**, chỉ trả tỷ lệ lịch sử đến `as_of_date = 2018-08-31`. | `plan_m2.md` Mục 7 |
| **Hỏi lại (mơ hồ "khách tiềm năng")** | *"Cho tôi danh sách khách tiềm năng mua lần 2"* | **Hỏi lại 2 điểm:** (1) Mốc thời điểm sau giao hàng `Day 0–7` (`repeat_approach_tier_delivery`) hay sau review `Day 14+` (`repeat_approach_tier_post_review`)? (2) Ưu tiên **tỷ lệ chuyển đổi cao nhất** (`Tier_1`) hay **độ phủ rộng** (`Tier_1 + Tier_2`)? | Card 10, 11 |
| **Hỏi lại (mơ hồ "khách B2B")** | *"Khách B2B quay lại tốt không?"* | **Nêu rõ 2 phân khúc trái ngược** và hỏi muốn xem nhóm nào: **`B2B_Capex_Durable`** (`0,98%`, mua 1 lần thiết bị/văn phòng) hay **`Bulk_SameSKU_Replenisher`** (`3,08%`, mua `>= 3` món cùng SKU tiêu hao/bổ sung). | Card 3 |
| **Cảnh báo drift tự động** | *"So sánh tỷ lệ viết bình luận và tỷ lệ quay lại 2017 vs 2018"* | **Phải nêu bối cảnh cấu trúc:** tỷ trọng São Paulo tăng `37,4% → 47,0%`, tỷ lệ viết bình luận giảm `42,8% → 35,9%`, khủng hoảng giao vận Q1/2018 (trễ `12,9%`). | NB04 Mục 5 |
| **Cảnh báo bất thường hủy đơn (08/2018)** | *"Có nên tự động gửi voucher cho mọi khách hủy đơn đầu?"* | Kiểm tra tháng & giai đoạn hủy trước: `2018-08` có `53` đơn hủy GĐ1 (`96,2%` voucher; NB04 Mục 7) — không ngoại suy từ đột biến bất thường. | Card 12 & NB04 Mục 7 |
| **Phân rã ngành 'unknown' & GMV vs Lợi nhuận** | *"Ngành nào mang lại lợi nhuận / doanh thu cao nhất?"* | Luôn công bố tỷ trọng `'unknown'` (`610` sản phẩm, `~1,3%` doanh thu) và làm rõ GMV chỉ là `order_items.price` (không gồm phí ship, **không phải** lợi nhuận vì không có COGS). | `plan_m2.md` §1 #4, §7 & `EDA-NUL-01-053` |
