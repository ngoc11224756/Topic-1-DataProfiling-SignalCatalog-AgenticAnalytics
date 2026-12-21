# M2 — Data Handling Policy & Customer Signal Catalog

**Pipeline tái lập:** [src/signals/build_signals.py](../src/signals/build_signals.py) (`python -m src.signals.build_signals --as-of 2018-08-31`)  
**Dữ liệu đầu ra:** `data/processed/olist_analytics.duckdb` (`clean_orders`, `clean_products`, `clean_dim_geolocation`, `customer_signals`) + mẫu minh họa [sample_data/sample_customer_signals.csv](../sample_data/sample_customer_signals.csv).

---

## 1. Data Handling Policy (Chốt hướng xử lý 10 vấn đề từ M1)

Nguyên tắc xuyên suốt: **Không xóa mù quáng dữ liệu bất thường**. Ưu tiên **Clean/Standardize** với lỗi định dạng và **Keep + Flag (`is_valid`, `data_caveat`)** với bản ghi bất thường để DQ Suite (M3) giám sát được và Agent NL→SQL (M4) biết cảnh báo hoặc từ chối thay vì trả lời sai.

| Issue ID | Vấn đề (từ M1) | Action | Quy tắc áp dụng cụ thể trong Clean Layer | Trade-off / Lý do chọn |
|---|---|---|---|---|
| **ISS-01** | `customer_id` (1:1 đơn) vs `customer_unique_id` | **Standardize** | Mọi signal cấp khách bắt buộc gom theo `customer_unique_id` | Tránh lỗi `frequency = 1` cho toàn bộ khách hàng |
| **ISS-02** | Đầu chuỗi `2016-09..12` thưa & cuối chuỗi `2018-09..10` bị cắt | **Keep + Flag** | Cố định `as_of_date = 2018-08-31` cho snapshot; gắn cờ `is_complete_period` (`2017-01` → `2018-08`) và `data_caveat = 'boundary_sparse_period'` | Giữ lịch sử để tính `tenure`, nhưng bảo vệ phân tích xu hướng MoM/QoQ không bị méo |
| **ISS-03** | `geolocation` trùng 261,831 dòng & 42 tọa độ ngoài Brazil | **Clean / Dedup** | Lọc tọa độ trong biên giới Brazil `lat [-34, 6]`, `lng [-74, -34]` và gom về 1 dòng/`zip_code_prefix` bằng `MEDIAN(lat, lng)` (`clean_dim_geolocation`) | Loại bỏ hoàn toàn bẫy fan-out >50x khi join |
| **ISS-04** | 249 đơn lệch `payment` vs `price + freight` > 1 BRL; 9 dòng `payment <= 0` | **Keep + Flag** | Chọn **`order_items` (`price + freight_value`)** làm nguồn chuẩn duy nhất cho `monetary_total`; giữ nguyên bản ghi + gắn cờ `has_payment_mismatch`, `has_payment_anomaly` | Không mất doanh thu đơn hợp lệ, đồng thời đối soát minh bạch giữa tiền hàng và thanh toán |
| **ISS-05** | `review_comment_title` null 88.34% (~100% trước 04/2018) | **Keep + Caveat** | Không đưa cột text review vào core signals; giữ lưu ý trong Data Dictionary để Agent cảnh báo/từ chối nếu hỏi xuyên suốt 2016–2018 | Tránh kết luận sai do đổi UI tháng 04/2018 |
| **ISS-06** | 1,359 đơn `carrier < approved`, 23 `delivered < carrier`, 8 `delivered` null ngày, 6 `canceled` có ngày giao | **Keep + Flag** | Giữ bản ghi + gắn cờ `has_timestamp_anomaly = True`; loại các đơn này khi tính `late_delivery_rate` | Không làm âm thời gian giao hàng, vẫn giữ được đơn hủy để tính `cancel_rate` |
| **ISS-07** | `review_id` trùng trên nhiều đơn; 74 review có ngày tạo trước ngày mua | **Clean + Flag** | Aggregate về 1 dòng/`order_id` (`AVG(review_score)`), chỉ lấy review có `review_creation_date <= as_of_date`, gắn cờ `has_review_before_purchase` | Loại bỏ fan-out 1:N và chặn rủi ro time leakage |
| **ISS-08** | 610 SP thiếu category; 2 category thiếu bản dịch EN; tên cột sai chính tả (`lenght`) | **Clean / Impute** | Đổi tên cột sang `length`, bổ sung 2 bản dịch EN (`pc_gamer`, `portable_kitchen_and_food_preparers`), gán `'unknown'` cho 610 SP thiếu category (`clean_products`) | Không làm rớt dòng khi join danh mục sản phẩm |
| **ISS-09** | 775 đơn thiếu `order_items` (chủ yếu hủy/unavailable); 768 đơn thiếu review | **Keep + Flag** | `LEFT JOIN` từ `orders`; tách rõ `is_valid_delivered_as_of` (cho RFM) với `total_orders_all_statuses` (cho `cancel_rate`) | Không vô tình xóa đơn hủy làm `cancel_rate` sai về `0%` |
| **ISS-10** | 278 zip khách & 7 zip seller không có trong `geolocation` | **Keep (LEFT JOIN)** | `LEFT JOIN` `clean_dim_geolocation`, fallback theo `customer_state` / `customer_city` | Không làm mất 278 khách hàng khi phân tích vùng miền |

---

## 2. Customer Signal Catalog (10 Feature Cards)

Tất cả 10 signal được tính tại **Granularity: `customer_unique_id`** tại thời điểm tham chiếu **`as_of_date`** (mặc định `2018-08-31`).

### Bảng tóm tắt nhanh (10 Signals)

| # | Tên Signal | Granularity | Nguồn chính | Giá trị cho khách mới / chưa có đơn giao (Cold-start) | Kiểm chứng trên tập thực (`as_of = 2018-08-31`) |
|---|---|---|---|---|---|
| 1 | `recency_days` | `customer_unique_id` | `clean_orders.order_purchase_ts` | `NULL` (tránh gán `0` gây nhầm là vừa mua hôm nay) | Min `2`, Median `221`, Max `715` (Null `2.91%`) |
| 2 | `frequency_orders` | `customer_unique_id` | `clean_orders.is_valid_delivered_as_of` | `0` | Min `0`, Median `1`, Mean `1.00`, Max `15` (Null `0%`) |
| 3 | `monetary_total` | `customer_unique_id` | `clean_orders.order_gross_value` (`price + freight`) | `0.00` | Min `0`, Median `104.80`, Mean `160.32`, Max `13,664.08` |
| 4 | `avg_order_value` | `customer_unique_id` | `monetary_total / frequency_orders` | `NULL` (không gán `0` để tránh kéo tụt `AVG(AOV)`) | Min `9.59`, Median `105.60`, Mean `160.25` (Null `2.91%`) |
| 5 | `avg_review_score` | `customer_unique_id` | `clean_orders.order_review_score` | `NULL` (khách chưa đánh giá không có điểm hài lòng) | Min `1.0`, Median `5.0`, Mean `4.15`, Max `5.0` (Null `3.54%`) |
| 6 | `late_delivery_rate` | `customer_unique_id` | `order_delivered_ts > order_estimated_ts` | `NULL` (chưa có đơn giao hợp lệ) | Min `0.0`, Mean `8.18%`, Max `1.0` (Null `4.27%`) |
| 7 | `favorite_category` | `customer_unique_id` | `order_items` + `clean_products.product_category_name_en` | `'no_delivered_orders'` | Top: `bed_bath_table` (8,785), `health_beauty` (8,353) |
| 8 | `cancel_rate` | `customer_unique_id` | `clean_orders.order_status` (`canceled`/`unavailable`) | `0.0` (nếu chưa từng đặt đơn thì `NULL`) | Min `0.0`, Mean `1.20%`, Max `1.0` (Null `0%`) |
| 9 | `customer_tenure_days` | `customer_unique_id` | `MIN(order_purchase_ts)` đến `as_of_date` | `0` (nếu đặt đơn đầu tiên đúng ngày `as_of_date`) | Min `0`, Median `225`, Mean `243.85`, Max `726` |
| 10 | `rfm_segment` | `customer_unique_id` | Tổ hợp `recency_days`, `frequency_orders`, `monetary_total` | `'No_Completed_Order'` | 7 phân khúc (lớn nhất: `Needs_Attention` 31.92%) |

---

### Chi tiết Feature Card từng Signal

#### 1. `recency_days`
- **Định nghĩa:** Số ngày kể từ ngày đặt đơn hàng hợp lệ (`delivered` và đã giao $\le$ `as_of_date`) gần nhất của khách đến `as_of_date`.
- **Granularity:** `customer_unique_id` (theo `as_of_date`).
- **Nguồn & Công thức SQL:** `DATE_DIFF('day', MAX(order_purchase_ts) FILTER (WHERE is_valid_delivered_as_of), as_of_date)` từ `clean_orders`.
- **Use case Marketing/Sales:** Kích hoạt chiến dịch Win-back / Reactivation cho khách lâu chưa quay lại.
- **Điều kiện biên & Cold-start:** Trả về `NULL` nếu khách chưa có đơn giao thành công (`frequency_orders = 0`). Không dùng để so sánh giữa 2 thời điểm `as_of_date` khác nhau nếu không cố định ngày chốt.
- **No Future Leakage:** Chỉ xét các đơn có `order_purchase_ts <= as_of_date` và `order_delivered_ts <= as_of_date`.

#### 2. `frequency_orders`
- **Định nghĩa:** Tổng số đơn hàng hợp lệ đã giao thành công của khách tính đến `as_of_date`.
- **Granularity:** `customer_unique_id`.
- **Nguồn & Công thức SQL:** `COUNT(*) FILTER (WHERE is_valid_delivered_as_of)` từ `clean_orders`.
- **Use case Marketing/Sales:** Xác định khách hàng trung thành (repeat buyer) để chạy chương trình Loyalty/VIP.
- **Điều kiện biên & Cold-start:** Bằng `0` cho khách mới chỉ có đơn đang giao hoặc đã hủy. Lưu ý đặc thù Olist: ~96.9% khách chỉ mua 1 lần nên phân phối lệch phải rất mạnh.
- **No Future Leakage:** Đảm bảo 100% nhờ lọc `is_valid_delivered_as_of`.

#### 3. `monetary_total`
- **Định nghĩa:** Tổng giá trị chi tiêu gộp (`price + freight_value`, đơn vị BRL) của tất cả đơn hàng hợp lệ đã giao thành công tính đến `as_of_date`.
- **Granularity:** `customer_unique_id`.
- **Nguồn & Công thức SQL:** `SUM(order_gross_value) FILTER (WHERE is_valid_delivered_as_of)` từ `clean_orders` (tổng hợp từ `olist_order_items_dataset`).
- **Use case Marketing/Sales:** Xếp hạng khách hàng giá trị cao (High-Value / Whale), phân bổ ngân sách chăm sóc.
- **Điều kiện biên & Cold-start:** Bằng `0.00` cho khách chưa có đơn giao. Không dùng như lợi nhuận ròng (dataset không có giá vốn COGS/margin).
- **No Future Leakage:** Chỉ cộng đơn đã giao $\le$ `as_of_date`.

#### 4. `avg_order_value` (AOV)
- **Định nghĩa:** Giá trị chi tiêu gộp trung bình trên mỗi đơn hàng hợp lệ đã giao của khách.
- **Granularity:** `customer_unique_id`.
- **Nguồn & Công thức SQL:** `monetary_total / frequency_orders` (khi `frequency_orders > 0`, ngược lại `NULL`).
- **Use case Marketing/Sales:** Thiết kế ngưỡng miễn phí vận chuyển (freeship threshold) và gợi ý Upsell/Cross-sell.
- **Điều kiện biên & Cold-start:** Trả `NULL` khi `frequency_orders = 0` để không kéo tụt trung bình chung khi tính `AVG(avg_order_value)` theo phân khúc.
- **No Future Leakage:** Kế thừa từ `monetary_total` và `frequency_orders`.

#### 5. `avg_review_score`
- **Định nghĩa:** Điểm đánh giá trung bình (thang 1–5) từ các đơn hàng hợp lệ của khách.
- **Granularity:** `customer_unique_id`.
- **Nguồn & Công thức SQL:** `AVG(order_review_score) FILTER (WHERE is_valid_delivered_as_of AND NOT has_review_before_purchase)` từ `clean_orders` (tổng hợp từ `olist_order_reviews_dataset`).
- **Use case Marketing/Sales:** Khoanh vùng khách không hài lòng (điểm $\le 2$) để CSKH chủ động gọi xin lỗi/tặng voucher giữ chân.
- **Điều kiện biên & Cold-start:** Trả `NULL` nếu khách chưa từng gửi đánh giá (3.54%). Không dùng nếu cần phân tích lý do chi tiết bằng text (do `review_comment_title` bị drift null ~100% trước 04/2018).
- **No Future Leakage:** Chỉ tính các review có `review_creation_date <= as_of_date` và loại 74 review lỗi ngày trước ngày mua.

#### 6. `late_delivery_rate`
- **Định nghĩa:** Tỷ lệ đơn hàng bị giao trễ so với ngày giao dự kiến (`order_delivered_ts > order_estimated_ts`) trên tổng số đơn giao có mốc thời gian hợp lệ.
- **Granularity:** `customer_unique_id`.
- **Nguồn & Công thức SQL:** `SUM(CASE WHEN order_delivered_ts > order_estimated_ts THEN 1 ELSE 0 END) / COUNT(*)` trên tập `is_valid_delivered_as_of AND NOT has_timestamp_anomaly`.
- **Use case Marketing/Sales:** Phát hiện sớm nguy cơ rời bỏ do trải nghiệm giao vận kém (đặc biệt ở các đợt cao điểm như 11/2017 và 02–03/2018).
- **Điều kiện biên & Cold-start:** Trả `NULL` nếu khách chưa có đơn giao hoặc toàn bộ đơn bị `has_timestamp_anomaly`. Với khách chỉ có 1 đơn, giá trị chỉ nhận `0.0` hoặc `1.0`.
- **No Future Leakage:** Chỉ dùng đơn có `order_delivered_ts <= as_of_date`.

#### 7. `favorite_category`
- **Định nghĩa:** Danh mục sản phẩm (tên tiếng Anh đã chuẩn hóa) khách mua nhiều lượt nhất trên các đơn giao thành công (hòa thì ưu tiên danh mục có tổng tiền hàng lớn hơn).
- **Granularity:** `customer_unique_id`.
- **Nguồn & Công thức SQL:** `ROW_NUMBER()` theo `COUNT(*) DESC, SUM(price) DESC` từ `clean_orders` + `raw_order_items` + `clean_products`.
- **Use case Marketing/Sales:** Cá nhân hóa nội dung email/push notification theo sở thích ngành hàng.
- **Điều kiện biên & Cold-start:** Trả `'no_delivered_orders'` nếu khách chưa có đơn giao; trả `'unknown'` nếu sản phẩm thuộc 610 SKU thiếu category gốc.
- **No Future Leakage:** Chỉ tính trên đơn `is_valid_delivered_as_of`.

#### 8. `cancel_rate`
- **Định nghĩa:** Tỷ lệ đơn hàng ở trạng thái `canceled` hoặc `unavailable` trên tổng số đơn khách từng tạo tính đến `as_of_date`.
- **Granularity:** `customer_unique_id`.
- **Nguồn & Công thức SQL:** `SUM(CASE WHEN order_status IN ('canceled','unavailable') THEN 1 ELSE 0 END) / COUNT(*)` từ `clean_orders`.
- **Use case Marketing/Sales:** Nhận diện khách hàng gặp ma sát khi thanh toán/đặt hàng hoặc hành vi hủy đơn bất thường.
- **Điều kiện biên & Cold-start:** Tính được ngay cả với khách mới chưa có đơn giao thành công (ví dụ khách đặt 1 đơn rồi hủy sẽ có `cancel_rate = 1.0`).
- **No Future Leakage:** Chỉ xét các đơn có `order_purchase_ts <= as_of_date`.

#### 9. `customer_tenure_days`
- **Định nghĩa:** Số ngày kể từ đơn hàng đầu tiên (bất kể trạng thái) của khách đến `as_of_date`.
- **Granularity:** `customer_unique_id`.
- **Nguồn & Công thức SQL:** `DATE_DIFF('day', MIN(order_purchase_ts), as_of_date)` từ `clean_orders`.
- **Use case Marketing/Sales:** Phân biệt khách mới (New Onboarding $\le 30$ ngày) với khách cũ lâu năm.
- **Điều kiện biên & Cold-start:** Dùng được cho 100% khách hàng (0% null), khách mới đặt đơn đầu tiên trong ngày có `tenure = 0`.
- **No Future Leakage:** Chỉ xét đơn có `order_purchase_ts <= as_of_date`.

#### 10. `rfm_segment`
- **Định nghĩa:** Phân khúc khách hàng dựa trên quy tắc minh bạch từ `recency_days` (phân vị P33/P67), `frequency_orders` ($\ge 2$ đơn là repeat), và `monetary_total` (phân vị P67):
  - `Champions`: `F >= 2` & `R <= P33` & `M >= P67`
  - `Loyal_Repeat`: `F >= 2` (còn lại)
  - `Recent_High_Value`: `F = 1` & `R <= P33` & `M >= P67`
  - `Recent_Active`: `F = 1` & `R <= P33` & `M < P67`
  - `Needs_Attention`: `F = 1` & `P33 < R <= P67`
  - `At_Risk_Hibernating`: `F = 1` & `R > P67`
  - `No_Completed_Order`: `F = 0` (khách cold-start)
- **Granularity:** `customer_unique_id`.
- **Nguồn & Công thức SQL:** Tính trực tiếp từ 3 signal `recency_days`, `frequency_orders`, `monetary_total`.
- **Use case Marketing/Sales:** Phân nhóm trực tiếp cho chiến dịch V-Growth (giữ chân, chăm sóc VIP, kích hoạt lại).
- **Điều kiện biên & Cold-start:** Tách riêng nhóm `No_Completed_Order` (2.91%) để không trộn lẫn vào khách mua hàng thành công.
- **No Future Leakage:** Kế thừa hoàn toàn từ R, F, M.

---

## 3. Kết quả Kiểm chứng Tự động (`as_of_date = 2018-08-31`)

Chạy `python -m src.signals.build_signals --as-of 2018-08-31` cho kết quả:
- **Grain Uniqueness:** `96,090` dòng = đúng `96,090` `customer_unique_id` duy nhất (0 trùng lặp; 6 khách còn lại chỉ phát sinh đơn hủy trong giai đoạn cắt cụt 09–10/2018 sau `as_of_date`).
- **Join Grain Reconciliation (Đối soát doanh thu):**
  - Tổng `monetary_total` trên bảng `customer_signals`: **`15,405,171.70 BRL`**
  - Tổng `order_gross_value` trên bảng `clean_orders` (`is_valid_delivered_as_of`): **`15,405,171.70 BRL`**
  - Chênh lệch: **`0.00 BRL`** (khớp tuyệt đối, không bị fan-out).
- **No Future Leakage:** `0` bản ghi có `recency_days < 0`, `0` bản ghi có `customer_tenure_days < 0`.
- **Cold-start Handling:** `2,797` khách (`2.91%`) chưa có đơn giao được gán rõ `rfm_segment = 'No_Completed_Order'`, `monetary_total = 0.00`, `avg_order_value = NULL`, `recency_days = NULL`.

---

## 4. Trả lời 3 Câu hỏi Tự kiểm tra M2

1. **Signal này tính ở cấp khách hàng hay cấp đơn hàng?**
   - Toàn bộ 10 signal trong Catalog được tính ở **cấp khách hàng thực (`customer_unique_id`)** tại mốc `as_of_date`, xây trên lớp trung gian cấp đơn hàng (`clean_orders` — `order_id`).
2. **Nếu khách chưa mua lần nào (hoặc chưa có đơn giao thành công), signal này bằng gì?**
   - Không gán bừa `0` cho mọi cột: các chỉ số đếm/tổng (`frequency_orders`, `monetary_total`) bằng `0`; các chỉ số khoảng cách/trung bình/tỷ lệ giao (`recency_days`, `avg_order_value`, `avg_review_score`, `late_delivery_rate`) bằng **`NULL`** để không làm méo phép tính `AVG`; biến phân loại được gán nhãn tường minh (`favorite_category = 'no_delivered_orders'`, `rfm_segment = 'No_Completed_Order'`).
3. **Signal này có dùng được cho khách mới không?**
   - **Có:** `customer_tenure_days`, `cancel_rate`, `frequency_orders`, `monetary_total`, và cờ `is_cold_start_no_delivered` dùng được ngay từ đơn đầu tiên. Các signal phụ thuộc đơn giao thành công (`recency_days`, `avg_order_value`, `late_delivery_rate`) sẽ tự động có giá trị ngay sau khi đơn đầu tiên được giao (tránh bị leak dữ liệu trong tương lai).
