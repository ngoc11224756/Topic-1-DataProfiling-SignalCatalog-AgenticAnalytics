# M1 — Data Profiling Report & Issue Log (Olist Brazilian E-Commerce)

**Nguồn dữ liệu:** 9 file CSV raw trong `data/raw/` (Kaggle `olistbr/brazilian-ecommerce`, khoảng thời gian `2016-09-04` → `2018-10-17`).  
**Notebook tái lập kết quả:** [notebooks/01_data_profiling.ipynb](../notebooks/01_data_profiling.ipynb) (chạy end-to-end không hardcode; khi thay bản dữ liệu cài sẵn $N$ lỗi vào `data/raw/`, chỉ cần chạy lại notebook để cập nhật).

---

## 1. Sơ đồ Quan hệ (ERD) & Grain Contract

![ERD 9 bảng Olist](images/erd_olist.svg)

### 1.1. Bảng Grain Contract (9 bảng)

| Bảng | Số dòng | Số cột | Khóa chính thực tế (PK) | 1 dòng đại diện cho cái gì? (Grain) | Lưu ý Bẫy Join (Fan-out Trap) |
|---|---:|---:|---|---|---|
| `olist_orders_dataset` | 99,441 | 8 | `order_id` | **1 đơn hàng** | Bảng trung tâm; 1–1 với `customers.customer_id` |
| `olist_customers_dataset` | 99,441 | 5 | `customer_id` | **1 định danh khách theo đơn** (`96,096` `customer_unique_id` thực) | **Bẫy phổ biến:** dùng `customer_id` để tính RFM sẽ ra `Frequency = 1` cho mọi khách! Phải dùng `customer_unique_id` |
| `olist_order_items_dataset` | 112,650 | 7 | `(order_id, order_item_id)` | **1 dòng sản phẩm (line item)** trong đơn | 1 đơn có thể có nhiều item → không join trực tiếp với `order_payments` (sẽ gây nhân chéo doanh thu) |
| `olist_order_payments_dataset` | 103,886 | 5 | `(order_id, payment_sequential)` | **1 lượt / phương thức thanh toán** của đơn | 1 đơn có thể trả bằng nhiều voucher/thẻ → phải `GROUP BY order_id` trước khi join |
| `olist_order_reviews_dataset` | 99,224 | 7 | `(review_id, order_id)` | **1 đánh giá cho 1 đơn** (`review_id` không duy nhất: 98,410 unique; `order_id`: 98,673 unique) | 1 `review_id` có thể gắn nhiều đơn (khách đánh giá gộp) và 1 đơn có thể có >1 review → cần dedup/aggregate theo `order_id` |
| `olist_products_dataset` | 32,951 | 9 | `product_id` | **1 mã sản phẩm** | Cột `product_name_lenght`, `product_description_lenght` bị sai chính tả gốc (`lenght`) |
| `olist_sellers_dataset` | 3,095 | 4 | `seller_id` | **1 người bán** | Sạch về PK; 7 mã zip không có trong `geolocation` |
| `olist_geolocation_dataset` | 1,000,163 | 5 | *(không có PK duy nhất)* | **1 tọa độ (lat, lng) của mã zip** (chỉ 19,015 zip duy nhất) | **Bẫy fan-out cực lớn:** 1 zip trung bình >50 dòng và có **261,831 dòng trùng hoàn toàn (26.18%)** → bắt buộc gom về 1 dòng/zip trước khi join |
| `product_category_name_translation` | 71 | 2 | `product_category_name` | **1 cặp dịch tên danh mục PT → EN** | Thiếu 2 danh mục tồn tại trong `products` (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`) |

---

## 2. Phân tích Time-based Data Drift (Phát hiện trọng yếu)

Kiểm tra theo tháng từ `2016-09` đến `2018-10` cho thấy **3 dạng drift rõ rệt** ảnh hưởng trực tiếp tới KPI và Agent:

1. **Structural Null Drift — `review_comment_title` (Null ~100% → ~61%):**
   - Toàn tập ghi nhận **88.34% null** (87,656 / 99,224 dòng).
   - Khi tách theo thời gian: từ `2016-10` đến `2018-03`, tỷ lệ null là **99.67% – 100.00%** (gần như trống hoàn toàn do giao diện Olist chưa bật ô nhập tiêu đề review). Từ `2018-04` (92.23%) và `2018-05`–`2018-08` (~61.3%–62.9%) mới bắt đầu có dữ liệu.
   - *Hệ quả:* Không được dùng `review_comment_title` để phân tích xu hướng xuyên suốt 2016–2018; nếu người dùng hỏi về tiêu đề review giai đoạn trước 04/2018, Agent phải cảnh báo/từ chối.

2. **Boundary Truncation / Sparsity Drift (Đầu & Cuối chuỗi thời gian):**
   - **Đầu chuỗi (`2016-09` – `2016-12`):** Tháng 09/2016 chỉ có **4 đơn**, tháng 10 có **324 đơn**, **tháng 11/2016 = 0 đơn** (đứt gãy hoàn toàn), tháng 12/2016 chỉ có **1 đơn**.
   - **Cuối chuỗi (`2018-09` – `2018-10`):** Snapshot dữ liệu bị cắt từ cuối 08/2018; tháng 09/2018 chỉ còn **16 đơn** (93.75% là `canceled`/`unavailable`), tháng 10/2018 chỉ còn **4 đơn** (100% hủy/không khả dụng) và **0 review**.
   - *Hệ quả:* So sánh tăng trưởng theo tháng/quý (MoM/QoQ) nếu không cắt khung ổn định (`2017-01` → `2018-08`) sẽ cho ra kết luận sai lệch nghiêm trọng ("doanh thu sụp 99% tháng 9/2018").

3. **Operational Spike Drift (`2017-11` & `2018-02`–`2018-03`):**
   - Tháng `2017-11` (Black Friday) lượng đơn tăng vọt lên **7,544 đơn** kéo tỷ lệ giao trễ từ ~5% lên **13.83%**.
   - Giai đoạn `2018-02`–`2018-03`, tỷ lệ giao trễ vọt lên **15.58%** và **20.75%**, kéo điểm `review_score` trung bình giảm mạnh từ ~4.2 xuống **3.73**.

---

## 3. Danh sách Vấn đề Ưu tiên hóa (Issue Log)

> **Thang ưu tiên (Severity × Business Impact):**
> - **P0 (Critical):** Làm sai lệch trực tiếp KPI tài chính, doanh thu, định danh khách hàng, hoặc gây nhân đôi số liệu khi join. Phải xử lý/quy ước trước khi tính Signal.
> - **P1 (High):** Làm méo phân khúc, xu hướng theo thời gian, hoặc chất lượng lọc/nhóm sản phẩm & đánh giá.
> - **P2 (Medium/Low):** Lỗi cục bộ tỷ lệ nhỏ hoặc bất thường metadata, cần gắn cờ `data_caveat` để minh bạch.

| ID | Bảng & Cột | Mô tả & Bằng chứng định lượng | Phân loại | Severity | Tác động nghiệp vụ (KPI / Signal bị ảnh hưởng) | Định hướng xử lý sơ bộ (Tuần 2) |
|---|---|---|---|---|---|---|
| **ISS-01** | `customers` (`customer_id` vs `customer_unique_id`) | 99,441 `customer_id` (trùng 1–1 với đơn) nhưng chỉ 96,096 `customer_unique_id` (tỷ lệ mua lại ~3.12%) | Grain / Schema | **P0** | Dùng nhầm `customer_id` làm sai hoàn toàn toàn bộ tín hiệu RFM (`frequency`, `recency`, `monetary`, retention) | Quy ước bắt buộc mọi signal cấp khách dùng `customer_unique_id` |
| **ISS-02** | `orders` (`order_purchase_timestamp`) | Giai đoạn `2016-09..12` cực thưa (tháng 11 = 0 đơn) và `2018-09..10` bị cắt cụt (20 đơn, 95% hủy/unavailable) | Time Drift | **P0** | Làm sai lệch nghiêm trọng báo cáo tăng trưởng MoM/QoQ và tính `recency_days` nếu chọn sai mốc `as_of_date` | Giữ dữ liệu + gắn cờ `is_complete_period`; cố định `as_of_date = 2018-08-31` cho phân tích xu hướng |
| **ISS-03** | `geolocation` (toàn bảng) | **261,831 dòng trùng hoàn toàn (26.18%)**; 19,015 zip trải trên 1,000,163 dòng; **42 tọa độ ngoài biên giới Brazil** | Duplicate / Outlier | **P0** | Join trực tiếp `customers`/`sellers` với `geolocation` gây nổ dòng (fan-out >50x), làm sai mọi phép tính `SUM`/`COUNT` | Tạo bảng dim `dim_geolocation` đã dedup & lấy median `(lat, lng)` theo zip (lọc 42 tọa độ ngoài Brazil) |
| **ISS-04** | `order_payments` vs `order_items` | **249 đơn** có `|SUM(payment_value) - SUM(price + freight)| > 1.00 BRL` (lệch tối đa **182.81 BRL**); **1 đơn** thiếu payment; **9 dòng** `payment_value <= 0`; **3 dòng** `payment_type = 'not_defined'`; **2 dòng** `payment_installments = 0` | Financial Recon / Sanity | **P0** | Gây lệch đối soát giữa doanh thu theo đơn hàng và doanh thu theo thanh toán | Chốt 1 nguồn duy nhất cho `monetary_total` (từ `order_items` của đơn hợp lệ) + gắn cờ `has_payment_mismatch` |
| **ISS-05** | `order_reviews` (`review_comment_title`, `review_comment_message`) | `review_comment_title` null **88.34%** (thực chất **~100% null trước 04/2018**, tụt xuống ~61% sau 04/2018); `review_comment_message` null **58.70%** | Null / Structural Drift | **P1** | Không thể dùng `review_comment_title` làm signal hoặc phân tích xuyên suốt; dễ tạo kết luận sai khi so sánh 2017 vs 2018 | Giữ nguyên + gắn `data_caveat` cho cột text review; không đưa vào core signals; Agent từ chối/cảnh báo nếu hỏi sâu về title trước 04/2018 |
| **ISS-06** | `orders` (mốc thời gian & trạng thái) | **1,359 đơn** `carrier_date < approved_at`; **166 đơn** `carrier_date < purchase_timestamp`; **23 đơn** `delivered_date < carrier_date`; **8 đơn** `status='delivered'` nhưng null `delivered_date`; **14 đơn** `delivered` nhưng null `approved_at`; **6 đơn** `canceled` nhưng có `delivered_date` | Temporal Logic | **P1** | Làm âm thời gian giao hàng (`delivery_days < 0`) hoặc sai tỷ lệ `late_delivery_rate` | Giữ bản ghi + gắn cờ `has_timestamp_anomaly = True`; loại khỏi phép tính trung bình thời gian giao hàng |
| **ISS-07** | `order_reviews` (`review_id`, `order_id`, `review_creation_date`) | `review_id` bị trùng trên nhiều đơn (99,224 dòng nhưng chỉ 98,410 `review_id` và 98,673 `order_id`); **74 review** có `review_creation_date < order_purchase_timestamp` | Key / Temporal Logic | **P1** | Join 1:N từ `orders` sang `order_reviews` làm trùng đơn; `review` trước ngày mua gây rủi ro **future/past time leakage** | Aggregate về 1 dòng/`order_id` (`avg_review_score`, `latest_review_date`) + gắn cờ 74 dòng lỗi ngày |
| **ISS-08** | `products` & `category_translation` | **610 sản phẩm (1.85%)** null đồng thời `category_name`, `name_lenght`, `description_lenght`, `photos_qty`; **13 sản phẩm** thuộc 2 danh mục (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`) thiếu bản dịch EN; **4 sản phẩm** `weight_g = 0`; **2 sản phẩm** null toàn bộ kích thước/trọng lượng; tên cột gốc sai chính tả (`lenght`) | Null / Mapping / Schema | **P1** | Làm rớt đơn hàng nếu `INNER JOIN` bảng dịch hoặc xuất hiện nhóm `NULL` trong `favorite_category` | `LEFT JOIN` bảng dịch + bổ sung thủ công 2 bản dịch EN + gán `"unknown"` cho 610 SP thiếu category; chuẩn hóa tên cột ở Clean Layer |
| **ISS-09** | `orders` thiếu `order_items` / `order_reviews` | **775 đơn** không có dòng trong `order_items` (chủ yếu `unavailable`: 603, `canceled`: 164, `created`: 5, `invoiced`: 2, `shipped`: 1); **768 đơn** chưa có review | Completeness | **P2** | Ảnh hưởng nếu dùng `INNER JOIN` sẽ vô tình làm mất đơn hủy khi tính `cancel_rate` | Dùng `LEFT JOIN` từ `orders`; tách rõ tập đơn hợp lệ (`delivered`) vs toàn bộ đơn khi tính `cancel_rate` |
| **ISS-10** | `customers` & `sellers` zip vs `geolocation` | **278 khách hàng** và **7 người bán** có `zip_code_prefix` không tồn tại trong bảng `geolocation` | FK Integrity | **P2** | Mất tọa độ bản đồ nếu `INNER JOIN` `geolocation` | Dùng `LEFT JOIN` với `dim_geolocation`; fallback theo `city/state` nếu cần phân tích vùng miền |

---

## 4. Phân tách Lỗi thật vs Đặc thù Tự nhiên (Tránh Báo động giả / False Positives)

Để đảm bảo tỷ lệ phát hiện đúng cao và không gắn nhầm hành vi bình thường thành lỗi:
- **`freight_value == 0` (383 dòng trong `order_items`):** **Không phải lỗi** — đây là chương trình miễn phí vận chuyển (freeship).
- **`order_delivered_customer_date` null 2.98% (2,965 dòng) và `order_delivered_carrier_date` null 1.79% (1,783 dòng):** Phần lớn là **đặc thù tự nhiên** của các đơn ở trạng thái `canceled`, `unavailable`, `invoiced`, `processing`, `shipped` chưa giao tới khách. **Chỉ có 8 dòng** là lỗi thật (`status == 'delivered'` nhưng vẫn null `delivered_customer_date`, đã ghi tại `ISS-06`).
- **Đơn `canceled`/`unavailable` thiếu `order_items` (767/775 dòng):** Phần lớn là đơn bị hủy trước khi chốt item. Chỉ **3 dòng** ở trạng thái `invoiced` (2) và `shipped` (1) mà thiếu `order_items` là bất thường thật sự.
- **1 đơn có nhiều dòng trong `order_payments`:** Là hành vi bình thường khi khách thanh toán kết hợp voucher + thẻ tín dụng (không phải duplicate key).

---

## 5. Trả lời 3 Câu hỏi Tự kiểm tra M1

1. **Một dòng trong bảng `orders` là gì? Còn `order_items`?**
   - `orders`: 1 dòng = **1 đơn hàng** (`order_id` duy nhất, 99,441 đơn).
   - `order_items`: 1 dòng = **1 sản phẩm (line item) trong một đơn hàng** (khóa ghép `(order_id, order_item_id)`, 112,650 dòng trên 98,666 đơn).
2. **Cột nào có tỷ lệ null cao nhất? Nó có quan trọng không?**
   - Cao nhất là `order_reviews.review_comment_title` (**88.34%** toàn tập; đặc biệt **~100% null trước 04/2018**), tiếp theo là `review_comment_message` (**58.70%**).
   - Về mức độ quan trọng: **không quan trọng** cho các signal định lượng cốt lõi (RFM, doanh thu, `review_score` có 0% null), nhưng **rất quan trọng phải gắn cảnh báo** vì chứa structural drift theo thời gian — nếu dùng để phân tích văn bản xuyên giai đoạn sẽ dẫn đến kết luận sai. (Lưu ý: nếu bộ dữ liệu giao riêng có cài lỗi làm null ~99% một cột nghiệp vụ quan trọng khác, chạy lại `notebooks/01_data_profiling.ipynb` sẽ lập tức hiện đỏ ngay đầu biểu đồ mục 1.3).
3. **Có khách hàng nào xuất hiện trong `orders` nhưng không có trong `customers` không?**
   - Trên bộ Olist gốc hiện tại: **0 dòng** (`orders.customer_id` khớp 100% 1–1 với `customers.customer_id`, 99,441/99,441). Kiểm tra này đã được tự động hóa ở mục 1.5a của notebook để bắt ngay lập tức nếu bộ dữ liệu cài lỗi có khóa ngoại bị gãy.
