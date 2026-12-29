# Signal Catalog: 15 signal và 4 profiling

> **Bộ signal nhóm chốt ngày 29/12/2026**, đồng bộ trực tiếp với kết quả EDA chống rò rỉ trên tầng Silver (NB03) tại ngày mốc **`as_of_date = 2018-08-31`**.
> Kế hoạch và phân công: [plan_m2.md](plan_m2.md). Chi tiết cách chọn 119 → 15 signal & 4 profiling: [signal_selection.md](signal_selection.md). Code pipeline hiện tại: [gold_signals.py](../../src/pipeline/gold_signals.py).
>
> **Một nguồn duy nhất:** định nghĩa, tên nhãn và số liệu trong tài liệu này khớp với [`gold_signals.py`](../../src/pipeline/gold_signals.py) và [notebook 03](../../notebooks/03_m2_eda_signals_consolidated.ipynb). Khi đổi một signal, sửa cả ba nơi trong cùng một PR.

## 1. Cách chọn signal

Từ **119 tín hiệu, biến ứng viên và chỉ số** đề xuất trong M2 (`docs/m2/plan_m2.md` và các notebook EDA của nhóm), danh mục active được tinh gọn về **15 signal chính thức** (`15 GIỮ · 30 GỘP · 30 LOẠI · 44 GÁC LẠI CHO AGENT M4 & M3 DQ`) dựa trên hai cổng kiểm định bắt buộc:

| Tiêu chí | Cách làm | Ví dụ giữ | Ví dụ loại |
|---|---|---|---|
| **Nghiệp vụ** | Đóng vai Marketing, CSKH, Sales: biết signal này thì có làm khác đi không? | `customer_status`: biết lúc nào chăm sóc / mời lại | `pg1_product_photos_tier`: chỉ phản ánh bóng loại hàng (tiêu dùng vs đồ bền), không phải chất lượng UX |
| **Thống kê & bền theo năm** | Đo khả năng phân tách/dự báo trên cả **2017** và **2018** theo thiết kế chống rò rỉ (*point-in-time / out-of-time*). Hai biến trùng nghĩa thì giữ biến mạnh hơn | `seller_first_30d_orders`: bền ở cả hai năm (`0.7328 / 0.7662`) | `seller_handover_late_rate` / `seller_prior_late_ho_eb10`: đảo chiều drift `2017 → 2018` (`OOT ΔAUC = -0.0096`) |

**Ngôn ngữ diễn giải:** Mọi kết quả chỉ phản ánh mối liên hệ lịch sử (*"đi cùng"*, *"liên quan tới"*, *"phản ánh"*, *"báo trước"*), không khẳng định quan hệ nhân quả khi chưa có thử nghiệm đối chứng A/B.

## 2. Tóm tắt 15 Signal theo 4 Profiling

### Bảng catalog

Mỗi dòng tóm tắt một Feature Card ở mục 4–7. Mẫu card gồm 9 mục nhóm chốt ngày 23/12 (điểm 12 trong [plan_m2.md](plan_m2.md)), thêm mục Giá trị.

| # | Signal | Định nghĩa | Granularity | Nguồn (bảng Silver) | Khi chưa có dữ liệu | Dùng cho đối tượng mới |
|---:|---|---|---|---|---|---|
| 1 | `monetary_total` | Tổng tiền hàng các đơn đã giao, không gồm phí ship | `customer_unique_id` | `orders` | 0 | Có, từ đơn đầu đã giao |
| 2 | `customer_sector` | Nhóm ngành khách mua nhiều lần nhất | `customer_unique_id` | `orders`, `order_items`, `products` | `unknown` | Có, từ đơn đầu |
| 3 | `installment_preference` | Cách trả tiền khách dùng nhiều nhất | `customer_unique_id` | `orders`, `order_payments` | `other` | Có, từ đơn đầu |
| 4 | `customer_status` | Trạng thái theo đơn gần nhất: cần chăm sóc, chờ, mời lại được, ngủ đông | `customer_unique_id` | `orders`, `order_reviews` | `wait` | Có, từ đơn đầu |
| 5 | `basket_type *` | Đơn 1 món, nhiều món cùng shop hay nhiều shop | `order_id` | `orders` | Không xảy ra | Có, lúc đặt hàng |
| 6 | `region_late_risk *` | Bang của khách trễ nhiều hay ít hơn mức chung của sàn | `order_id` | `orders` | `null` | Có, theo lịch sử của bang |
| 7 | `days_to_promise_at_handover *` | Số ngày còn lại tới ngày hẹn khi bàn giao vận chuyển | `order_id` | `orders` | `null` | Có, lúc bàn giao |
| 8 | `product_recent_orders` | Số đơn trong 28 ngày gần nhất | `product_id` | `orders`, `order_items` | 0 | Có, thấp hơn thực tế nếu bán dưới 28 ngày |
| 9 | `product_growth *` | Món bán chạy đang tăng, giữ nhịp hay chậm lại | `product_id` | `orders`, `order_items` | `null` | Hạn chế, cần nền 8 tuần |
| 10 | `category_growth` | Thị phần của ngành đang tăng hay giảm | Ngành, gắn vào `product_id` | `orders`, `order_items`, `products` | `null` | Có, theo ngành |
| 11 | `category_season *` | Dịp lễ mà ngành bán tăng rõ | Ngành, gắn vào `product_id` | `orders`, `order_items`, `products` | `null` | Có, theo ngành |
| 12 | `product_early_bad_reviews *` | Số đánh giá 1–2★ trong 10 đánh giá đầu | `product_id` | `orders`, `order_items`, `order_reviews` | `null` | Không, cần đủ 10 đánh giá |
| 13 | `seller_order_drop` | Mức giảm số đơn 30 ngày gần nhất so với 60 ngày trước | `seller_id` | `orders`, `order_items` | `null` | Hạn chế, cần 90 ngày lịch sử |
| 14 | `seller_first_30d_orders` | Số đơn trong 30 ngày đầu bán hàng | `seller_id` | `orders`, `order_items` | Không có dòng | Có, số tạm tính nếu dưới 30 ngày |
| 15 | `seller_prior_bad_rate *` | Tỷ lệ đơn bị 1–2★ của người bán | `seller_id` | `orders`, `order_items`, `order_reviews` | `null` | Không, cần đủ 10 đánh giá |

Khách chưa mua lần nào không có dòng trong `customer_signals`, vì Olist chỉ ghi nhận khách đã đặt hàng. Khi được hỏi về nhóm này, agent phải từ chối, không trả về `0`.

### Bằng chứng thống kê

> **Lưu ý chống trộn target:** Các cột AUC dưới đây đo trên **những target khác nhau** (độ bền lặp lại, rủi ro `1–2★`/giao trễ, động lượng SP/ngành, suy giảm/ngưng bán của shop), **không so sánh trực tiếp AUC giữa các dòng khác target**. Luôn đọc kèm **target, cỡ mẫu/tỷ lệ nền và chênh lệch/Lift**.

| # | Signal (`snake_case`) | Profiling | Target kiểm chứng | Bằng chứng & Chênh lệch / Lift (`as_of_date = 2018-08-31`) | AUC `2017 / 2018` |
|---:|---|---|---|---|---|
| 1 | `monetary_total` | Khách hàng | *(Nghiệp vụ)* Lặp lại 180d phẳng | Top 10% (`>= 279.99 BRL`) = **41.10% GMV**, nhưng **93.35%** mua 1 lần; Q1–Q4 phẳng (`1.70%–1.84%`) | *(Không dùng dự báo: `0.50 / 0.51`)* |
| 2 | `customer_sector` | Khách hàng | Lặp lại cùng ngành (12 nhóm) | **48.83%** chọn lại đúng ngành vs **15.13%** ngẫu nhiên (**lift 3.23×**) | **`0.7704 / 0.6941`** *(OvR: `0.7526 / 0.6710`)* |
| 3 | `installment_preference` | Khách hàng | Tiếp tục góp `>=6` kỳ (n=1,981) | `cc_6plus`: **16.10%** đơn, **32.00% GMV** (`~23.05 BRL/tháng`); **46.61%** tiếp tục vs `cc_1x` **11.61%** / `boleto` **4.86%** | **`0.7576 / 0.7420`** |
| 4 | `customer_status` | Khách hàng | *(Máy trạng thái điều phối)* | `94,703` khách: `needs_care` **1,659** · `wait` **4,874** · `ready_to_reoffer` **9,146** · `dormant` **79,024** | *(Không đo)* |
| 5 | `basket_type *` | Đơn hàng | Đánh giá `1–2★` | `multi_seller` (`1.32%` đơn): **47.20%** `1–2★` (đúng hẹn vẫn **46.78%**) vs `1_item` **11.25%** (**~4.2×**) | `0.5592 / 0.5667` *(đúng hẹn: `0.5795 / 0.6057`)* |
| 6 | `region_late_risk *` | Đơn hàng | Giao trễ | Nửa bang rủi ro cao (nền 2017): **10.03% / 13.20%** vs **3.79% / 5.65%**; EB mở rộng: **7.49% / 13.08%** vs **4.44% / 5.47%** | `0.6036 / 0.5610` *(2017→2018 OOT: `0.6146`)* |
| 7 | `days_to_promise_at_handover *` | Đơn hàng | Giao trễ | Còn `<= 3` ngày khi bàn giao: **49.23%** trễ (`2017-06+`; toàn kỳ **50.81%**) vs **6.25%** khi `> 7` ngày | `0.5915 / 0.5847` *(toàn kỳ: `0.6110 / 0.5847`)* |
| 8 | `product_recent_orders` | Sản phẩm | Bán `>= 5` đơn kỳ 28d kế | `>= 10` đơn/28d: **72.10%** (`78.58%` top 5%) vs `3–4` đơn **12.04%**; `31/08`: **28** hot, **101** nhịp `5–9` | **`0.7920 / 0.7506`** |
| 9 | `product_growth *` | Sản phẩm | Trụ lại top 5% kỳ sau | Top 25% tăng nóng: **37.92% / 32.50%** vs **48.05% / 52.82%** nhóm bán đều *(đảo chiều trung bình)* | `0.5784 / 0.6275` *(loại BF/đình công: `0.5878 / 0.6390`)* |
| 10 | `category_growth` | Sản phẩm | Giữ trên nền tuần 5–8 | Top 25% ngành tăng: **71.43% / 76.27%** (tuần 1–8: **74.60% / 86.44%**) vs **15.87% / 17.24%** nhóm cuối | **`0.7710 / 0.7439`** *(w1–8: `0.7943 / 0.7943`)* |
| 11 | `category_season *` | Sản phẩm | Lift mùa vụ `z >= 1.6` | **`perfumery` Valentine 12/06** lặp cả 2 năm (**1.31× / 1.20×**); Thiếu nhi, BF (`4.20×` sàn), Giáng sinh mới **1 mùa** | *(Kiểm định z-score & lặp mùa)* |
| 12 | `product_early_bad_reviews *` | Sản phẩm | Đánh giá `1–2★` sau review #10 | `>= 3/10` xấu: **14.43%** xấu về sau vs **5.49%** ở `0/10` (**~2.6×**); `31/08`: **44** SP (90d) / **87** toàn kỳ | `0.5713 / 0.5844` *(cấp SP: `0.6905`)* |
| 13 | `seller_order_drop` | Người bán | Mất `>= 50%` đơn sau 3 tháng | Sụt `>= 50%`: **66.39%** (giữ **42.30%** doanh thu nền) vs **22.26%** ổn định; `31/08`: **71** shop sụt | **`0.7728 / 0.7603`** *(doanh thu: `0.7576 / 0.7335`)* |
| 14 | `seller_first_30d_orders` | Người bán | Không có đơn 60d kế (`proxy`) | `1` đơn/30d đầu: **53.34%** ngưng bán 60d (**38.42%** 150d) vs `>= 10` đơn **2.76%** (**0.92%**); `31/08`: **25** shop mới tốt | **`0.7328 / 0.7662`** |
| 15 | `seller_prior_bad_rate *` | Người bán | Đơn mới bị `1–2★` (`n >= 10`) | `> 30%` xấu: **27.12%** vs **11.84%** ở `< 10%` *(chỉ đơn 1 shop: **26.97% vs 11.12%**)*; `31/08`: **261**/1,250 shop `>= 20%` | `0.5642 / 0.5651` *(1 shop: `0.5674 / 0.5644`)* |

`*` = AUC đơn biến dưới `0.65` ở ít nhất một năm (cờ cảnh báo rủi ro trên nhóm hẹp). Riêng `category_season *` mới có **1 mùa** cho các dịp lễ tháng 10–12 (`perfumery` Valentine `12/06` đã lặp lại qua 2 mùa).

## 3. Quy ước chung & Chống rò rỉ dữ liệu

- **Cửa sổ thời gian & Ngày mốc:** `2017-01-01` đến **`as_of_date = 2018-08-31`** (`99,092` đơn mua trong cửa sổ). Loại năm `2016` quá thưa (`2016-11` không có đơn) và tháng `2018-09`–`10` bị cắt cụt (`20` đơn chưa giao).
- **Đơn hợp lệ:** Có ít nhất 1 dòng `order_items` (`items_price_total > 0`), không phải `canceled` hoặc `unavailable` (775 đơn không có hàng bị loại khỏi doanh thu ở Gold, vẫn giữ ở Silver). Vì dữ liệu không có `canceled_at`, đơn huỷ sau ngày mốc có thể bị loại (leak nhẹ, đã ghi nhận).
- **Đã giao (point-in-time):** Lọc theo **`order_delivered_customer_date <= as_of_date`** (trong Silver/Gold hiện ánh xạ thành `order_delivered_ts`), **tuyệt đối không chỉ dựa vào `order_status == 'delivered'`**. Có đúng **59 đơn** mua trước `31/08/2018` nhưng giao sau mốc phải coi là chưa giao (`pending_delivery`).
- **Cờ giao trễ an toàn:** Silver coalesce `is_delivered_late` thành `False` (0 null), làm lọt 8 đơn giao thiếu ngày và 242 đơn `has_timestamp_anomaly`. Mọi phép tính giao trễ (`datediff(delivered, estimated) > 0`) **bắt buộc lọc `delivery_delay_days.notna() & ~has_timestamp_anomaly`** (giữ nguyên `1,132` đơn `is_approval_logged_late`).
- **Đánh giá:** Khóa chính `(review_id, order_id)`. Mỗi đơn lấy đánh giá có `review_answer_ts` muộn nhất **sau khi cắt `review_answer_ts <= as_of_date`**; loại bỏ `has_review_before_purchase` (so theo **NGÀY**, `64` dòng). Lưu ý ô nhập tiêu đề mới ra mắt `2018-04-26` (`is_post_title_form_launch`).
- **Doanh thu (GMV):** Tổng `order_items.price` (không gồm `freight_value`). **Không phải lợi nhuận** vì dữ liệu không có giá vốn (`COGS`).
- **Đơn mua thực (`purchase_group_id`, quy tắc 24 giờ):** Các đơn giao hợp lệ liên tiếp của cùng `customer_unique_id` cách nhau **`<= 24 giờ`** gộp thành 1 lần mua thực (`93,039` khách `PG1`, `1,981` khách mua lại = `2.13%`). Luôn enforced khi đo độ bền lặp lại (`#2`, `#3`) để tránh đơn tách giỏ làm phồng tính nhất quán; với cửa sổ `90d/180d` bắt buộc `days_to_pg2 > 0`.
- **Grain & Chống nhân dòng:** Không bao giờ join thẳng `order_items × order_payments × order_reviews` (gây phồng GMV `+4.6%`); luôn tổng hợp về `order_id` trước. Độ hạt khách hàng thực là **`customer_unique_id`** (`96,096` khách thực vs `99,441` `customer_id`).

| Bảng Gold | Mỗi dòng là | Số dòng tại `2018-08-31` |
|---|---|---|
| `customer_signals` | một `customer_unique_id` | `94,703` |
| `order_signals` | một `order_id` | `97,905` |
| `product_signals` | một `product_id` | `32,578` |
| `seller_signals` | một `seller_id` | `3,029` |

Chạy bằng `python -m src.pipeline.gold_signals --dataset-version kaggle_v1`; kết quả ghi vào `gold/<dataset_version>/<bảng>/as_of=<ngày mốc>` trên MinIO. Chưa nối vào `run_all.py` và chưa nạp PostgreSQL.

---

## 4. Profiling khách hàng

**Ghép lại biết được:** liên hệ lúc nào, mời món gì, ghi giá ra sao. Ví dụ: khách mua chăn ga `158 BRL`, góp `8` kỳ, nhận hàng `25` ngày trước không gặp vấn đề → mời món trang trí khoảng `100 BRL` và ghi *"khoảng 12,5 BRL mỗi tháng"*.

### 1. `monetary_total`

Tổng tiền khách đã mua. **Dùng để:** ưu tiên khách chi nhiều (phân tầng VIP).

**Dẫn chứng (`as_of_date = 2018-08-31`):** Top 10% (`>= 279.99 BRL`) tạo **41.10% GMV**, nhưng **93.35%** chỉ mua 1 lần; tỷ lệ lặp lại 180d theo tứ phân vị đơn đầu phẳng (`1.70%–1.84%`). Chọn thuần theo **nghiệp vụ** (AUC lặp lại: `0.495 / 0.508`).

| Mục | Nội dung |
|---|---|
| Tên | `monetary_total` |
| Định nghĩa | Tổng `order_items.price` của các đơn đã giao hợp lệ (`<= as_of_date`), **không gồm phí ship và không phải lợi nhuận (không có COGS)** |
| Giá trị | Số tiền BRL, `decimal(12,2)` |
| Granularity | `customer_unique_id` |
| Nguồn (Silver) | `orders.items_price_total`, `orders.order_delivered_ts`, `orders.order_status`, `orders.order_purchase_ts` |
| SQL | `COALESCE(SUM(CASE WHEN delivered_ts IS NOT NULL THEN items_price_total END), 0)`. Câu đầy đủ: `CUSTOMER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `0`: `1,664` khách chưa có đơn giao tính đến ngày mốc |
| Đối tượng mới | Có, từ đơn đầu đã giao |
| Kiểm tra leak | Đơn giao sau ngày mốc không tính, dù `order_status == 'delivered'` (59 đơn) |
| Vấn đề M1 liên quan | `EDA-OLI-01-003` (nhân dòng khi join), `EDA-OLI-04-007`, `EDA-OLI-01-009` |

### 2. `customer_sector`

Khách hay mua nhóm ngành nào. **Dùng để:** gợi ý món cùng ngành khi mời mua lại.

**Dẫn chứng (12 nhóm NB03, `n = 1,927` cặp mua lại hợp lệ `PG1→PG2` đã gộp 24h):** **48.83%** khách mua lại chọn đúng nhóm ngành cũ so với **15.13%** ngẫu nhiên (**lift `3.23×`**; Candidate AUC **`0.7704 / 0.6941`**, OvR `0.7526 / 0.6710`).

| Mục | Nội dung |
|---|---|
| Tên | `customer_sector` |
| Định nghĩa | Nhóm ngành có nhiều lần mua thực nhất (các đơn cách nhau `<= 24 giờ` là một lần; hoà → lần gần nhất). Ngành của đơn là ngành của món đắt nhất, theo bảng ánh xạ **12 nhóm ngành** NB03; loại `'unknown'` khi chọn ngành ưu tiên nếu khách có đơn biết danh mục (nếu tất cả đều thiếu danh mục thì trả `'unknown'`) |
| Giá trị | `home_appliances`, `home_furniture`, `electronics_tech`, `health_beauty`, `fashion_accessories`, `sports_leisure`, `toys_baby_gifts`, `garden_construction_tools`, `auto`, `books_stationery_media`, `pet_shop`, `food_drinks`, `other` (`market_place`), `unknown` |
| Granularity | `customer_unique_id` |
| Nguồn (Silver) | `order_items.price`, `order_items.product_id`, `products.product_category_name_en`, `orders.order_purchase_ts` |
| SQL | `max_by(sector, struct(sector <> 'unknown', n, last_ts, sector))` (`n` là số lần mua thực của khách trong ngành). Câu đầy đủ: `CUSTOMER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `unknown` nếu toàn bộ sản phẩm khách mua bị thiếu danh mục (`610` SP, `1.41%` đơn, `1.30%` GMV) |
| Đối tượng mới | Có, từ đơn đầu |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc; gộp `purchase_group_id <= 24h` khi đo độ bền lặp lại; bảng ánh xạ ngành cố định |
| Vấn đề M1 liên quan | `EDA-NUL-01-053` (thiếu danh mục), `EDA-REL-01-026` (thiếu bản dịch) |

### 3. `installment_preference`

Khách thích trả góp dài/ngắn hay trả một lần. **Dùng để:** chọn cách niêm yết giá (theo tháng vs trả thẳng vs nhắc Boleto).

**Dẫn chứng (`n = 1,981` cặp mua lại đã gộp 24h):** Nhóm thẻ `cc_6plus` chiếm **16.10%** đơn nhưng tạo **32.00% GMV** (trung vị **`23.05 BRL/tháng`**). **46.61%** khách `cc_6plus` tiếp tục góp `>= 6` kỳ ở lần mua 2 so với **`11.61%`** ở `cc_1x` và **`4.86%`** ở `boleto` (gộp `cc_1x + boleto` = `8.53%`). AUC: **`0.7576 / 0.7420`** (riêng thẻ→thẻ `n=1,412`: `0.7165 / 0.6999`).

| Mục | Nội dung |
|---|---|
| Tên | `installment_preference` |
| Định nghĩa | Cách trả của nhiều đơn nhất (hoà → đơn gần nhất). Cột phụ `last_monthly_payment`: tính **`SUM(order_payments.payment_value) / MAX(order_payments.payment_installments)` trên riêng các dòng `payment_type = 'credit_card'`** (**không** dùng `orders.payment_total` vì trộn voucher/boleto) |
| Giá trị | `cc_6plus` (thẻ, `>= 6` kỳ), `cc_2_5x` (thẻ, `2–5` kỳ), `cc_1x` (thẻ, `1` kỳ), `boleto`, `other` |
| Granularity | `customer_unique_id` |
| Nguồn (Silver) | `orders.primary_payment_type`, `orders.max_installments`, `orders.order_purchase_ts`; cột phụ: `order_payments.payment_type`, `order_payments.payment_value`, `order_payments.payment_installments` |
| SQL | `max_by(pay_style, struct(n, last_ts, pay_style))` (`n` là số đơn theo từng cách trả). Câu đầy đủ: `CUSTOMER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `other` nếu không trả bằng thẻ hoặc boleto; 80 đơn thiếu `payment_sequential = 1` lấy bằng `ROW_NUMBER()` |
| Đối tượng mới | Có, từ đơn đầu |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc; gộp `purchase_group_id <= 24h` khi đo độ bền lặp lại |
| Vấn đề M1 liên quan | `EDA-OLI-07-067`, `EDA-OLI-07-070`, `EDA-OLI-01-018` |

### 4. `customer_status`

Trạng thái điều phối CSKH / CRM theo đơn gần nhất. **Dùng để:** chặn quảng cáo cho khách gặp sự cố và mở chiến dịch đúng cửa sổ `14–60` ngày sau giao.

**Bản CHÍNH — 4 trạng thái (`n = 94,703` khách có đơn hợp lệ không `canceled`/`unavailable`):**

| Trạng thái (`snake_case`) | Quy tắc ưu tiên (xét từ trên xuống) | Số khách tại `2018-08-31` | Tỷ trọng |
|---|---|---:|---:|
| `needs_care` | Đã giao `<= 60` ngày **và** (giao trễ sạch **hoặc** `1–2★`) | **`1,659`** | `1.75%` |
| `wait` | Chưa giao tại ngày mốc (gồm 59 đơn giao T9) **hoặc** mới nhận `< 14` ngày | **`4,874`** | `5.15%` |
| `ready_to_reoffer` | Đã giao `14–60` ngày, giao đúng hẹn và không bị `1–2★` | **`9,146`** | `9.66%` |
| `dormant` | Đã giao `> 60` ngày chưa quay lại *(xem bản 7-state để tách `> 180d`)* | **`79,024`** | `83.44%` |

Cột phụ `days_since_delivery`: số ngày từ khi nhận đơn gần nhất. Dùng cột này để tách khách `dormant` lâu hơn, ví dụ quá `180` ngày.

**Bảng tham chiếu trong notebook 03 — `customer_status_7` (`n = 95,774` khách, gồm cả `canceled`/`unavailable`). Không phải signal chính thức và không có trong Gold:**

Dùng để tra cứu khi cần xem khách **chưa giao/đã huỷ nhưng đã chấm `1–2★ <= 60d`** (`+264` khách, đang nằm trong `wait`) và tách riêng **`dormant_61_180d`** vs **`churned_gt_180d`**.

| Trạng thái (`customer_status_7`) | Ý nghĩa nghiệp vụ | Số khách tại `2018-08-31` | Tỷ trọng |
|---|---|---:|---:|
| `needs_care` | `<= 60d` giao trễ/1–2★ (`1,646`) **hoặc** chưa giao/huỷ có 1–2★ (`264`: `157` đang chờ + `107` huỷ/hết hàng) | **`1,910`** | `1.99%` |
| `canceled_or_unavailable` | Đơn cuối bị huỷ / hết hàng (chưa có `1–2★ <= 60d`) | **`1,011`** | `1.06%` |
| `pending_delivery` | Đang chờ giao tại `31/08` (gồm `26` đơn giao T9; `33` đơn còn lại trong 59 đơn đã vào `needs_care`) | **`1,541`** | `1.61%` |
| `wait_post_delivery` | Mới nhận `< 14` ngày (chờ trải nghiệm) | **`3,176`** | `3.32%` |
| `ready_to_reoffer` | `14–60` ngày, giao ổn, không `1–2★` | **`9,141`** | `9.54%` |
| `dormant_61_180d` | Ngủ đông vừa (`61–180` ngày từ lúc nhận) | **`27,359`** | `28.57%` |
| `churned_gt_180d` | Đã lâu `> 180` ngày chưa quay lại | **`51,636`** | `53.91%` |

| Mục | Nội dung |
|---|---|
| Tên | `customer_status` |
| Định nghĩa | Máy trạng thái theo đơn gần nhất (không đo AUC). Giao trễ chỉ tính khi `delivery_delay_days.notna() & ~has_timestamp_anomaly` |
| Giá trị | `needs_care`, `wait`, `ready_to_reoffer`, `dormant` |
| Granularity | `customer_unique_id` |
| Nguồn (Silver) | `orders.order_purchase_ts`, `orders.order_delivered_ts`, `orders.delivery_delay_days`, `orders.has_timestamp_anomaly`, `order_reviews.review_score`, `order_reviews.review_answer_ts`, `order_reviews.has_review_before_purchase` |
| SQL | `CASE WHEN delivered_ts IS NULL THEN 'wait' WHEN has_problem AND days_since <= 60 THEN 'needs_care' WHEN days_since < 14 THEN 'wait' WHEN days_since <= 60 THEN 'ready_to_reoffer' ELSE 'dormant' END` (`has_problem` là đơn gần nhất giao trễ hoặc bị `1–2★`). Câu đầy đủ: `CUSTOMER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `wait` nếu chưa nhận hàng |
| Đối tượng mới | Có, ngay từ đơn đầu |
| Kiểm tra leak | 59 đơn giao sau `31/08/2018` coi là chưa giao; chỉ lấy đánh giá `review_answer_ts <= as_of_date`, bỏ `has_review_before_purchase` |
| Vấn đề M1 liên quan | `EDA-OLI-03-020`, `EDA-NUL-01-042`, `EDA-REL-02-052` |

---

## 5. Profiling đơn hàng

**Ghép lại biết được:** đơn nào dễ trễ hoặc giao thiếu để chủ động báo khách trước.

### 5. `basket_type *`

Đơn 1 món, nhiều món cùng shop, hay nhiều shop. **Dùng để:** cảnh báo chủ động khi đơn tách nhiều kiện/nhiều người bán.

**Dẫn chứng (`1–2★` review target):** Đơn `multi_seller` (`1.32%` đơn) bị **`47.20%`** `1–2★` (ngay cả khi giao đúng hẹn vẫn **`46.78%`**) so với **`11.25%`** ở `1_item` (đúng hẹn `7.54%`) — gấp **`~4.2×`**. AUC: **`0.5592 / 0.5667`** (đúng hẹn: `0.5795 / 0.6057`).

| Mục | Nội dung |
|---|---|
| Tên | `basket_type` |
| Định nghĩa | `>= 2` người bán → `multi_seller`; `1` người bán và `>= 2` món → `multi_item_same_seller`; còn lại → `1_item` |
| Giá trị | `1_item`, `multi_item_same_seller`, `multi_seller` |
| Granularity | `order_id` |
| Nguồn (Silver) | `orders.distinct_seller_count`, `orders.item_count` |
| SQL | `CASE WHEN distinct_seller_count >= 2 THEN 'multi_seller' WHEN item_count >= 2 THEN 'multi_item_same_seller' ELSE '1_item' END`. Câu đầy đủ: `ORDER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | Không xảy ra (đơn 0 món bị loại khỏi Gold) |
| Đối tượng mới | Có, ngay lúc đặt hàng |
| Kiểm tra leak | Biết ngay tại thời điểm đặt hàng |
| Vấn đề M1 liên quan | `EDA-OLI-01-009` (đơn 0 món), `EDA-OLI-01-040` |

### 6. `region_late_risk *`

Rủi ro giao trễ theo bang của khách. **Dùng để:** cộng biên dự phòng ngày hẹn giao trên tuyến xa và theo dõi cú sốc vận chuyển theo tháng.

**Dẫn chứng (giao trễ target):** Nửa bang rủi ro cao (theo nền 2017) trễ **`10.03% (2017) / 13.20% (2018)`** vs **`3.79% / 5.65%`** nửa thấp (2017→2018 OOT AUC **`0.6146`**). Với *expanding Empirical Bayes prior* (`m = 20`), trên trung bình trễ **`7.49% / 13.08%`** vs **`4.44% / 5.47%`** (AUC **`0.6036 / 0.5610`**). Lưu ý cú sốc **T2–T3/2018** làm tăng vọt trễ liên bang (`17.5%`, `25.1%`).

| Mục | Nội dung |
|---|---|
| Tên | `region_late_risk` |
| Định nghĩa | Tỷ lệ trễ mở rộng (EB `m = 20`) của bang khách trước tháng đặt hàng (cột phụ `region_late_rate_prior`). Cao hơn tỷ lệ trễ chung của sàn cùng thời điểm là `high_risk`, còn lại là `low_risk`. **Bắt buộc lọc `delivery_delay_days.notna() & ~has_timestamp_anomaly`** |
| Giá trị | `high_risk`, `low_risk` |
| Granularity | `order_id` |
| Nguồn (Silver) | `orders.customer_state`, `orders.order_purchase_ts`, `orders.order_delivered_ts`, `orders.delivery_delay_days`, `orders.has_timestamp_anomaly` |
| SQL | `CASE WHEN (n_late + 20 * san.rate) / (n + 20) > san.rate THEN 'high_risk' WHEN san.rate IS NOT NULL THEN 'low_risk' END` (`n_late`, `n` là số đơn trễ và số đơn đã giao của bang trước tháng đặt hàng; `san.rate` là tỷ lệ trễ chung của sàn). Câu đầy đủ: `ORDER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | Bang ít đơn được kéo về tỷ lệ chung. `null` khi toàn sàn chưa có đủ `500` đơn đã giao trước đó (`2,505` đơn đầu 2017) |
| Đối tượng mới | Có, dùng lịch sử của bang |
| Kiểm tra leak | Chỉ dùng đơn đã giao và không anomaly **trước ngày 1** của tháng đặt hàng |
| Vấn đề M1 liên quan | `EDA-TIM-01-011`, `EDA-DIS-02-065` |

### 7. `days_to_promise_at_handover *`

Số ngày còn lại tới hạn hẹn khi bàn giao hãng vận chuyển. **Dùng để:** cảnh báo sớm và ưu tiên điều vận ngay lúc bàn giao.

**Dẫn chứng (giao trễ target):** Khi còn `<= 3` ngày tới hạn hẹn, **`49.23%`** đơn giao trễ (`2017-06+`; toàn kỳ **`50.81%`**) so với **`6.25%`** khi còn `> 7` ngày. AUC: **`0.5915 / 0.5847`** (toàn kỳ: `0.6110 / 0.5847`). Độ chính xác cao nhưng chỉ phủ `~10.6%` tổng đơn trễ.

| Mục | Nội dung |
|---|---|
| Tên | `days_to_promise_at_handover` |
| Định nghĩa | `datediff(order_estimated_delivery_date, order_delivered_carrier_date)` (theo **NGÀY**). `<= 3` ngày là vùng cảnh báo sắp trễ |
| Giá trị | Số ngày, `int` (có thể âm) |
| Granularity | `order_id` |
| Nguồn (Silver) | `orders.order_estimated_ts`, `orders.order_carrier_ts`, `orders.has_timestamp_anomaly` |
| SQL | `CASE WHEN NOT has_timestamp_anomaly THEN datediff(CAST(order_estimated_ts AS DATE), CAST(carrier_ts AS DATE)) END`. Câu đầy đủ: `ORDER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `null` nếu chưa bàn giao hoặc có `has_timestamp_anomaly` (847 đơn) |
| Đối tượng mới | Có, ngay khi bàn giao |
| Kiểm tra leak | Biết ngay lúc bàn giao; nếu bàn giao sau ngày mốc thì `null` |
| Vấn đề M1 liên quan | `EDA-TIM-02-019`, `EDA-TIM-02-023`, `EDA-NUL-01-047` |

---

## 6. Profiling sản phẩm

**Ghép lại biết được:** món nào nên đẩy, món nào nên nhập thận trọng, món nào cần kiểm tra chất lượng trước khi chạy quảng cáo.

### 8. `product_recent_orders`

Số đơn sản phẩm trong 28 ngày gần nhất. **Dùng để:** chọn sản phẩm chủ lực đủ sức cầu cho quảng cáo và gợi ý mua lại.

**Dẫn chứng (target bán `>= 5` đơn kỳ 28d kế):** SP đạt `>= 10` đơn/28d có **`72.10%`** tiếp tục đạt `>= 5` đơn (**`78.58%`** lọt top 5%) vs **`12.04%`** ở `3–4` đơn. AUC: **`0.7920 / 0.7506`** (`>= 3` đơn). Tại `31/08/2018`: **`28`** SP hot (`>=10`), **`101`** SP nhịp `5–9`.

| Mục | Nội dung |
|---|---|
| Tên | `product_recent_orders` |
| Định nghĩa | Số đơn khác nhau có `product_id` trong 28 ngày tính đến `as_of_date`. `>= 10`: hot, `5–9`: steady |
| Giá trị | Số đơn, `int` |
| Granularity | `product_id` |
| Nguồn (Silver) | `order_items.product_id`, `order_items.order_id`, `orders.order_purchase_ts` |
| SQL | `COUNT(CASE WHEN ts >= t0 - INTERVAL 28 DAYS THEN 1 END)` (`t0` là đầu ngày sau ngày mốc). Câu đầy đủ: `PRODUCT_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `0` nếu không có đơn trong 28 ngày |
| Đối tượng mới | Có (SP lên sàn `< 28` ngày có giá trị thấp hơn thực tế) |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-01-040`, `EDA-REL-02-089` (chỉ có SP đã bán) |

### 9. `product_growth *`

Tốc độ tăng giảm của sản phẩm trong nhóm bán chạy. **Dùng để:** đẩy hiển thị ngay nhưng nhập kho thận trọng (~60% mức đỉnh) vì xu hướng đảo chiều về trung bình.

**Dẫn chứng (target trụ lại top 5% kỳ sau):** Trong top 5% bán chạy, nhóm 25% tăng nóng nhất chỉ có **`37.92% (2017) / 32.50% (2018)`** trụ lại top 5% kỳ sau vs **`48.05% / 52.82%`** nhóm bán đều. AUC: **`0.5784 / 0.6275`** (loại BF/đình công: `0.5878 / 0.6390`).

| Mục | Nội dung |
|---|---|
| Tên | `product_growth` |
| Định nghĩa | `recent_4w / (prior_8w_avg_4w + 0.5)` trên nhóm top 5% số đơn. Từ P75 là `surging`, đến P25 là `cooling`, còn lại là `steady` (`50` / `59` / `90` SP tại `31/08/2018`) |
| Giá trị | `surging`, `steady`, `cooling` |
| Granularity | `product_id` |
| Nguồn (Silver) | `order_items.product_id`, `order_items.order_id`, `orders.order_purchase_ts` |
| SQL | `CASE WHEN growth >= p75 THEN 'surging' WHEN growth <= p25 THEN 'cooling' WHEN growth IS NOT NULL THEN 'steady' END` (`growth = n28 / (base28 + 0.5)`; `p25`, `p75` lấy trong nhóm top 5%). Câu đầy đủ: `PRODUCT_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `null` nếu ngoài nhóm top 5% được xét (`199` SP top 5% tại `31/08/2018`) |
| Đối tượng mới | Hạn chế (chủ yếu đo trên SP có nền bán trong 8 tuần trước) |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-TIM-01-015` |

### 10. `category_growth`

Đà tăng/giảm thị phần danh mục. **Dùng để:** phân bổ ngân sách trung hạn và mở rộng nguồn cung cho ngành đang tăng thực chất.

**Dẫn chứng (target giữ trên nền tuần 5–8):** Top 25% ngành tăng thị phần nhanh giữ trên nền ở tuần 5–8 đạt **`71.43% / 76.27%`** (tuần 1–8: `74.60% / 86.44%`) vs **`15.87% / 17.24%`** nhóm cuối. AUC: **`0.7710 / 0.7439`** (tuần 1–8: `0.7943 / 0.7943`).

| Mục | Nội dung |
|---|---|
| Tên | `category_growth` |
| Định nghĩa | Thị phần **4 tuần gần nhất** chia trung bình 4 tuần của **8 tuần trước** (chỉ xét danh mục nền `>= 20` đơn/4w — `34` danh mục); từ P75 là `growing`, đến P25 là `declining` (`9` / `9` danh mục, `16` danh mục `stable`). Không tính sản phẩm thiếu danh mục |
| Giá trị | `growing`, `stable`, `declining` |
| Granularity | `category_en`, gắn vào từng `product_id` |
| Nguồn (Silver) | `products.product_category_name_en`, `order_items.product_id`, `orders.order_purchase_ts` |
| SQL | `CASE WHEN ratio >= p75 THEN 'growing' WHEN ratio <= p25 THEN 'declining' WHEN ratio IS NOT NULL THEN 'stable' END` (`ratio` là thị phần 4 tuần gần nhất chia thị phần 8 tuần trước). Câu đầy đủ: `PRODUCT_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `null` với danh mục nền `< 20` đơn/4w hoặc sản phẩm thiếu danh mục (`is_category_missing`) |
| Đối tượng mới | Có, lấy theo danh mục |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-NUL-01-053`, `EDA-REL-01-026` |

### 11. `category_season *`

Nhịp mùa vụ theo dịp lễ Brazil. **Dùng để:** lên lịch chiến dịch sớm 3–4 tuần trước lễ, kết hợp `installment_preference` cho hàng quà tặng.

**Dẫn chứng (kiểm định `z-score` & lặp mùa):** **`perfumery` dịp Valentine Brazil (`12/06`)** lặp lại nhất quán qua cả **2 mùa** (`2017: 1.31×, z = 2.54` / `2018: 1.20×, z = 1.67`). Các dịp cuối năm — Ngày Thiếu nhi (`12/10`), Black Friday (`24–26/11`, toàn sàn `4.20×`), Giáng sinh (`25/12`) — mới có **1 mùa**.

| Mục | Nội dung |
|---|---|
| Tên | `category_season` |
| Định nghĩa | Cửa sổ **3 tuần trước lễ (dừng trước 5 ngày giao hàng)** chia thị phần **42 ngày trước + 43 ngày sau**. Gắn nhãn khi `lift >= 1.15×`, `z >= 1.6` và `>= 30` đơn trong đợt. Dịp có 2 năm thì phải đạt ở **cả 2 năm**. Riêng Black Friday lấy `5` danh mục tăng nhịp đơn mỗi ngày mạnh nhất trong `24–26/11` so với `01–19/11`, từ `40` đơn. Không tính sản phẩm thiếu danh mục |
| Kết quả tại `31/08/2018` | `valentines_br`: perfumery · `childrens_day`: toys, sports_leisure · `christmas`: toys, auto, perfumery, watches_gifts · `black_friday`: consoles_games, garden_tools, toys, bed_bath_table, fashion_bags_accessories |
| Giá trị | Danh sách dịp cách nhau dấu phẩy: `valentines_br`, `mothers_day`, `fathers_day`, `childrens_day`, `black_friday`, `christmas` |
| Granularity | `category_en`, gắn vào từng `product_id` |
| Nguồn (Silver) | `products.product_category_name_en`, `order_items.product_id`, `orders.order_purchase_ts` |
| SQL | `concat_ws(',', sort_array(collect_list(event)))` (`event` là các dịp đạt ngưỡng ở mục Định nghĩa). Câu đầy đủ: `PRODUCT_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `null` nếu không có dịp nào đạt mốc hoặc `is_category_missing` |
| Đối tượng mới | Có, lấy theo danh mục |
| Kiểm tra leak | Chỉ xét dịp lễ đã qua tính đến `as_of_date`; phần đối chiếu sau lễ cũng chỉ lấy đến ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-06-091`, `EDA-NUL-01-053` |

### 12. `product_early_bad_reviews *`

Số đánh giá `1–2★` trong 10 đánh giá đầu tiên (đơn 1 món đúng hẹn). **Dùng để:** tạm dừng quảng cáo và kiểm tra lại chất lượng/mô tả sản phẩm.

**Dẫn chứng (chống leak `order_purchase_ts > t10_answer`):** Nhóm `>= 3/10` xấu tiếp tục nhận **`14.43%`** đánh giá `1–2★` về sau vs **`5.49%`** ở `0/10` (**`~2.6×`**; lát cắt NB11 `>=20` review: `16.71% vs 5.50%`). AUC: **`0.5713 / 0.5844`** (cấp SP: `0.6905`). Snapshot `31/08/2018`: **`44`** SP (90d) / **`87`** SP (toàn kỳ) / **`23`** SP (4w).

| Mục | Nội dung |
|---|---|
| Tên | `product_early_bad_reviews` |
| Định nghĩa | Số đánh giá `1–2★` trong **đúng 10 đánh giá đầu (`n == 10`)**, chỉ tính đơn 1 món giao đúng hẹn để *giảm nhiễu giao trễ* (không khẳng định nhân quả loại sạch mọi lỗi vận hành). **Bắt buộc lọc `delivery_delay_days.notna() & ~has_timestamp_anomaly`** |
| Giá trị | `0–10`, `int` (`>= 3` là cờ cần rà soát) |
| Granularity | `product_id` |
| Nguồn (Silver) | `order_items.product_id`, `order_reviews.review_score`, `order_reviews.review_answer_ts`, `order_reviews.has_review_before_purchase`, `orders.item_count`, `orders.order_delivered_ts`, `orders.delivery_delay_days`, `orders.has_timestamp_anomaly` |
| SQL | `SUM(is_bad) ... WHERE k <= 10 GROUP BY product_id HAVING COUNT(*) = 10` (`k` là thứ tự đánh giá theo `review_answer_ts`). Câu đầy đủ: `PRODUCT_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `null` nếu sản phẩm chưa đủ 10 đánh giá hợp lệ (`1,249` SP đủ) |
| Đối tượng mới | Không, cần đủ 10 đánh giá đầu để chốt tín hiệu |
| Kiểm tra leak | Cả đơn đánh giá và đơn kiểm tra về sau phải nằm đúng trật tự thời gian (`order_purchase_ts > t10_answer`), tất cả `<= as_of_date`, bỏ `has_review_before_purchase` |
| Vấn đề M1 liên quan | `EDA-OLI-03-020`, `EDA-OLI-03-044` (đánh giá trước khi giao) |

---

## 7. Profiling người bán

**Ghép lại biết được:** shop nào đang tụt đơn cần Sales hỏi, shop mới nào tốt để hỗ trợ/ưu tiên nguồn cung, shop nào hay bị chê để kiểm soát chất lượng.

### 13. `seller_order_drop`

Mức sụt giảm đơn hàng của shop có nền ổn định. **Dùng để:** đưa vào danh sách Sales liên hệ can thiệp ngay khi sụt `>= 50%`.

**Dẫn chứng (target mất `>= 50%` đơn sau 3 tháng):** Shop nền `>= 5` đơn/tháng sụt `>= 50%` có **`66.39%`** mất nửa đơn sau 3 tháng (chỉ giữ `42.30%` doanh thu nền) vs **`22.26%`** nhóm ổn định. AUC: **`0.7728 / 0.7603`** (doanh thu: `0.7576 / 0.7335`; lưu ý một phần AUC cao do mức nền nằm cả ở signal lẫn target, tách riêng nền còn `~0.70`). `31/08/2018`: **`71`** shop sụt, trong đó `6` shop dưới `90` ngày tuổi, `3` shop thuộc nhóm mới tốt ở #14 (NB03 đếm theo tháng lịch ra `69`, theo 28 ngày ra `67`).

| Mục | Nội dung |
|---|---|
| Tên | `seller_order_drop` |
| Định nghĩa | `1 - (orders_30d / avg_monthly_prior_60d)` (NB03 cũng kiểm chứng `recent / prior` theo tháng lịch và cửa sổ 28d — thứ hạng tương đương). `>= 0.5` là sụt đơn, số âm là tăng |
| Giá trị | `decimal(8,4)`, tối đa `1.0` |
| Granularity | `seller_id` |
| Nguồn (Silver) | `order_items.seller_id`, `order_items.order_id`, `orders.order_purchase_ts` |
| SQL | `CASE WHEN base30 >= 5 THEN 1 - n30 / base30 END` (`n30` là số đơn 30 ngày gần nhất, `base30` là số đơn của 60 ngày trước đó chia 2). Câu đầy đủ: `SELLER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `null` nếu mức nền `< 5` đơn/tháng |
| Đối tượng mới | Hạn chế. Shop dưới `90` ngày tuổi chưa đủ 60 ngày nền nên mức nền bị tính thấp; code vẫn trả giá trị nếu nền `>= 5` đơn/tháng (`20` shop, trong đó `6` shop báo sụt). Đọc kèm `seller_age_days` |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-TIM-01-015` |

### 14. `seller_first_30d_orders`

Số đơn trong 30 ngày đầu bán trên sàn. **Dùng để:** hỗ trợ vận hành sớm từ mốc `>= 4` đơn và phát triển nguồn cung từ nhóm `>= 10` đơn/30d đầu.

**Dẫn chứng (NB03 đã loại kiểm duyệt trái `2017-01` & kiểm duyệt phải, `n = 2,283`):** Shop mới chỉ đạt `1` đơn/30d đầu có **`53.34%`** *không phát sinh đơn trong 60 ngày kế (`orders_60d == 0`)* và **`38.42%`** trong **150 ngày kế** (cohort `<= 04/2018` im lặng luôn sau ngày 30: `34.52%`) so với **`2.76%`** (`0.92%` 150d) ở nhóm `>= 10` đơn. AUC: **`0.7328 / 0.7662`**. Snapshot `31/08/2018`: **`25`** shop mới tốt (`< 90` ngày, `>= 10` đơn).

> **Quy ước proxy:** `orders_60d == 0` là **proxy ngưng hoạt động gần đây**, không khẳng định shop đã đóng cửa vĩnh viễn hay *"hết hàng"* (dữ liệu không có log tồn kho hoặc lý do rời sàn).

| Mục | Nội dung |
|---|---|
| Tên | `seller_first_30d_orders` |
| Định nghĩa | Số đơn trong 30 ngày kể từ đơn đầu tiên của `seller_id` trên sàn. Cột phụ `seller_age_days` = số ngày từ đơn đầu |
| Giá trị | Số đơn, `int` |
| Granularity | `seller_id` |
| Nguồn (Silver) | `order_items.seller_id`, `order_items.order_id`, `orders.order_purchase_ts` |
| SQL | `COUNT(CASE WHEN ts < first_ts + INTERVAL 30 DAYS THEN 1 END)` (`first_ts` là thời điểm đơn đầu tiên). Câu đầy đủ: `SELLER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | Shop chưa từng có đơn không có trong bảng (`EDA-REL-02-089`) |
| Đối tượng mới | Có; `seller_age_days < 30` là số tạm tính; cột phụ `is_first_order_left_censored` đánh dấu shop có đơn đầu trong `2017-01` (`226` shop), loại ra khi tính tỷ lệ ngưng bán |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-TIM-01-015`, `EDA-REL-02-089` |

### 15. `seller_prior_bad_rate *`

Tỷ lệ đơn bị đánh giá `1–2★` trong lịch sử của người bán. **Dùng để:** giám sát chất lượng shop và làm cổng lọc khi chọn shop thay thế *(không dùng để dự báo lặp lại `PG1 → PG2`)*.

**Dẫn chứng (NB03 — mọi đơn hợp lệ `(seller_id, order_id)` có đánh giá trước ngày mua, `n >= 10`):** Shop có tỷ lệ quá khứ `> 30%` bị **`27.12%`** đơn mới `1–2★` vs **`11.84%`** ở `< 10%` (AUC **`0.5642 / 0.5651`**). *(Nếu lọc riêng đơn 1 người bán: **`26.97% vs 11.12%`**, AUC `0.5674 / 0.5644`.)* Tại `31/08/2018`: **`261`** trên `1,250` shop đủ đánh giá có tỷ lệ `>= 20%`, trong đó **`126`** shop còn đơn trong 28 ngày.

| Mục | Nội dung |
|---|---|
| Tên | `seller_prior_bad_rate` |
| Định nghĩa | Số đơn `1–2★` chia tổng đơn có đánh giá hợp lệ của shop ở độ hạt `(seller_id, order_id)` (**mọi đơn hợp lệ**, kèm lưu ý đơn nhiều shop chịu nhiễu review cấp đơn). Ngưỡng cảnh báo `>= 0.20` |
| Giá trị | `0–1`, `decimal(5,4)` |
| Granularity | `seller_id` |
| Nguồn (Silver) | `order_items.seller_id`, `order_items.order_id`, `order_reviews.review_score`, `order_reviews.review_answer_ts`, `order_reviews.has_review_before_purchase` |
| SQL | `AVG(is_bad) ... GROUP BY seller_id HAVING COUNT(*) >= 10` (`is_bad = 1` khi đánh giá của đơn là `1–2★`). Câu đầy đủ: `SELLER_SQL` trong [gold_signals.py](../../src/pipeline/gold_signals.py) |
| Khi chưa có dữ liệu | `null` nếu có `< 10` đánh giá hợp lệ |
| Đối tượng mới | Không, cần đủ 10 đánh giá |
| Kiểm tra leak | Chỉ đánh giá `review_answer_ts <= as_of_date` (và `<= order_purchase_ts` khi đo OOT), bỏ `has_review_before_purchase` |
| Vấn đề M1 liên quan | `EDA-OLI-03-020`, `EDA-OLI-03-008` |
