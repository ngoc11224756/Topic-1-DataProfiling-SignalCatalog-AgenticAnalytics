# Signal Catalog: 15 signal và 4 profiling

Bộ signal nhóm chốt ngày 29/12/2026. Kế hoạch và phân công: [plan_m2.md](plan_m2.md). Code: [gold_signals.py](../../src/pipeline/gold_signals.py).

## 1. Cách chọn signal

| Tiêu chí | Cách làm | Ví dụ giữ | Ví dụ loại |
|---|---|---|---|
| Nghiệp vụ | Đóng vai Marketing, CSKH, Sales: biết signal này thì có làm khác đi không? | Trạng thái khách: biết lúc nào nên liên hệ | Số ảnh sản phẩm: biết cũng không làm gì |
| Thống kê | Đo signal liên quan tới target (điều cần đoán) bằng AUC, ở cả 2017 và 2018. Hai signal trùng nhau thì giữ cái tốt hơn | Số đơn 30 ngày đầu của người bán | Tỷ lệ gửi hàng muộn của người bán: sang 2018 gần như hết liên quan |

AUC đi từ 0,5 (đoán mò) đến 1 (đoán đúng hết).

## 2. Tóm tắt

| # | Signal | Profiling | Ý nghĩa | Dùng để | AUC 2017 / 2018 |
|---|---|---|---|---|---|
| 1 | `monetary_total` | Khách hàng | Tổng tiền khách đã mua | Ưu tiên khách chi nhiều | Không đo |
| 2 | `customer_sector` | Khách hàng | Khách hay mua ngành nào | Gợi ý món cùng ngành | 0,73 / 0,66 |
| 3 | `installment_preference` | Khách hàng | Thích trả góp hay trả một lần | Chọn cách ghi giá | 0,77 / 0,72 |
| 4 | `customer_status` | Khách hàng | Cần chăm sóc, nên chờ, hay mời lại được | Chọn lúc liên hệ | Không đo |
| 5 | `basket_type` * | Đơn hàng | Đơn mấy món, của mấy người bán | Hỏi khách nhận đủ chưa | 0,55 / 0,56 |
| 6 | `region_late_risk` * | Đơn hàng | Bang hay bị giao trễ | Hẹn ngày sát thực tế | 0,62 / 0,56 |
| 7 | `days_to_promise_at_handover` * | Đơn hàng | Lúc gửi hàng còn mấy ngày tới hẹn | Sắp trễ thì báo khách | 0,60 / 0,59 |
| 8 | `product_recent_orders` | Sản phẩm | Món bán chạy trong 4 tuần | Chọn món quảng cáo | 0,77 / 0,78 |
| 9 | `product_growth` * | Sản phẩm | Món đang nhanh lên hay chậm lại | Tránh nhập quá nhiều | 0,60 / 0,63 |
| 10 | `category_growth` | Sản phẩm | Ngành đang tăng hay giảm | Chọn ngành để đẩy | 0,76 / 0,79 |
| 11 | `category_season` * | Sản phẩm | Ngành bán chạy trước dịp lễ | Chuẩn bị hàng trước 3 tuần | Mới có 1 mùa |
| 12 | `product_early_bad_reviews` * | Sản phẩm | Số lần 1–2 sao trong các đánh giá đầu | Kiểm tra lại hàng | 0,57 / 0,59 |
| 13 | `seller_order_drop` | Người bán | Người bán đang mất đơn | Sales gọi hỏi | 0,74 / 0,74 |
| 14 | `seller_first_30d_orders` | Người bán | Số đơn trong 30 ngày đầu | Hỗ trợ người bán mới | 0,72 / 0,69 |
| 15 | `seller_prior_bad_rate` * | Người bán | Tỷ lệ đơn bị 1–2 sao | Nhắc người bán | 0,57 / 0,56 |

`*` Liên quan tới target còn yếu (AUC dưới 0,65 ở ít nhất một năm), chỉ dùng để nhắc hoặc cảnh báo. Riêng `category_season` mới có dữ liệu một mùa.

## 3. Quy ước chung

- **Ngày mốc:** `as_of_date = 2018-08-31`. Đơn mua từ 01/01/2017 đến hết ngày mốc.
- **Đơn hợp lệ:** có ít nhất một món hàng, không phải `canceled` hoặc `unavailable`. Dữ liệu không có ngày huỷ, nên đơn huỷ sau ngày mốc cũng bị loại (leak nhẹ, chấp nhận).
- **Đã giao:** `order_delivered_ts` không muộn hơn ngày mốc, không dựa vào `order_status`.
- **Đánh giá:** mỗi đơn lấy đánh giá trả lời muộn nhất tính đến ngày mốc; bỏ đánh giá có trước ngày mua.
- **Doanh thu:** tổng `price`, không gồm phí ship.

Chạy bằng `python -m src.pipeline.gold_signals --dataset-version kaggle_v1`. Kết quả ghi vào `gold/<dataset_version>/<bảng>/as_of=<ngày mốc>` trên MinIO.

| Bảng | Mỗi dòng là | Số dòng tại 31/08/2018 |
|---|---|---|
| `customer_signals` | một khách | 94.703 |
| `order_signals` | một đơn | 97.905 |
| `product_signals` | một sản phẩm | 32.578 |
| `seller_signals` | một người bán | 3.029 |

## 4. Profiling khách hàng

**Ghép lại biết được:** liên hệ lúc nào, mời món gì, ghi giá ra sao. Ví dụ: khách mua chăn ga 158 BRL, góp 8 kỳ, nhận hàng 25 ngày trước không gặp vấn đề. Mời món trang trí khoảng 100 BRL và ghi "khoảng 12,5 BRL mỗi tháng".

### 1. `monetary_total`

Tổng tiền khách đã mua. **Dùng để:** ưu tiên khách chi nhiều.

**Dẫn chứng (2017 / 2018):** 10% khách chi nhiều nhất (từ 280 BRL) mang về **41%** doanh thu. Chọn theo nghiệp vụ, không đo AUC.

| Mục | Nội dung |
|---|---|
| Tên | `monetary_total` |
| Định nghĩa | Tổng `price` của các đơn đã giao, không gồm phí ship |
| Giá trị | Số tiền BRL, `decimal(12,2)` |
| Granularity | một khách |
| Nguồn (Silver) | `orders.items_price_total`, `orders.order_delivered_ts` |
| SQL | `CUSTOMER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | 0: có 1.664 khách chưa có đơn giao tính đến ngày mốc |
| Đối tượng mới | Có, từ đơn đầu đã giao |
| Kiểm tra leak | Đơn giao sau ngày mốc không tính, dù `order_status` là delivered |
| Vấn đề M1 liên quan | `EDA-OLI-01-003` (nhân dòng khi join), `EDA-OLI-04-007`, `EDA-OLI-01-009` |

### 2. `customer_sector`

Khách hay mua ngành nào. **Dùng để:** gợi ý món cùng ngành.

**Dẫn chứng (2017 / 2018):** **48%** khách mua lại đúng ngành cũ, chọn ngẫu nhiên **18%** (AUC 0,73 / 0,66). Đo trên khoảng 1.790 khách có mua lại.

| Mục | Nội dung |
|---|---|
| Tên | `customer_sector` |
| Định nghĩa | Ngành có nhiều đơn nhất của khách. Ngành của đơn là ngành của món đắt nhất. Hoà thì lấy ngành của đơn gần nhất |
| Giá trị | `nha_cua`, `cong_nghe`, `the_thao_giai_tri`, `cham_soc_ca_nhan`, `thoi_trang`, `me_be_thu_cung`, `o_to`, `van_phong_cong_nghiep`, `unknown` |
| Granularity | một khách |
| Nguồn (Silver) | `order_items.price`, `products.product_category_name_en` |
| SQL | `CUSTOMER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | `unknown` nếu sản phẩm thiếu danh mục (1,4% khách) |
| Đối tượng mới | Có, từ đơn đầu |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc; bảng gộp ngành là cố định |
| Vấn đề M1 liên quan | `EDA-NUL-01-053` (thiếu danh mục), `EDA-REL-01-026` (thiếu bản dịch) |

### 3. `installment_preference`

Khách thích trả góp hay trả một lần. **Dùng để:** ghi giá theo tháng hoặc giá trả một lần.

**Dẫn chứng (2017 / 2018):** Đơn góp từ 6 kỳ chiếm **16%** số đơn, **32%** doanh thu, khoảng **23 BRL** mỗi tháng. Trong khách mua lại, người góp dài lần sau góp dài tiếp **46%**, người trả một lần **11%** (AUC 0,77 / 0,72).

| Mục | Nội dung |
|---|---|
| Tên | `installment_preference` |
| Định nghĩa | Cách trả của nhiều đơn nhất. Hoà thì lấy đơn gần nhất. Cột phụ `last_monthly_payment` là số tiền mỗi tháng của đơn gần nhất |
| Giá trị | `gop_dai` (thẻ, từ 6 kỳ), `gop_ngan` (thẻ, 2–5 kỳ), `tra_mot_lan` (thẻ, 1 kỳ), `boleto`, `khac` |
| Granularity | một khách |
| Nguồn (Silver) | `orders.primary_payment_type`, `orders.max_installments`, `orders.payment_total` |
| SQL | `CUSTOMER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | `khac` nếu không trả bằng thẻ hoặc boleto |
| Đối tượng mới | Có, từ đơn đầu |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-07-067`, `EDA-OLI-07-070`, `EDA-OLI-01-018` |

### 4. `customer_status`

Khách đang cần chăm sóc, nên chờ, hay mời lại được. **Dùng để:** chọn lúc liên hệ.

**Dẫn chứng (2017 / 2018):** Tại 31/08/2018 có **1.661** khách cần chăm sóc và **9.145** khách mời lại được. Chọn theo nghiệp vụ, không đo AUC.

| Mục | Nội dung |
|---|---|
| Tên | `customer_status` |
| Định nghĩa | Theo đơn gần nhất. Xét lần lượt: chưa nhận hàng → `cho`; bị trễ hoặc chấm 1–2 sao và nhận trong 60 ngày → `can_cham_soc`; nhận dưới 14 ngày → `cho`; nhận 14–60 ngày → `moi_lai`; còn lại → `da_lau` |
| Giá trị | `can_cham_soc`, `cho`, `moi_lai`, `da_lau` |
| Granularity | một khách |
| Nguồn (Silver) | `orders.order_delivered_ts`, `orders.is_delivered_late`, `order_reviews.review_score` |
| SQL | `CUSTOMER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | `cho` nếu chưa nhận hàng |
| Đối tượng mới | Có, ngay từ đơn đầu |
| Kiểm tra leak | Đơn giao sau ngày mốc coi là chưa giao và chưa biết trễ (59 đơn). Chỉ đánh giá trả lời đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-03-020` (đánh giá trước ngày mua, bỏ), `EDA-NUL-01-042`, `EDA-REL-02-052` |

## 5. Profiling đơn hàng

**Ghép lại biết được:** đơn nào dễ trễ hoặc giao thiếu. Ví dụ: đơn đi bang hay trễ và sắp tới hẹn thì báo khách trước; đơn của 2 người bán thì hỏi "đã nhận đủ hai kiện chưa?" trước khi khách chấm điểm.

### 5. `basket_type` *

Đơn mấy món, của mấy người bán. **Dùng để:** đơn nhiều người bán thì hỏi khách đã nhận đủ chưa.

**Dẫn chứng (2017 / 2018):** Đơn từ nhiều người bán bị 1–2 sao **47%**, đơn 1 món **12%** (AUC 0,55 / 0,56).

| Mục | Nội dung |
|---|---|
| Tên | `basket_type` |
| Định nghĩa | Từ 2 người bán → `nhieu_nguoi_ban`; một người bán, từ 2 món → `nhieu_mon`; còn lại → `mot_mon` |
| Giá trị | `mot_mon`, `nhieu_mon`, `nhieu_nguoi_ban` |
| Granularity | một đơn |
| Nguồn (Silver) | `orders.distinct_seller_count`, `orders.item_count` |
| SQL | `ORDER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | Không xảy ra: đơn không có món hàng đã bị loại |
| Đối tượng mới | Có, ngay khi đặt hàng |
| Kiểm tra leak | Biết ngay lúc đặt |
| Vấn đề M1 liên quan | `EDA-OLI-01-009` (đơn không có hàng), `EDA-OLI-01-040` |

### 6. `region_late_risk` *

Bang hay bị giao trễ. **Dùng để:** hẹn ngày giao sát thực tế.

**Dẫn chứng (2017 / 2018):** Nửa số bang hay trễ nhất có **9–14%** đơn trễ, nửa còn lại **4–5%** (AUC 0,62 / 0,56).

| Mục | Nội dung |
|---|---|
| Tên | `region_late_risk` |
| Định nghĩa | Tỷ lệ đơn trễ của bang trong 12 tháng trước tháng đặt hàng. Từ trung vị các bang là `cao`. Cột phụ `region_late_rate_12m` là tỷ lệ đó |
| Giá trị | `cao`, `thap` |
| Granularity | một đơn |
| Nguồn (Silver) | `orders.customer_state`, `orders.is_delivered_late` |
| SQL | `ORDER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | null nếu bang có dưới 30 đơn đã giao (2.297 đơn, chủ yếu đầu 2017) |
| Đối tượng mới | Có, dùng lịch sử của bang |
| Kiểm tra leak | Chỉ dùng đơn đã giao trước ngày 1 của tháng đặt hàng |
| Vấn đề M1 liên quan | `EDA-TIM-01-011` (tháng ít dữ liệu), `EDA-DIS-02-065` |

### 7. `days_to_promise_at_handover` *

Lúc gửi hàng còn mấy ngày là tới hẹn. **Dùng để:** sắp trễ thì báo khách.

**Dẫn chứng (2017 / 2018):** Còn từ 3 ngày trở xuống: khoảng **50%** giao trễ. Còn trên 7 ngày: **6%** (AUC 0,60 / 0,59).

| Mục | Nội dung |
|---|---|
| Tên | `days_to_promise_at_handover` |
| Định nghĩa | Ngày hẹn giao trừ ngày người bán giao hàng cho đơn vị vận chuyển, so theo ngày. Từ 3 trở xuống là sắp trễ |
| Giá trị | Số ngày, `int`, có thể âm |
| Granularity | một đơn |
| Nguồn (Silver) | `orders.order_estimated_ts`, `orders.order_carrier_ts`, `orders.has_timestamp_anomaly` |
| SQL | `ORDER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | null nếu chưa bàn giao hoặc đơn sai thứ tự thời gian (847 đơn) |
| Đối tượng mới | Có, khi đã bàn giao |
| Kiểm tra leak | Biết ngay lúc bàn giao; bàn giao sau ngày mốc thì null |
| Vấn đề M1 liên quan | `EDA-TIM-02-019`, `EDA-TIM-02-023`, `EDA-NUL-01-047` |

## 6. Profiling sản phẩm

**Ghép lại biết được:** món nào nên đẩy, món nào nên dừng. Ví dụ: món bán chạy, ngành đang tăng, ít bị chê thì quảng cáo; món đang lên mà nhiều đánh giá xấu thì kiểm tra lại hàng trước.

### 8. `product_recent_orders`

Món bán chạy trong 4 tuần gần nhất. **Dùng để:** chọn món để quảng cáo.

**Dẫn chứng (2017 / 2018):** Từ 10 đơn: **74%** tháng sau vẫn có từ 5 đơn; 3–4 đơn: **12%** (AUC 0,77 / 0,78). Tại 31/08/2018 có **28** món bán chạy, **101** món bán đều.

| Mục | Nội dung |
|---|---|
| Tên | `product_recent_orders` |
| Định nghĩa | Số đơn có món này trong 28 ngày tính đến ngày mốc. Từ 10 là bán chạy, 5–9 là bán đều |
| Giá trị | Số đơn, `int` |
| Granularity | một sản phẩm |
| Nguồn (Silver) | `order_items.product_id`, `orders.order_purchase_ts` |
| SQL | `PRODUCT_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | 0 nếu không có đơn trong 28 ngày |
| Đối tượng mới | Có, nhưng món mới lên sàn chưa đủ 28 ngày sẽ thấp hơn thực tế |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-01-040` (mỗi cái là một dòng), `EDA-REL-02-089` (chỉ có món đã bán) |

### 9. `product_growth` *

Món đang bán nhanh lên hay chậm lại. **Dùng để:** món tăng vọt thì đừng nhập quá nhiều.

**Dẫn chứng (2017 / 2018):** 25% món tăng mạnh nhất: chỉ **31–33%** tháng sau còn trong top 5%, món khác **50–54%** (AUC 0,60 / 0,63).

| Mục | Nội dung |
|---|---|
| Tên | `product_growth` |
| Định nghĩa | Số đơn 4 tuần gần nhất chia mức trung bình 4 tuần của 8 tuần trước (mỗi vế cộng 1). Chỉ xét món trong top 5% số đơn và lên sàn đủ 12 tuần. Từ P75 là `dang_bung`, đến P25 là `cham_lai` |
| Giá trị | `dang_bung`, `ban_deu`, `cham_lai` |
| Granularity | một sản phẩm |
| Nguồn (Silver) | `order_items.product_id`, `orders.order_purchase_ts` |
| SQL | `PRODUCT_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | null nếu ngoài nhóm được xét; tại 31/08/2018 chỉ 145 món có nhãn |
| Đối tượng mới | Không, cần đủ 12 tuần |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-TIM-01-015` |

### 10. `category_growth`

Ngành đang tăng hay giảm. **Dùng để:** chọn ngành để đẩy, tìm thêm người bán.

**Dẫn chứng (2017 / 2018):** 25% ngành tăng mạnh nhất: **82–83%** vẫn cao hơn mức cũ sau 8 tuần; 25% giảm mạnh nhất: **8–12%** (AUC 0,76 / 0,79).

| Mục | Nội dung |
|---|---|
| Tên | `category_growth` |
| Định nghĩa | Thị phần số đơn của danh mục trong 8 tuần gần nhất chia thị phần 8 tuần trước. Chỉ xét nửa số danh mục nhiều đơn hơn. Từ P75 là `tang`, đến P25 là `giam` |
| Giá trị | `tang`, `on_dinh`, `giam` |
| Granularity | danh mục, gắn vào từng sản phẩm |
| Nguồn (Silver) | `products.product_category_name_en`, `orders.order_purchase_ts` |
| SQL | `PRODUCT_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | null với danh mục ít đơn hoặc sản phẩm thiếu danh mục |
| Đối tượng mới | Có, lấy theo danh mục |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-NUL-01-053`, `EDA-REL-01-026` |

### 11. `category_season` *

Ngành bán chạy trước dịp lễ. **Dùng để:** chuẩn bị hàng trước 3 tuần.

**Dẫn chứng (2017 / 2018):** Mới có dữ liệu **một mùa** nên chưa kiểm được có lặp lại hay không. Đồ chơi đạt mốc ở Ngày trẻ em 12/10 và Noel, đồ làm vườn ở Black Friday, đồ ô tô ở Noel.

| Mục | Nội dung |
|---|---|
| Tên | `category_season` |
| Định nghĩa | Thị phần của danh mục trong khoảng 3 tuần trước dịp lễ (Black Friday: 23–27/11), chia thị phần của 4 tuần trước và 4 tuần sau đó. Gắn nhãn khi từ 1,5 lần và có từ 100 đơn trong đợt |
| Giá trị | Danh sách dịp, cách nhau bằng dấu phẩy: `tre_em`, `black_friday`, `noel` |
| Granularity | danh mục, gắn vào từng sản phẩm |
| Nguồn (Silver) | `products.product_category_name_en`, `orders.order_purchase_ts` |
| SQL | `PRODUCT_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | null nếu không có dịp nào đạt mốc |
| Đối tượng mới | Có, lấy theo danh mục |
| Kiểm tra leak | Chỉ tính dịp lễ đã kết thúc đủ 4 tuần so sánh trước ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-06-091` (ngày tăng đột biến), `EDA-NUL-01-053` |

### 12. `product_early_bad_reviews` *

Số lần bị 1–2 sao trong các đánh giá đầu. **Dùng để:** kiểm tra lại hàng.

**Dẫn chứng (2017 / 2018):** Bị 1–2 sao từ 3 lần: về sau vẫn **17%** bị chê; 0 lần: **6%** (AUC 0,57 / 0,59). Tại 31/08/2018 có **38** món đang bán bị từ 3 lần.

| Mục | Nội dung |
|---|---|
| Tên | `product_early_bad_reviews` |
| Định nghĩa | Số lần 1–2 sao trong 10 đánh giá đầu. Chỉ tính đơn 1 món, đã giao đúng hẹn, để loại lỗi do giao hàng. Từ 3 là cần kiểm tra |
| Giá trị | 0–10, `int` |
| Granularity | một sản phẩm |
| Nguồn (Silver) | `order_reviews.review_score`, `orders.is_delivered_late`, `orders.item_count` |
| SQL | `PRODUCT_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | null nếu chưa có đánh giá nào hợp lệ |
| Đối tượng mới | Có một phần: món có dưới 10 đánh giá thì là số tạm tính |
| Kiểm tra leak | Chỉ đánh giá trả lời và đơn giao đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-03-020`, `EDA-OLI-03-044` (đánh giá khi chưa giao, bỏ) |

## 7. Profiling người bán

**Ghép lại biết được:** ai cần hỗ trợ, ai cần nhắc. Ví dụ: người bán thường có 10 đơn mỗi tháng, tháng này còn 4 và hay bị chê thì Sales gọi hỏi lý do trước.

### 13. `seller_order_drop`

Người bán đang mất đơn. **Dùng để:** Sales gọi hỏi.

**Dẫn chứng (2017 / 2018):** Đơn 30 ngày giảm từ một nửa: **63%** mất nửa số đơn trong 3 tháng sau; không đổi: **23%** (AUC 0,74 / 0,74). Tại 31/08/2018 có **71** người bán tụt đơn, trong đó 3 là người bán mới. AUC này hơi cao vì mức nền nằm ở cả signal lẫn target; tách riêng mức nền thì còn khoảng 0,70 / 0,70.

| Mục | Nội dung |
|---|---|
| Tên | `seller_order_drop` |
| Định nghĩa | 1 trừ (số đơn 30 ngày gần nhất chia trung bình tháng của 60 ngày trước). 0,5 là giảm một nửa, số âm là tăng |
| Giá trị | `decimal(8,4)`, lớn nhất là 1 |
| Granularity | một người bán |
| Nguồn (Silver) | `order_items.seller_id`, `orders.order_purchase_ts` |
| SQL | `SELLER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | null nếu mức nền dưới 5 đơn mỗi tháng |
| Đối tượng mới | Không, cần có mức nền |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-TIM-01-015` |

### 14. `seller_first_30d_orders`

Số đơn trong 30 ngày đầu. **Dùng để:** hỗ trợ người bán mới ít đơn.

**Dẫn chứng (2017 / 2018):** Chỉ 1 đơn: **32%** ngừng bán trong 60 ngày; từ 10 đơn: **3%** (AUC 0,72 / 0,69). Tại 31/08/2018 có **25** người bán mới (dưới 90 ngày) đạt từ 10 đơn.

| Mục | Nội dung |
|---|---|
| Tên | `seller_first_30d_orders` |
| Định nghĩa | Số đơn trong 30 ngày kể từ đơn đầu tiên trên sàn. Cột phụ `seller_age_days` là số ngày từ đơn đầu |
| Giá trị | Số đơn, `int` |
| Granularity | một người bán |
| Nguồn (Silver) | `order_items.seller_id`, `orders.order_purchase_ts` |
| SQL | `SELLER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | Người bán chưa có đơn thì không có trong bảng |
| Đối tượng mới | Có; `seller_age_days` dưới 30 thì là số tạm tính |
| Kiểm tra leak | Chỉ đơn mua đến hết ngày mốc. Dữ liệu bắt đầu từ 01/2017 nên người bán có từ trước đó bị tính như mới vào đầu 2017 |
| Vấn đề M1 liên quan | `EDA-TIM-01-015`, `EDA-REL-02-089` |

### 15. `seller_prior_bad_rate` *

Tỷ lệ đơn bị 1–2 sao trước đây. **Dùng để:** nhắc người bán, tạm ngừng quảng cáo.

**Dẫn chứng (2017 / 2018):** Từng bị chê trên 30%: **27%** đơn mới bị 1–2 sao; dưới 10%: **12%** (AUC 0,57 / 0,56). Tại 31/08/2018 có **217** trên 1.224 người bán từ 20% trở lên; **92** người còn đang bán và không thuộc nhóm mới hoặc tụt đơn.

| Mục | Nội dung |
|---|---|
| Tên | `seller_prior_bad_rate` |
| Định nghĩa | Số đơn bị 1–2 sao chia số đơn có đánh giá. Chỉ tính đơn có một người bán. Từ 0,2 là hay bị chê |
| Giá trị | 0–1, `decimal(5,4)` |
| Granularity | một người bán |
| Nguồn (Silver) | `order_reviews.review_score`, `orders.distinct_seller_count` |
| SQL | `SELLER_SQL` trong `src/pipeline/gold_signals.py` |
| Khi chưa có dữ liệu | null nếu có dưới 10 đánh giá |
| Đối tượng mới | Không, cần đủ 10 đánh giá |
| Kiểm tra leak | Chỉ đánh giá trả lời đến hết ngày mốc |
| Vấn đề M1 liên quan | `EDA-OLI-03-020`, `EDA-OLI-03-008` |
