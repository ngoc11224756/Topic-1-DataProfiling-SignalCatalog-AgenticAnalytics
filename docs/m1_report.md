# M1 - Hiểu dữ liệu Olist

- Phạm vi: 9 bảng, đơn hàng từ **2016-09-04 đến 2018-10-17**; bảng nhiều dòng nhất là `geolocation` (1.000.163 dòng).
- Notebook sinh 72 phát hiện ở `docs/results/eda_issues.csv`; báo cáo gom theo nguyên nhân gốc.

---

## 1.1 Schema

| Bảng | Dòng | Cột | Ý nghĩa chung |
|---|---:|---:|---|
| `orders` | 99.441 | 8 | Đơn hàng và mốc thời gian |
| `order_items` | 112.650 | 7 | Các mặt hàng trong đơn |
| `order_payments` | 103.886 | 5 | Các lần thanh toán của đơn |
| `order_reviews` | 99.224 | 7 | Đánh giá của khách về đơn |
| `customers` | 99.441 | 5 | Khách (mã theo từng đơn) |
| `products` | 32.951 | 9 | Sản phẩm |
| `sellers` | 3.095 | 4 | Người bán |
| `geolocation` | 1.000.163 | 5 | Toạ độ theo mã bưu chính |
| `product_category_name_translation` | 71 | 2 | Dịch danh mục |

Kiểu dữ liệu tự nhận: mã, tên, trạng thái là `VARCHAR`; số lượng, số kỳ, điểm là `BIGINT`; giá, phí, toạ độ là `DOUBLE`; mốc thời gian là `TIMESTAMP`; mã bưu chính giữ là chữ (không mất số 0 đầu).

### Ý nghĩa từng cột

Theo mô tả công khai; cần đối chiếu với tài liệu gốc.

- **`orders`**: `order_id` (khoá), `customer_id`, `order_status` (delivered, shipped, canceled, unavailable, invoiced, processing, created, approved); 5 mốc thời gian: đặt hàng, duyệt thanh toán (`order_approved_at`), giao hãng, khách nhận, giao dự kiến.
- **`order_items`**: `order_item_id` (thứ tự mặt hàng từ 1), `product_id`, `seller_id`, `shipping_limit_date` (hạn giao cho hãng), `price`, `freight_value` (phí vận chuyển).
- **`order_payments`**: `payment_sequential` (thứ tự lần thanh toán), `payment_type` (credit_card, boleto, voucher, debit_card, not_defined), `payment_installments` (số kỳ trả góp), `payment_value`.
- **`order_reviews`**: `review_score` (1 đến 5), tiêu đề và nội dung nhận xét (tuỳ chọn), ngày gửi khảo sát và ngày khách trả lời.
- **`customers`**: `customer_id` (mã theo đơn), `customer_unique_id` (khách thật; một người có thể có nhiều `customer_id`), địa chỉ.
- **`products`**: danh mục (tiếng Bồ Đào Nha), độ dài tên và mô tả (tên cột sai chính tả `lenght` trong dữ liệu gốc), số ảnh, `product_weight_g`, 3 kích thước (cm).
- **`sellers`**, **`geolocation`** (mã bưu chính, `lat`, `lng`, thành phố, bang), **`product_category_name_translation`** (tên Bồ Đào Nha và tiếng Anh).

---

## 1.2 Grain

| Bảng | Một dòng là | Khoá |
|---|---|---|
| `orders` | một **đơn hàng** | `order_id` |
| `order_items` | một **mặt hàng trong đơn** (1 đến 21 dòng mỗi đơn) | `order_id + order_item_id` |
| `order_payments` | một **lần thanh toán** (tối đa 29 lần mỗi đơn) | `order_id + payment_sequential` |
| `order_reviews` | một **đánh giá** (một đơn có tới 3) | `order_id + review_id` |
| `customers` | một **mã khách theo đơn**, 1-1 với `orders` | `customer_id` |
| `products`, `sellers` | một sản phẩm, một người bán | `product_id`, `seller_id` |
| `geolocation` | một **điểm toạ độ** (khoảng 53 điểm mỗi mã bưu chính) | không có khoá |
| `product_category_name_translation` | một danh mục | `product_category_name` |

**Hệ quả khi join:**

- Ba bảng con của `orders` đều **một-nhiều**, nên join thẳng chúng với nhau sẽ **nhân dòng**; gom về mức đơn trước.
- `customer_id` là mã **theo đơn**: 99.441 mã nhưng chỉ **96.096 khách thật**; phân tích hành vi phải nhóm theo `customer_unique_id` (một khách nhiều nhất 17 đơn).
- `geolocation` phải gộp về một dòng mỗi mã bưu chính trước khi nối.

```
customers 1--1 orders 1--N order_items N--1 products N--1 translation
                 |            N--1 sellers
                 +--1--N order_payments, order_reviews
customers, sellers --(mã bưu chính)--> geolocation   (quan hệ mềm)
```

---

## 1.3 Null

| Bảng.cột | Null | Tỷ lệ | Có quan trọng không? |
|---|---:|---:|---|
| `order_reviews.review_comment_title` | 87.656 | 88,34% | Không: ô tuỳ chọn |
| `order_reviews.review_comment_message` | 58.247 | 58,70% | Không: ô tuỳ chọn |
| `orders.order_delivered_customer_date` | 2.965 | 2,98% | Phần lớn do trạng thái đơn (1.5); 8 đơn `delivered` thiếu là lỗi |
| `products`: danh mục, độ dài tên, độ dài mô tả, số ảnh | 610 mỗi cột | 1,85% | Cùng 610 sản phẩm; ảnh hưởng phân tích danh mục |
| `orders.order_delivered_carrier_date` | 1.783 | 1,79% | Do trạng thái đơn (chưa giao hãng) |
| `orders.order_approved_at` | 160 | 0,16% | Do đơn huỷ/mới tạo; 14 đơn `delivered` thiếu là lỗi |
| `products`: cân nặng và 3 kích thước | 2 mỗi cột | 0,006% | Không đáng kể |

![Tỷ lệ null theo cột](figures/null_rates.png)

Các bảng còn lại không có null.

---

## 1.4 Phân phối

Histogram (trên) và boxplot (dưới) của bốn cột số chính, thang log10 vì lệch phải mạnh.

![Histogram và boxplot các cột số](figures/numeric_hist_box.png)

| Cột | Trung vị | Trung bình | Max | Nhận xét |
|---|---:|---:|---:|---|
| `price` | 74,99 | 120,65 | 6.735 | Đa số hàng giá thấp, vài mặt hàng rất đắt |
| `freight_value` | 16,26 | 19,99 | 409,68 | 383 dòng bằng 0 |
| `payment_value` | 100,00 | 154,10 | 13.664 | 9 khoản bằng 0 |
| `product_weight_g` | 700 | 2.276 | 40.425 | Lệch mạnh theo cân nặng |

![Tần suất các cột phân loại](figures/categorical_counts.png)

- `order_status`: `delivered` chiếm **97,0%** (96.478 đơn).
- `payment_type`: thẻ tín dụng 73,9%, boleto 19,0%, voucher 5,6%, thẻ ghi nợ 1,5%.
- `review_score`: 5 sao 57,8% (57.328), 4 sao 19.142, 3 sao 8.179, 2 sao 3.151, **1 sao 11.424**, hình chữ J.
- `customer_state`: SP 42,0%, RJ 12,9%.

---

## 1.5 Bất thường

**Giá trị âm, ngày tương lai:** không có giá trị âm ở giá, phí vận chuyển, số lượng. Ngày đặt hàng từ 2016-09-04 đến 2018-10-17; các ngày khác của đơn trong 2016-09 đến 2018-11 (muộn nhất là ngày giao dự kiến 2018-11-12); không có ngày giả hay ngày tương lai, chỉ 4 dòng `shipping_limit_date` năm 2020 ngoài khoảng (V9).

**Khoá ngoại không khớp:** `orders` và `customers` khớp hai chiều; mọi dòng ở ba bảng con đều có đơn cha; mọi `order_items` đều có sản phẩm và người bán. Ngoại lệ chỉ có danh mục sản phẩm (V6) và mã bưu chính (V10).

**Null ngày trong `orders` theo trạng thái:**

| Trạng thái | Thiếu ngày giao khách | Thiếu ngày duyệt | Thiếu ngày giao hãng |
|---|---:|---:|---:|
| shipped | 1.107 | 0 | 0 |
| canceled | 619 | 141 | 550 |
| unavailable | 609 | 0 | 609 |
| invoiced | 314 | 0 | 314 |
| processing | 301 | 0 | 301 |
| **delivered** | **8** | **14** | **2** |
| created, approved | 7 | 5 | 7 |

Chỉ các dòng `delivered` (8, 14, 2 đơn) là lỗi; còn lại là hệ quả của trạng thái đơn.

**Drift.** Mỗi bảng chia 4 kỳ theo tứ phân vị của cột ngày (số dòng bằng nhau, thời gian không); kỳ 2 đến 4 so với kỳ 1.

- `review_comment_title`: tỷ lệ null giảm từ **99,98%** (kỳ 1, theo `review_creation_date`: 2016-10 đến 2017-09) xuống **62,06%** (kỳ 4: 2018-05 đến 2018-08), qua 99,94% và 91,45%: giảm dần.
- `freight_value`: PSI = **0,327** (kỳ 4 so với kỳ 1, theo `shipping_limit_date`). Nguyên nhân có thể là (đổi chính sách phí, đổi cơ cấu hàng hoá?).
- Các cột phân loại không có drift đáng kể (TVD tối đa 0,08).

---

## 1.6 Danh sách vấn đề

Mức: **cao** (làm sai kết quả nếu bỏ qua), **trung bình** (cần xử lý khi làm sạch), **thấp** (ghi nhận).

| # | Vấn đề | Quy mô | Mức | Ảnh hưởng | Hướng xử lý |
|---|---|---|---|---|---|
| V1 | `geolocation`: **261.831 dòng trùng hoàn toàn** (26,2%), không có khoá; khoảng 53 điểm mỗi mã bưu chính | 1 bảng | Cao | Join theo mã bưu chính nhân dòng | Gộp một dòng mỗi mã (trung vị toạ độ) |
| V2 | **Tên thành phố không nhất quán** (`sao paulo` / `são paulo`): `geolocation` 2.054 nhóm (73.919 dòng, 7,4%), `customers` 6 nhóm (11 dòng), `sellers` 6 nhóm (9 dòng) | 3 bảng | Trung bình | Nhóm theo thành phố bị tách sai | Chuẩn hoá chữ thường, bỏ dấu |
| V3 | **Sai thứ tự thời gian trong `orders`**: duyệt sau khi giao hãng 1.359 đơn (1,39%); giao hãng trước khi đặt 166; duyệt sau khi khách nhận 61; hãng giao sau khi khách nhận 23; duyệt sau ngày dự kiến giao 12 | `orders` | Trung bình | Thời gian giao, độ trễ ra giá trị âm | Cờ đơn lỗi, loại khỏi tính thời gian |
| V4 | Đơn `delivered` **thiếu ngày**: 8 thiếu ngày giao khách, 14 thiếu ngày duyệt, 2 thiếu ngày giao hãng (**23 đơn**, 1 đơn thiếu cả hai ngày giao; `results/v4_delivered_missing_dates.csv`). Tập trung theo thời gian: 14 đơn thiếu ngày duyệt đều đặt từ 19/01 đến 19/02/2017; 6 trong 8 đơn thiếu ngày giao khách ở tháng 6 đến 7/2018. Ngược lại, `canceled` có 6 đơn còn ngày giao khách và 75 đơn còn ngày giao hãng (huỷ giữa đường) | `orders` | Thấp | Thời gian giao, độ trễ (8 đơn) | Loại khỏi tính độ trễ, không điền thay |
| V5 | **`order_reviews` lặp**: `review_id` lặp 814 dòng; một đơn có nhiều đánh giá (551 dòng thừa theo `order_id`) | 1 bảng | Cao | Join nhân dòng; điểm trung bình lệch | Chọn một đánh giá mỗi đơn (mới nhất) |
| V6 | **Danh mục sản phẩm**: 13 sản phẩm có danh mục không có trong bảng dịch (`pc_gamer` 3 sản phẩm, `portateis_cozinha_e_preparadores_de_alimentos` 10 sản phẩm), nên join mất tên danh mục; 610 sản phẩm thiếu danh mục, tên, mô tả, ảnh; 2 sản phẩm thiếu cân nặng và kích thước; 4 sản phẩm nặng 0 g (nghi vấn, chưa kết luận: cùng danh mục `cama_mesa_banho` và cùng kích thước 30×25×30 cm nên có thể là giá trị mặc định, nhưng hàng rất nhẹ cũng có thể bị làm tròn xuống 0) | `products` | Trung bình | Phân tích theo danh mục, phí theo cân nặng | Bổ sung ánh xạ, gán `unknown`. Danh sách: `results/v6_orphan_categories.csv` |
| V7 | **775 đơn không có `order_items`** (603 `unavailable`, 164 `canceled`); 768 không có đánh giá; 1 không có thanh toán | `orders` | Trung bình | Doanh thu, giá trị khách | Lọc theo trạng thái trước |
| V8 | **Số kỳ trả góp bằng 0**: 2 khoản thẻ tín dụng có `payment_installments = 0` (58,69 và 129,94; đều là lần thanh toán thứ hai); thẻ tín dụng phải có ít nhất 1 kỳ. Khoản `payment_value = 0` **không** là lỗi (xem dưới) | `order_payments` | Thấp | Phân tích kỳ trả góp (2 dòng) | Cờ lỗi, loại khỏi phân tích |
| V9 | **4 dòng `shipping_limit_date` năm 2020** (2020-02-03, 2020-02-05, 2 dòng 2020-04-09), trong khi phần còn lại từ 2016-09 đến 2018 | `order_items` | Thấp | Chuỗi thời gian | Cờ lỗi nhập ngày |
| V10 | **Mã bưu chính không có trong `geolocation`**: 278 dòng `customers` (0,28%) và 7 dòng `sellers`; 66 dòng thành phố khách không có trong bảng toạ độ | liên kết mềm | Thấp | Mất vài dòng khi gắn toạ độ | Chấp nhận mất hoặc gán toạ độ theo bang. Danh sách: `results/v10_orphan_zips.csv`, `results/v10_orphan_customer_cities.csv` |
| V11 | **Thưa ở hai đầu thời gian**: 2016 có 4 đơn (tháng 9), 324 (tháng 10), 0 (tháng 11), 1 (tháng 12); 2018-09 chỉ 16 đơn, 2018-10 chỉ 4 | `orders` | Thấp | Xu hướng theo tháng | `as_of` cố định (2018-10-17); bỏ tháng rìa |
| V12 | **Drift**: tiêu đề nhận xét thu thập nhiều dần; phân phối `freight_value` đổi về sau | 2 cột | Thấp | Dùng hai cột làm tín hiệu | Ghi chú giới hạn |
| V13 | **Khoảng trắng thừa** đầu/cuối: 8.120 nội dung nhận xét (8,2%), 1.998 tiêu đề (2,0%), 1 tên thành phố | `order_reviews`, `geolocation` | Thấp | Khớp chuỗi | Cắt khoảng trắng |
| V14 | **Tổng thanh toán lệch tổng giá trị hàng** (`price + freight_value`) từ 2 xu: **303 đơn** (0,31% của 98.665 đơn có cả thanh toán và hàng). 264 đơn trả nhiều hơn, chủ yếu thẻ tín dụng trả góp (249 đơn trên 1 kỳ): độ lệch tăng theo số kỳ (2,4% ở 1 kỳ, 6,5% ở 3 kỳ, 12% ở 7 đến 10 kỳ, 15,5% ở 12 kỳ), phù hợp với lãi trả góp (suy ra, không có cột lãi suất). 39 đơn trả ít hơn: 20 đơn lệch 2 đến 5 xu (làm tròn), 19 đơn lệch tới 51,62 (14 đơn chỉ có 1 hàng), chưa rõ nguyên nhân. Danh sách: `results/v14_payment_mismatch.csv` | `order_payments`, `order_items` | Thấp | `payment_value` chứa lãi trả góp nên không bằng giá trị hàng | Tính doanh thu từ `order_items`; chọn rõ nguồn ở M2 |

**Không phải lỗi (báo động giả của kiểm tra tự động):**

- Null cao ở hai cột nhận xét (88,3% và 58,7%): ô tuỳ chọn.
- Ngoại lai IQR ở giá, phí vận chuyển, giá trị thanh toán, cân nặng: lệch phải tự nhiên (trên thang log còn 3 dòng giá, 1.860 phí vận chuyển, 211 giá trị thanh toán, 6 độ dài mô tả, 4 cân nặng bị cờ; cần xem tay).
- Giá trị hiếm ở bang, trạng thái đơn: đuôi tự nhiên.
- 383 dòng `freight_value = 0`: có thể là miễn phí vận chuyển.
- 9 khoản `payment_value = 0`: 6 khoản voucher nằm sau các khoản đã trả đủ (5 đơn, tổng trả đúng bằng tổng giá trị hàng); 3 khoản `not_defined` thuộc đơn huỷ không có hàng.
- `geolocation` không có khoá: bảng tra cứu.

---

## Trả lời câu hỏi tự kiểm tra

**Một dòng trong `orders` là gì? Còn `order_items`?** `orders`: một đơn hàng; `order_items`: một mặt hàng trong một đơn (1 đến 21 dòng).

**Cột nào null cao nhất? Có quan trọng không?** `order_reviews.review_comment_title`, thiếu 88,3%. Không quan trọng vì là ô tuỳ chọn, trừ khi phân tích văn bản.

**Có khách trong `orders` mà không có trong `customers` không?** Không; hai bảng khớp hai chiều.

---

## Ghi chú về cách làm

- Số liệu sinh từ `notebooks/01_eda_duckdb.ipynb` (DuckDB và SQL); phát hiện tự động ở `docs/results/eda_issues.csv`.
- `notebooks/02_m1_checks.ipynb`: kiểm tra riêng cho Olist, truy từng số trong báo cáo về code (53/53 khớp) và xuất danh sách chi tiết V4, V6, V10, V14 vào `docs/results/`.
- Phát hiện tự động chỉ là gợi ý; mức ở 1.6 là đánh giá theo ảnh hưởng, không phải do code gán.
- Quy tắc nghiệp vụ như "đơn đã giao phải có ngày giao" nằm ở notebook 02 và nên thành quy tắc trong bộ DQ ở M3.
