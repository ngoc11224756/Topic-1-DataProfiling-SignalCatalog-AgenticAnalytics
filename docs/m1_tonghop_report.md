# Báo cáo tổng hợp M1: Hiểu dữ liệu Olist

Tổng hợp kết quả M1 của cả nhóm. Nguồn: Bronze `kaggle_v1` (9 bảng, chuỗi thô do `bronze_ingest.py` nạp từ CSV). Số liệu lấy từ [`notebooks/01_m1_eda.ipynb`](../notebooks/01_m1_eda.ipynb) (kiểm tra, sổ vấn đề) và [`notebooks/02_m1_eda_checks.ipynb`](../notebooks/02_m1_eda_checks.ipynb) (giả thuyết và kiểm chứng). Bảng đầy đủ ở [`docs/eda/results/`](eda/results/).

## 1. Data dictionary

Khoá được in **đậm**. Kiểu là kiểu notebook 01 suy luận từ chuỗi thô; mã và ZIP luôn giữ dạng chuỗi (ZIP có số 0 đứng đầu). Tiền tính bằng BRL. `% null` gồm cả ô thiếu ẩn (`NA`, `-`, rỗng).

### orders · 99.441 dòng · một dòng là một đơn hàng

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **order_id** | string | Mã đơn | 0 | |
| customer_id | string | Mã khách **riêng của đơn này**, nối sang `customers` | 0 | Quan hệ 1:1 với đơn; không dùng để đếm khách |
| order_status | string | delivered, shipped, canceled, unavailable, invoiced, processing, created, approved | 0 | 97% là delivered |
| order_purchase_timestamp | timestamp | Lúc đặt hàng | 0 | 2016-09-04 → 2018-10-17; dùng được 01/2017–08/2018 |
| order_approved_at | timestamp | Lúc thanh toán được duyệt | 0,16 | Có lúc ghi trễ sau khi đã giao vận chuyển (xem mục 2) |
| order_delivered_carrier_date | timestamp | Lúc giao cho đơn vị vận chuyển | 1,79 | Thiếu ở đơn chưa giao |
| order_delivered_customer_date | timestamp | Lúc khách nhận hàng | 2,98 | Thiếu ở đơn chưa giao, huỷ |
| order_estimated_delivery_date | timestamp | Ngày giao dự kiến báo cho khách | 0 | Giờ luôn 00:00: so trễ theo **ngày** (`datediff`) |

### customers · 99.441 dòng · một dòng là một `customer_id`

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **customer_id** | string | Mã khách theo đơn | 0 | |
| customer_unique_id | string | **Khách thật** | 0 | 96.096 khách; dùng để đếm khách, tính mua lại |
| customer_zip_code_prefix | string | 5 số đầu mã bưu chính | 0 | 278 dòng không có trong `geolocation` |
| customer_city, customer_state | string | Thành phố, bang (2 chữ) | 0 | Tên thành phố có vài cách viết |

### order_items · 112.650 dòng · một dòng là một món trong đơn

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **order_id, order_item_id** | string | Mã đơn, số thứ tự món (1, 2, …) | 0 | Mua 2 cái cùng sản phẩm là 2 dòng |
| product_id, seller_id | string | Nối sang `products`, `sellers` | 0 | |
| shipping_limit_date | timestamp | Hạn người bán giao cho vận chuyển | 0 | 4 dòng năm 2020 (nhập sai) |
| price | double | Giá món | 0 | Không có giá ≤ 0 |
| freight_value | double | Phí ship của dòng | 0 | = 0 là miễn phí ship; lặp ở các dòng tách số lượng |

### order_payments · 103.886 dòng · một dòng là một lượt thanh toán

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **order_id, payment_sequential** | string, bigint | Mã đơn, thứ tự lượt trả | 0 | 2.961 đơn trả nhiều lượt |
| payment_type | string | credit_card, boleto, voucher, debit_card, not_defined | 0 | 3 lượt not_defined |
| payment_installments | bigint | Số kỳ trả góp | 0 | 2 lượt = 0 kỳ |
| payment_value | double | Số tiền | 0 | Có thể lớn hơn tiền hàng do lãi trả góp; làm tròn xu trước khi so |

### order_reviews · 99.224 dòng · một dòng là một đánh giá của một đơn

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **review_id, order_id** | string | Khoá ghép | 0 | `review_id` đứng riêng **không** duy nhất |
| review_score | bigint | 1–5 sao | 0 | |
| review_comment_title | string | Tiêu đề bình luận (tiếng Bồ Đào Nha) | **88,35** | Form có ô này từ 05/2018 |
| review_comment_message | string | Nội dung bình luận | 58,72 | Không bắt buộc |
| review_creation_date | timestamp | Ngày gửi khảo sát | 0 | Chỉ có ngày (giờ 00:00): so với ngày mua theo **ngày** |
| review_answer_timestamp | timestamp | Lúc khách trả lời | 0 | |

### products · 32.951 dòng · một dòng là một sản phẩm

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **product_id** | string | Mã sản phẩm | 0 | |
| product_category_name | string | Danh mục (tiếng Bồ Đào Nha) | 1,85 | 2 danh mục thiếu bản dịch |
| product_name_lenght, product_description_lenght | bigint | Số ký tự tên, mô tả | 1,85 | "lenght" là lỗi chính tả có sẵn trong nguồn |
| product_photos_qty | bigint | Số ảnh | 1,85 | 4 cột trên thiếu cùng các dòng |
| product_weight_g | bigint | Cân nặng (g) | 0,01 | 4 sản phẩm = 0 g |
| product_length_cm, product_height_cm, product_width_cm | bigint | Kích thước (cm) | 0,01 | |

### sellers · 3.095 dòng · một dòng là một người bán

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **seller_id** | string | Mã người bán | 0 | |
| seller_zip_code_prefix, seller_city, seller_state | string | Địa chỉ người bán | 0 | 7 ZIP không có trong `geolocation` |

### geolocation · 1.000.163 dòng · một dòng là một toạ độ của một mã ZIP

Không có khoá: một ZIP có nhiều dòng (trung vị 29). Phải gộp về một dòng mỗi ZIP trước khi nối.

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| geolocation_zip_code_prefix | string | Mã ZIP | 0 | 19.015 mã |
| geolocation_lat, geolocation_lng | double | Vĩ độ, kinh độ | 0 | 42 điểm ngoài hộp bao Brazil |
| geolocation_city, geolocation_state | string | Thành phố, bang | 0 | 2.054 nhóm tên chỉ khác dấu/hoa thường |

### product_category_name_translation · 71 dòng · một dòng là một danh mục

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| **product_category_name** | string | Tên tiếng Bồ Đào Nha |
| product_category_name_english | string | Tên tiếng Anh |

### Chỉ số tự tính dùng trong phân tích

| Tên | Định nghĩa |
|---|---|
| gmv | Tổng `price` các món của đơn, **không gồm phí ship** (nhóm đã chốt) |
| delivery_days | Số ngày từ lúc đặt đến lúc khách nhận |
| delay_days | Ngày nhận trừ ngày dự kiến (theo ngày); dương là trễ |
| is_late | 1 nếu `delay_days` > 0 |

## 2. Danh sách vấn đề

Notebook 01 ghi **83 phát hiện** ([`issues.csv`](eda/results/issues.csv)), mỗi phát hiện có mô tả, độ nặng, nhận định, cách xử lý và tiêu chí chất lượng. Notebook 02 kiểm chứng các bất thường chính và ghi kết luận ngược vào sổ (cột `verdict_final`, `priority_final`, `n2_conclusion`). Nguyên tắc: **gắn cờ, không xoá**.

**Cách xếp ưu tiên** (nhóm đã chốt). P0: lỗi thật có độ nặng cao hoặc ảnh hưởng ≥ 1% dòng. P1: độ nặng trung bình hoặc lỗi thật. P2: ghi nhận. **Đặc thù tự nhiên tối đa P1** (vẫn cần gắn cờ ở Silver nhưng không phải lỗi).

| Nhận định cuối | P0 | P1 | P2 |
|---|---|---|---|
| Lỗi thật | 2 | 16 | 0 |
| Đặc thù tự nhiên | 0 | 17 | 8 |
| Cần xác nhận (chủ yếu ngoại lai, giá trị hiếm, drift nhẹ; đã có cách xử lý) | 0 | 0 | 40 |

### 2.1 Lỗi thật cần xử lý trước khi dùng dữ liệu

| Vấn đề | Mức | Ảnh hưởng | Xử lý |
|---|---|---|---|
| Nối thẳng `order_items` với `order_payments` làm tiền hàng tăng 4,6% | **P0** | Doanh thu, giá trị đơn bị nhân lên | Gộp bảng con về mức đơn trước khi nối |
| Geolocation: 261.831 dòng trùng hoàn toàn (26%) | **P0** | Nối theo ZIP nhân dòng | Bỏ dòng trùng, gộp một dòng mỗi ZIP (toạ độ trung vị) |
| Thứ tự quy trình sai: 166 đơn giao vận chuyển trước lúc mua, 61 đơn khách nhận trước lúc duyệt, 23 đơn khách nhận trước khi giao vận chuyển | P1 | Thời gian giao, thời gian xử lý | Gắn cờ `has_timestamp_anomaly` |
| 30 đơn trạng thái mâu thuẫn ngày (14 delivered thiếu ngày duyệt, 8 thiếu ngày nhận, 2 thiếu ngày giao vận chuyển, 6 canceled có ngày nhận) | P1 | Tỷ lệ giao, huỷ | Gắn cờ |
| 814 dòng lặp `review_id` (551 dòng lặp `order_id`) | P1 | Đếm đánh giá, điểm theo đơn | Khoá `(review_id, order_id)`; lấy đánh giá mới nhất mỗi đơn |
| 64 đánh giá tạo trước ngày mua (so theo ngày) | P1 | Điểm đánh giá | 40 dòng là đơn tách giỏ mượn đánh giá; 24 dòng chưa rõ: gắn cờ |
| 4 dòng `shipping_limit_date` năm 2020 | P1 | Hạn giao | Đặt null, gắn cờ |
| 42 toạ độ ngoài hộp bao Brazil | P1 | Bản đồ | 11 điểm là đảo Fernando de Noronha (giữ); 31 điểm geocode sai (null) |
| 13 sản phẩm thuộc 2 danh mục thiếu bản dịch; 4 sản phẩm nặng 0 g | P1 | Phân tích danh mục, phí ship | Bù bản dịch; cân nặng 0 thành null |
| Tên thành phố viết nhiều cách (geolocation, customers, sellers) | P1 | Gom theo thành phố | Chuẩn hoá: số ZIP nhiều tên giảm 8.554 → 550 |

### 2.2 Đặc thù tự nhiên, không được xoá

- **Ngày duyệt ghi trễ (1.359 đơn giao vận chuyển trước lúc duyệt):** 66% lệch dưới 24 giờ và 88% vẫn giao sau lúc mua. Không dùng `order_approved_at` để tính thời gian xử lý; tính từ lúc mua.
- **Giao trễ so với ngày hẹn** (trước đây bị xếp nhầm là lỗi thứ tự ngày): ngày hẹn không phải một bước của quy trình, nên đơn giao vận chuyển sau ngày hẹn chỉ là giao trễ. Tỷ lệ trễ (theo ngày): 6,8% đơn đã giao; tháng 1–8: **3,50% năm 2017, 7,73% năm 2018**. Tháng trễ cao bất thường: 11/2017, 02/2018, 03/2018.
- **Đơn tách giỏ:** 3.345 `customer_id` thừa so với khách thật; 25% cặp đơn liên tiếp của một khách cách nhau ≤ 10 phút; cả 789 `review_id` dùng chung đều cùng một khách.
- **775 đơn không có dòng hàng** (603 unavailable, 164 canceled): loại khỏi doanh thu.
- **Thanh toán lệch tiền hàng:** 249 đơn lệch > 1 BRL (303 đơn lệch > 1 xu sau khi làm tròn). 232 đơn trả nhiều hơn, 98,7% trả góp: lãi trả góp. 17 đơn trả ít hơn chưa rõ.
- **Bình luận thiếu nhiều** (tiêu đề 88%, nội dung 59%): không bắt buộc; ô tiêu đề có từ 05/2018. Không so tỷ lệ có bình luận giữa hai giai đoạn.
- **Phí ship tăng theo thời gian** (PSI 0,38): phí mỗi kg tăng 17% trong khi hàng nhẹ đi: giá cước tăng thật.
- **Phí ship = 0** là miễn phí ship; **đơn nhiều lượt thanh toán** là trả bằng nhiều thẻ/voucher.

### 2.3 Khung thời gian

- Dùng được **01/2017 – 08/2018**. 2016 rất thưa (10/2016 dừng ngày 22; 11/2016 không có đơn). 09–10/2018 chỉ 20 đơn, không có đơn delivered: dữ liệu bị cắt.
- Ngày đông đơn nhất là Black Friday 24/11/2017 (1.176 đơn): khuyến mại, không coi là ngoại lai.

### 2.4 Kết quả kiểm chứng (notebook 02)

| Bất thường | Phát hiện trong sổ | Trước | Còn chưa giải thích |
|---|---|---|---|
| Giao vận chuyển trước lúc duyệt | EDA-TIM-02-002 | 1.359 | 166 (giao trước cả lúc mua) |
| Hạn giao năm 2020 | EDA-TIM-03-031 | 4 | 0 |
| Đánh giá trước ngày mua | EDA-OLI-03-020 | 64 | 24 |
| Thanh toán lệch tiền hàng | EDA-OLI-01-018 | 249 | 17 |
| Toạ độ ngoài Brazil | EDA-OLI-05-022 | 42 | 0 |
| Tên thành phố nhiều cách viết | EDA-DIS-03-005, -027, -028 | 8.554 ZIP | 550 ZIP |

Quy tắc làm sạch tương ứng ở [`cleaning_rules.csv`](eda/results/cleaning_rules.csv) (có cột `issue_id`), là đầu vào cho tầng Silver.

### 2.5 Hạn chế

- Ngoại lai IQR và drift chỉ là tín hiệu; 40 phát hiện "cần xác nhận" đều ở P2 và đã có cách xử lý mặc định.
- Phát hiện tên gần trùng không bắt được lỗi gõ (ví dụ `sao pualo`).
- Tiền đang tính bằng `double`, đã làm tròn xu khi so, chưa chuyển decimal.

### 2.6 Quyết định đã chốt

| Quyết định | Chốt | Ghi chú |
|---|---|---|
| Mức ưu tiên của đặc thù tự nhiên | Tối đa **P1** | Vẫn gắn cờ ở Silver; chỉ lỗi thật mới là P0 |
| Doanh thu (GMV) | Tổng `order_items.price`, **không gồm phí ship** | Phí ship (`freight_value`) phân tích riêng; `payment_value` chỉ dùng cho phân tích thanh toán |

## 3. Trả lời câu hỏi tự kiểm tra

- **Một dòng `orders` là gì? `order_items`?** Một đơn hàng; một món trong đơn (mua 2 cái cùng sản phẩm là 2 dòng).
- **Cột nào null cao nhất, có quan trọng không?** `review_comment_title` (88%). Không quan trọng cho doanh thu, nhưng phải biết nó thiếu do form trước 05/2018, nếu không sẽ kết luận sai về hành vi bình luận.
- **Có khách trong `orders` mà không có trong `customers` không?** Không: mọi `customer_id` của `orders` đều có trong `customers` (0 dòng mồ côi).

## 4. Ghi nhận nhận xét review PR #6

| Người góp ý | Nhận xét | Đã xử lý |
|---|---|---|
| Long | Hỗ trợ cột `_corrupt_record` của Bronze mới; báo nhầm "không có khoá" ở `order_items`; bảng 2017/2018 bị nhân dòng | Long đã sửa trong commit `32e21b1` |
| Ngọc, Diệp | P0 lẫn cả đặc thù tự nhiên | Chỉ lỗi thật mới là P0; đặc thù tự nhiên tối đa P1 (nhóm đã chốt). P0 giảm 7 → 3 (sau kiểm chứng còn 2) |
| Ngọc, Diệp | Sổ vấn đề chưa cập nhật theo notebook 02 | Notebook 02 ghi `verdict_final`, `priority_final`, `n2_conclusion` vào `issues.csv`; `cleaning_rules.csv` có `issue_id` |
| Ngọc, Diệp | 473 đơn hẹn giao trước ngày giao vận chuyển, 12 đơn hẹn giao trước lúc duyệt bị xếp là lỗi | Thứ tự ngày chỉ kiểm theo quy trình khai báo (`TIME_FLOW`: mua → duyệt → giao vận chuyển → khách nhận); các đơn này là giao trễ |
| Diệp | Giao trễ tính hai cách (timestamp so với ngày hẹn 00:00) | Mọi chỗ dùng `datediff(delivered, estimated) > 0`: 2017/2018 ra 3,50% / 7,73% |
| Diệp | Bảng 2017/2018 nhân dòng | Đã sửa trong commit của Long (tách CTE cấp đơn và cấp món) |
| Ngọc, Diệp | Đánh giá trước lúc mua phải so theo ngày | So theo ngày: 74 → 64 (notebook 01 và 02) |
| Diệp | Tiền chưa làm tròn trước khi so | Làm tròn chênh lệch về xu: 380 → 303 đơn lệch > 1 xu |
| Ngọc | Cột `action` còn trống; thiếu báo cáo văn bản | Mọi phát hiện đều có cách xử lý (mặc định theo loại kiểm tra); báo cáo này |
| Ngọc | Doanh thu GMV chỉ `price` hay cả `price + freight` | Nhóm đã chốt: chỉ `price`, không gồm phí ship (mục 2.6) |
| (thêm) | Kiểm tra ngày nằm ngoài khung dữ liệu | EDA-TIM-03: bắt 4 dòng `shipping_limit_date` năm 2020 |
