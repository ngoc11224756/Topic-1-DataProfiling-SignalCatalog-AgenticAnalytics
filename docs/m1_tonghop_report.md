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
| order_approved_at | timestamp | Lúc thanh toán được duyệt | 0,16 | Có lúc ghi trễ (xem mục 2) |
| order_delivered_carrier_date | timestamp | Lúc giao cho đơn vị vận chuyển | 1,79 | Thiếu ở đơn chưa giao |
| order_delivered_customer_date | timestamp | Lúc khách nhận hàng | 2,98 | Thiếu ở đơn chưa giao, huỷ |
| order_estimated_delivery_date | timestamp | Ngày giao dự kiến báo cho khách | 0 | Giờ luôn 00:00 |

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
| payment_value | double | Số tiền | 0 | Có thể lớn hơn tiền hàng do lãi trả góp |

### order_reviews · 99.224 dòng · một dòng là một đánh giá của một đơn

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **review_id, order_id** | string | Khoá ghép | 0 | `review_id` đứng riêng **không** duy nhất |
| review_score | bigint | 1–5 sao | 0 | |
| review_comment_title | string | Tiêu đề bình luận (tiếng Bồ Đào Nha) | **88,35** | Form có ô này từ 05/2018 |
| review_comment_message | string | Nội dung bình luận | 58,72 | Không bắt buộc |
| review_creation_date | timestamp | Ngày gửi khảo sát | 0 | Giờ luôn 00:00 |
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
| gmv | Tổng `price` các món của đơn, không gồm phí ship |
| delivery_days | Số ngày từ lúc đặt đến lúc khách nhận |
| delay_days | Ngày nhận trừ ngày dự kiến (theo ngày); dương là trễ |
| is_late | 1 nếu `delay_days` > 0 |

## 2. Danh sách vấn đề

Notebook 01 ghi **85 phát hiện**: 7 P0, 30 P1, 48 P2 ([`issues.csv`](eda/results/issues.csv)). Mỗi phát hiện có mô tả, độ nặng, nhận định (lỗi thật / đặc thù tự nhiên / cần xác nhận), cách xử lý và một trong 5 tiêu chí chất lượng. Nguyên tắc: **gắn cờ, không xoá**.

### 2.1 Lỗi thật cần xử lý trước khi dùng dữ liệu

| Vấn đề | Mức | Ảnh hưởng | Xử lý |
|---|---|---|---|
| Nối thẳng `order_items` với `order_payments` làm tiền hàng tăng 4,6% | P0 | Doanh thu, giá trị đơn bị nhân lên | Gộp bảng con về mức đơn trước khi nối |
| Geolocation: 261.831 dòng trùng hoàn toàn (26%) | P0 | Nối theo ZIP nhân dòng | Bỏ dòng trùng, gộp một dòng mỗi ZIP (toạ độ trung vị) |
| 1.359 đơn giao vận chuyển trước lúc duyệt | P0 | Thời gian xử lý đơn bị âm | Ngày duyệt ghi trễ (notebook 02); tính từ lúc mua, gắn cờ |
| 166 đơn giao vận chuyển trước lúc mua; 23 đơn khách nhận trước khi giao vận chuyển; 61/12/473 đơn lệch thứ tự ngày khác | P1 | Thời gian giao sai | Gắn cờ `has_timestamp_anomaly` |
| 30 đơn trạng thái mâu thuẫn ngày (delivered thiếu ngày, canceled có ngày giao) | P1 | Tỷ lệ giao/huỷ | Gắn cờ |
| 814 dòng lặp `review_id`; 74 đánh giá tạo trước lúc mua | P1 | Đếm đánh giá, điểm theo đơn | Khoá `(review_id, order_id)`; lấy đánh giá mới nhất mỗi đơn |
| 4 dòng `shipping_limit_date` năm 2020 | P1 | Hạn giao sai | Đặt null, gắn cờ |
| 42 toạ độ ngoài Brazil | P1 | Bản đồ | 11 điểm là đảo Fernando de Noronha (giữ); 31 điểm geocode sai (null) |
| 13 sản phẩm thuộc 2 danh mục thiếu bản dịch; 4 sản phẩm nặng 0 g | P1 | Phân tích danh mục, phí ship | Bù bản dịch; cân nặng 0 thành null |
| Tên thành phố viết nhiều cách | P1 | Gom theo thành phố | Chuẩn hoá (bỏ dấu, chữ thường): số ZIP nhiều tên giảm 8.554 → 550 |

### 2.2 Đặc thù tự nhiên, không được xoá

- **Đơn tách giỏ:** 3.345 `customer_id` thừa so với khách thật; 25% cặp đơn liên tiếp của một khách cách nhau ≤ 10 phút. Cả 789 `review_id` dùng chung đều cùng một khách. Không phải mua lại thật.
- **775 đơn không có dòng hàng** (603 unavailable, 164 canceled): loại khỏi doanh thu, không phải lỗi nối.
- **Thanh toán lệch tiền hàng > 1 BRL (249 đơn):** 232 đơn trả nhiều hơn, 98,7% trả góp: đây là lãi trả góp. Doanh thu tính từ `price`.
- **Bình luận thiếu nhiều** (tiêu đề 88%, nội dung 59%): không bắt buộc; tiêu đề chỉ có từ 05/2018 (form đổi). Không so tỷ lệ có bình luận giữa hai giai đoạn. *(Ghi P0 do tỷ lệ thiếu cao, nhưng không phải lỗi.)*
- **Phí ship tăng theo thời gian** (PSI 0,38): phí mỗi kg tăng 17% trong khi hàng nhẹ đi: giá cước tăng thật. So theo từng năm.
- **Phí ship = 0** là miễn phí ship; **đơn nhiều lượt thanh toán** là trả bằng nhiều thẻ/voucher.

### 2.3 Khung thời gian

- Dùng được **01/2017 – 08/2018**. 2016 rất thưa (10/2016 dừng ngày 22; 11/2016 không có đơn). 09–10/2018 chỉ 20 đơn, không có đơn delivered: dữ liệu bị cắt.
- Ngày đông đơn nhất là Black Friday 24/11/2017: khuyến mại, không coi là ngoại lai.

### 2.4 Kết quả kiểm chứng (notebook 02)

| Bất thường | Trước | Còn chưa giải thích |
|---|---|---|
| Giao vận chuyển trước lúc duyệt | 1.359 | 166 (giao trước cả lúc mua) |
| Hạn giao năm 2020 | 4 | 0 |
| Đánh giá trước lúc mua | 74 | 29 |
| Thanh toán lệch tiền hàng | 249 | 17 |
| Toạ độ ngoài Brazil | 42 | 0 |
| Tên thành phố nhiều cách viết | 8.554 ZIP | 550 ZIP |

Quy tắc làm sạch tương ứng ở [`cleaning_rules.csv`](eda/results/cleaning_rules.csv), là đầu vào cho tầng Silver.

### 2.5 Hạn chế

- Ngoại lai IQR và drift chỉ là tín hiệu; cần xác nhận nghiệp vụ trước khi xử lý.
- Phát hiện tên gần trùng không bắt được lỗi gõ (ví dụ `sao pualo`).
- Tiền đang tính bằng `double`, chưa chuyển decimal.

## 3. Trả lời câu hỏi tự kiểm tra

- **Một dòng `orders` là gì? `order_items`?** Một đơn hàng; một món trong đơn (mua 2 cái cùng sản phẩm là 2 dòng).
- **Cột nào null cao nhất, có quan trọng không?** `review_comment_title` (88%). Không quan trọng cho doanh thu, nhưng phải biết nó thiếu do form trước 05/2018, nếu không sẽ kết luận sai về hành vi bình luận.
- **Có khách trong `orders` mà không có trong `customers` không?** Không: mọi `customer_id` của `orders` đều có trong `customers` (0 dòng mồ côi).
