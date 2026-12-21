# Data dictionary
Trả lời cho câu hỏi: bộ dataset gồm các bảng nào, mỗi bảng gồm các cột nào, kiểu dữ liệu và mô tả từng cột.

Primary key được in **đậm**. Data type ghi theo kiểu Spark đọc ra. Zip code có kiểu `int` nhưng thực chất là ID, nên số 0 ở đầu bị mất khi đọc.

## orders: một dòng là một đơn hàng

| Cột | Data type | Ý nghĩa |
|---|---|---|
| **order_id** | string | Mã đơn hàng |
| customer_id | string | Mã khách **của riêng đơn này**, nối sang `customers` |
| order_status | string | trạng thái đơn hàng: delivered, shipped, canceled, unavailable, invoiced, processing, created, approved |
| order_purchase_timestamp | timestamp | Lúc khách đặt hàng |
| order_approved_at | timestamp | Lúc thanh toán được duyệt |
| order_delivered_carrier_date | timestamp | Lúc giao cho đơn vị vận chuyển |
| order_delivered_customer_date | timestamp | Lúc khách nhận hàng; null nếu chưa giao |
| order_estimated_delivery_date | timestamp | Ngày giao dự kiến báo cho khách, giờ luôn là 00:00 |

## customers: một dòng là một customer_id

| Cột | Data type | Ý nghĩa |
|---|---|---|
| **customer_id** | string | Mã khách theo đơn |
| customer_unique_id | string | **Khách thật**; dùng cột này để đếm khách và tính mua lại |
| customer_zip_code_prefix | int | Mã bưu chính của khách |
| customer_city, customer_state | string | Thành phố, bang (viết tắt 2 chữ) |

## items: một dòng là một món trong đơn

| Cột | Data type | Ý nghĩa |
|---|---|---|
| **order_id, order_item_id** | string, int | Mã đơn và số thứ tự món trong đơn |
| product_id, seller_id | string | Nối sang `products` và `sellers` |
| shipping_limit_date | timestamp | Hạn người bán phải giao cho vận chuyển |
| price | double | Giá món hàng (BRL) |
| freight_value | double | Phí ship của món (BRL) |

## payments: một dòng là một lần thanh toán

| Cột | Data type | Ý nghĩa |
|---|---|---|
| **order_id, payment_sequential** | string, int | Mã đơn và số thứ tự lần thanh toán |
| payment_type | string | credit_card, boleto (phiếu thanh toán của Brazil), voucher, debit_card, not_defined |
| payment_installments | int | Số kỳ trả góp |
| payment_value | double | Số tiền (BRL) |

## reviews: một dòng là một review của một đơn

| Cột | Data type | Ý nghĩa |
|---|---|---|
| **review_id, order_id** | string | `review_id` đứng một mình **không** duy nhất |
| review_score | int | 1 đến 5 sao |
| review_comment_title, review_comment_message | string | Tiêu đề và nội dung, không bắt buộc, tiếng Bồ Đào Nha |
| review_creation_date | timestamp | Ngày gửi khảo sát cho khách |
| review_answer_timestamp | timestamp | Lúc khách trả lời |

## products: một dòng là một sản phẩm

| Cột | Data type | Ý nghĩa |
|---|---|---|
| **product_id** | string | Mã sản phẩm |
| product_category_name | string | Danh mục, tiếng Bồ Đào Nha |
| product_name_lenght, product_description_lenght | int | Số ký tự của tên và mô tả ("lenght" là lỗi chính tả có sẵn trong nguồn) |
| product_photos_qty | int | Số ảnh |
| product_weight_g | int | Cân nặng (g) |
| product_length_cm, product_height_cm, product_width_cm | int | Kích thước (cm) |

## sellers: một dòng là một người bán

| Cột | Data type | Ý nghĩa |
|---|---|---|
| **seller_id** | string | Mã người bán |
| seller_zip_code_prefix, seller_city, seller_state | int, string, string | Địa chỉ người bán |

## geolocation: một dòng là một tọa độ của một mã bưu chính

Không có primary key, một mã có nhiều dòng. Cần gộp trước khi nối.

| Cột | Data type | Ý nghĩa |
|---|---|---|
| geolocation_zip_code_prefix | int | Mã bưu chính |
| geolocation_lat, geolocation_lng | double | Vĩ độ, kinh độ |
| geolocation_city, geolocation_state | string | Thành phố, bang |

## translation: một dòng là một danh mục

| Cột | Data type | Ý nghĩa |
|---|---|---|
| **product_category_name** | string | Tên tiếng Bồ Đào Nha |
| product_category_name_english | string | Tên tiếng Anh |

## Chỉ số tự tính trong phân tích

| Tên | Định nghĩa |
|---|---|
| gmv | Tổng `price` của các món trong đơn, không gồm phí ship |
| delivery_days | Số ngày từ lúc đặt đến lúc khách nhận |
| delay_days | Ngày nhận trừ ngày dự kiến, so theo ngày; dương là trễ |
| is_late | 1 nếu `delay_days` lớn hơn 0 |
