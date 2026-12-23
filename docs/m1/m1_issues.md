# Danh sách vấn đề dữ liệu M1 (Olist, Bronze)

> Sinh tự động bằng `python scripts/build_m1_issues.py` từ `docs/eda/results/issues.csv`. Không sửa tay; bản đầy đủ từng phát hiện nằm trong CSV.

## Tóm tắt
- Giai đoạn dùng được: **2017-01 → 2018-08** (theo `order_purchase_timestamp`); tháng thưa ['2016-09', '2016-10', '2016-12', '2018-09', '2018-10'], rỗng ['2016-11'].
- Sổ này gồm **25 vấn đề** (43 phát hiện): mọi vấn đề P0/P1 và các vấn đề nhóm đã xác nhận (notebook 02, review PR, họp nhóm). Trong đó P0 2 · P1 34 · P2 7 phát hiện.
- Notebook 01 ghi tổng cộng 91 phát hiện; 48 phát hiện còn lại là ghi nhận P2 đã có cách xử lý mặc định, chỉ nằm trong `issues.csv` (xem cuối trang).
- 3 lưu ý quan trọng nhất khi dùng dữ liệu:
  1. 261,831 dòng trùng hoàn toàn → bỏ dòng trùng hoàn toàn ở Silver
  2. nối order_items với order_payments làm tiền hàng tăng 4.6% → gộp bảng con về mức đơn trước khi nối
  3. 2054 nhóm chỉ khác dấu/hoa thường/phân cách, ví dụ: 4º centenario | 4o. centenario; abadiania | abadiânia; abaete | abaeté → chuẩn hoá (bỏ dấu, chữ thường) ở Silver
- Cách xếp mức: **P0** lỗi thật, độ nặng cao hoặc ≥ 1% dòng · **P1** độ nặng trung bình hoặc lỗi thật · **P2** ghi nhận. Đặc thù tự nhiên tối đa P1.
- Mức và nhận định là bản cuối sau notebook 02 (`priority_final`, `verdict_final`). Cột *Xác nhận bởi* cho biết vấn đề được kiểm chứng hoặc chốt ở đâu; `(N1)` là nhận định của notebook 01, chưa kiểm chứng riêng.

## Tổng quan

| Mã | Vấn đề | Số dòng (%) | Mức | Nhận định |
|---|---|---|---|---|
| [EDA-KEY-01-001](#1) | `geolocation`: 261,831 dòng trùng hoàn toàn | 261,831 (26.18%) | P0 | lỗi thật |
| [EDA-OLI-01-003](#2) | `order_items.price`: nối order_items với order_payments làm tiền hàng tăng 4.6% | – | P0 | lỗi thật |
| [EDA-NUL-01-004 (+1)](#3) | `order_reviews.review_comment_title`: 87,660 null (88.35%) | tối đa 87,660 (88.35%) | P1 | đặc thù tự nhiên |
| [EDA-DIS-03-005 (+2)](#4) | `geolocation.geolocation_city`: 2054 nhóm chỉ khác dấu/hoa thường/phân cách, ví dụ: 4º centenario / 4o. centenar | tối đa 73,919 (7.39%) | P1 | lỗi thật |
| [EDA-OLI-04-007](#5) | `customers.customer_unique_id`: 3,345 customer_id thừa so với khách thật; 847 cặp đơn cách nhau <= 10 phút | 3,345 (3.36%) | P1 | đặc thù tự nhiên |
| [EDA-TIM-02-002](#6) | `orders.order_approved_at`: 1,359 dòng có order_delivered_carrier_date sớm hơn order_approved_at | 1,359 (1.37%) | P1 | đặc thù tự nhiên |
| [EDA-OLI-03-008](#7) | `order_reviews.review_id`: 814 dòng lặp review_id, 551 dòng lặp order_id | 814 (0.82%) | P1 | đặc thù tự nhiên |
| [EDA-OLI-01-009](#8) | `orders.order_id`: 775 đơn không có dòng hàng: {'unavailable': 603, 'canceled': 164, 'created': 5,  | 775 (0.78%) | P1 | đặc thù tự nhiên |
| [EDA-TIM-01-010 (+8)](#9) | `orders.order_estimated_delivery_date`: 8 tháng thưa, 0 tháng trống; ổn định 2017-03 → 2018-09; 5 tháng thưa sát rìa (bị | tối đa 708 (0.71%) | P1 | đặc thù tự nhiên |
| [EDA-OLI-01-018](#10) | `order_payments.payment_value`: 249 đơn lệch > 1 BRL (303 đơn lệch > 1 xu) | 249 (0.25%) | P1 | đặc thù tự nhiên |
| [EDA-TIM-02-019 (+2)](#11) | `orders.order_purchase_timestamp`: 166 dòng có order_delivered_carrier_date sớm hơn order_purchase_timestamp | tối đa 166 (0.17%) | P1 | lỗi thật |
| [EDA-OLI-03-020](#12) | `order_reviews.review_creation_date`: 64 đánh giá tạo trước ngày mua (so theo ngày) | 64 (0.07%) | P1 | lỗi thật |
| [EDA-REL-01-026](#13) | `products.product_category_name`: 13 dòng (2 giá trị) không có trong product_category_name_translation.product_cat | 13 (0.04%) | P1 | lỗi thật |
| [EDA-OLI-02-025 (+3)](#14) | `orders.order_status`: 14 delivered nhưng thiếu ngày duyệt | tối đa 14 (0.01%) | P1 | lỗi thật |
| [EDA-OLI-05-033](#15) | `products.product_weight_g`: 4 sản phẩm nặng 0 g | 4 (0.01%) | P1 | lỗi thật |
| [EDA-OLI-05-022](#16) | `geolocation.geolocation_lat`: 42 toạ độ ngoài hộp bao Brazil | 42 (0.00%) | P1 | lỗi thật |
| [EDA-TIM-03-032](#17) | `order_items.shipping_limit_date`: 4 ngày nằm ngoài khung dữ liệu (ví dụ 2020-02-03 20:23:22 … 2020-04-09 22:35:08) | 4 (0.00%) | P1 | lỗi thật |
| [EDA-DRF-01-035](#18) | `order_items.freight_value`: PSI lớn nhất so với kỳ 1 = 0.381 | – | P1 | đặc thù tự nhiên |
| [EDA-DRF-01-036](#19) | `order_reviews.review_comment_title`: tỷ lệ null theo kỳ: 100% → 100% → 91% → 62% | – | P1 | đặc thù tự nhiên |
| [EDA-OLI-08-031](#20) | `products.product_name_lenght`: lỗi chính tả trong tên: cột ['products.product_name_lenght', 'products.product_d | 6 | P1 | lỗi thật |
| [EDA-TYP-01-049 (+2)](#21) | `sellers.seller_zip_code_prefix`: 1,027 mã có số 0 đứng đầu: giữ dạng chuỗi | tối đa 245,733 (24.57%) | P2 | đặc thù tự nhiên |
| [EDA-OLI-03-041](#22) | `order_reviews.review_creation_date`: 5,126 đánh giá tạo trước ngày khách nhận hàng (đơn delivered, so theo ngày) | 5,126 (5.17%) | P2 | đặc thù tự nhiên |
| [EDA-OLI-03-044](#23) | `order_reviews.order_id`: 2,863 đánh giá thuộc đơn chưa giao hoặc huỷ | 2,863 (2.88%) | P2 | đặc thù tự nhiên |
| [EDA-OLI-07-067](#24) | `order_payments.payment_sequential`: 80 đơn không có lượt thanh toán số 1 | 80 (0.08%) | P2 | cần xác nhận |
| [EDA-REL-02-089](#25) | `products`: mọi sản phẩm và người bán đều có ít nhất 1 đơn: dữ liệu chỉ gồm thực thể đã bán | – | P2 | đặc thù tự nhiên |

## Chi tiết

<a id="1"></a>
### 1. EDA-KEY-01-001 · P0 · lỗi thật

- **Mô tả:** `duplicate_rows` · 261,831 dòng trùng hoàn toàn
- **Bảng.cột:** geolocation · **Số dòng:** 261,831 (26.18%)
- **Ảnh hưởng:** nối theo khoá nhân dòng, đếm sai
- **Kết luận kiểm chứng:** Giả thuyết đúng: một nửa zip có các điểm nằm trong 2.2 km.
- **Xác nhận bởi:** notebook 02
- **Đề xuất xử lý:** bỏ dòng trùng hoàn toàn ở Silver

<a id="2"></a>
### 2. EDA-OLI-01-003 · P0 · lỗi thật

- **Mô tả:** `join_fanout` · nối order_items với order_payments làm tiền hàng tăng 4.6%
- **Bảng.cột:** order_items.price, freight_value · **Số dòng:** –
- **Ảnh hưởng:** GMV, doanh thu, giá trị đơn bị nhân lên
- **Kết luận kiểm chứng:** (N1) lỗi thật
- **Xác nhận bởi:** review PR #6 (Diệp)
- **Đề xuất xử lý:** gộp bảng con về mức đơn trước khi nối

<a id="3"></a>
### 3. EDA-NUL-01-004 (+1) · P1 · đặc thù tự nhiên

- **Mô tả:** `null_values` · 2 phát hiện; vd: 87,660 null (88.35%)
- **Bảng.cột:** order_reviews.review_comment_title, order_reviews.review_comment_message · **Số dòng:** tối đa 87,660 (88.35%)
- **Ảnh hưởng:** phân tích dùng cột thiếu
- **Kết luận kiểm chứng:** Giả thuyết đúng: tỷ lệ thiếu gãy mạnh ở tháng 2018-05; trước đó thiếu là do form, không phải khách bỏ trống.
- **Xác nhận bởi:** notebook 02
- **Đề xuất xử lý:** giữ null; ghi rõ ý nghĩa thiếu trong data dictionary

<a id="4"></a>
### 4. EDA-DIS-03-005 (+2) · P1 · lỗi thật

- **Mô tả:** `inconsistent_values` · 3 phát hiện; vd: 2054 nhóm chỉ khác dấu/hoa thường/phân cách, ví dụ: 4º centenario | 4o. centenario; abadiania | abadiânia; abaete | abaeté
- **Bảng.cột:** geolocation.geolocation_city, sellers.seller_city, customers.customer_city · **Số dòng:** tối đa 73,919 (7.39%)
- **Ảnh hưởng:** gom theo thành phố, địa lý
- **Kết luận kiểm chứng:** Giả thuyết đúng: chuẩn hoá dấu và hoa thường giảm số zip nhiều tên từ 8,554 xuống 550.
- **Xác nhận bởi:** notebook 02
- **Đề xuất xử lý:** chuẩn hoá (bỏ dấu, chữ thường) ở Silver

<a id="5"></a>
### 5. EDA-OLI-04-007 · P1 · đặc thù tự nhiên

- **Mô tả:** `repeat_customer_id` · 3,345 customer_id thừa so với khách thật; 847 cặp đơn cách nhau <= 10 phút
- **Bảng.cột:** customers.customer_unique_id · **Số dòng:** 3,345 (3.36%)
- **Ảnh hưởng:** đếm khách, tỷ lệ mua lại, RFM
- **Kết luận kiểm chứng:** (N1) đặc thù tự nhiên
- **Xác nhận bởi:** họp nhóm 22/12 (Quốc)
- **Đề xuất xử lý:** gom bằng customer_unique_id; gắn cờ is_same_day_split / is_true_repeat_order

<a id="6"></a>
### 6. EDA-TIM-02-002 · P1 · đặc thù tự nhiên

- **Mô tả:** `time_order` · 1,359 dòng có order_delivered_carrier_date sớm hơn order_approved_at
- **Bảng.cột:** orders.order_approved_at, order_delivered_carrier_date · **Số dòng:** 1,359 (1.37%)
- **Ảnh hưởng:** thời gian xử lý, thời gian giao
- **Kết luận kiểm chứng:** Giả thuyết đúng: ngày duyệt ghi trễ; phần giao trước cả lúc mua mới là lỗi thật.
- **Xác nhận bởi:** notebook 02; review PR #6 (Ngọc, Diệp: chỉ kiểm theo quy trình); họp nhóm 23/12
- **Đề xuất xử lý:** vẫn tính vào chỉ số; gắn cờ is_approval_logged_late

<a id="7"></a>
### 7. EDA-OLI-03-008 · P1 · đặc thù tự nhiên

- **Mô tả:** `duplicate_review_id` · 814 dòng lặp review_id, 551 dòng lặp order_id
- **Bảng.cột:** order_reviews.review_id · **Số dòng:** 814 (0.82%)
- **Ảnh hưởng:** đếm đánh giá, điểm theo đơn
- **Kết luận kiểm chứng:** (N1) đặc thù tự nhiên
- **Xác nhận bởi:** họp nhóm 22/12 (Quốc): khách đánh giá lại là có thật, chỉ cần quy tắc chọn điểm
- **Đề xuất xử lý:** khoá là (review_id, order_id); gắn cờ has_multiple_reviews; điểm theo đơn lấy đánh giá mới nhất

<a id="8"></a>
### 8. EDA-OLI-01-009 · P1 · đặc thù tự nhiên

- **Mô tả:** `orders_without_items` · 775 đơn không có dòng hàng: {'unavailable': 603, 'canceled': 164, 'created': 5, 'invoiced': 2, 'shipped': 1}
- **Bảng.cột:** orders.order_id · **Số dòng:** 775 (0.78%)
- **Ảnh hưởng:** doanh thu, số đơn có hàng
- **Kết luận kiểm chứng:** (N1) đặc thù tự nhiên
- **Xác nhận bởi:** họp nhóm 22/12 (Quốc)
- **Đề xuất xử lý:** loại khỏi doanh thu (đơn huỷ/không có hàng)

<a id="9"></a>
### 9. EDA-TIM-01-010 (+8) · P1 · đặc thù tự nhiên

- **Mô tả:** `sparse_month` + `edge_no_delivered` · 9 phát hiện; vd: 8 tháng thưa, 0 tháng trống; ổn định 2017-03 → 2018-09; 5 tháng thưa sát rìa (bị cắt)
- **Bảng.cột:** orders.order_estimated_delivery_date, orders.order_delivered_customer_date, order_reviews.review_creation_date (+6) · **Số dòng:** tối đa 708 (0.71%)
- **Ảnh hưởng:** xu hướng theo thời gian, so sánh tháng
- **Kết luận kiểm chứng:** (N1) đặc thù tự nhiên
- **Xác nhận bởi:** họp nhóm 22/12 (Quốc)
- **Đề xuất xử lý:** chỉ phân tích xu hướng trong cửa sổ ổn định

<a id="10"></a>
### 10. EDA-OLI-01-018 · P1 · đặc thù tự nhiên

- **Mô tả:** `payment_vs_items` · 249 đơn lệch > 1 BRL (303 đơn lệch > 1 xu)
- **Bảng.cột:** order_payments.payment_value · **Số dòng:** 249 (0.25%)
- **Ảnh hưởng:** đối chiếu thanh toán, doanh thu nếu lấy payment_value
- **Kết luận kiểm chứng:** Giả thuyết đúng với nhóm trả nhiều hơn (98.7% trả góp so với 51.4% ở đơn khớp): lãi trả góp; nhóm trả ít hơn chưa rõ.
- **Xác nhận bởi:** notebook 02; review PR #6 (Diệp: làm tròn xu); họp nhóm 22/12 (GMV chỉ price)
- **Đề xuất xử lý:** cờ data_caveat; xem notebook 02

<a id="11"></a>
### 11. EDA-TIM-02-019 (+2) · P1 · lỗi thật

- **Mô tả:** `time_order` · 3 phát hiện; vd: 166 dòng có order_delivered_carrier_date sớm hơn order_purchase_timestamp
- **Bảng.cột:** orders.order_purchase_timestamp, order_delivered_carrier_date, orders.order_approved_at, order_delivered_customer_date, orders.order_delivered_carrier_date, order_delivered_customer_date · **Số dòng:** tối đa 166 (0.17%)
- **Ảnh hưởng:** thời gian xử lý, thời gian giao
- **Kết luận kiểm chứng:** (N1) lỗi thật
- **Xác nhận bởi:** review PR #6 (Ngọc, Diệp: chỉ kiểm theo quy trình); họp nhóm 23/12
- **Đề xuất xử lý:** gắn cờ has_timestamp_anomaly, loại khỏi chỉ số thời gian, không xoá

<a id="12"></a>
### 12. EDA-OLI-03-020 · P1 · lỗi thật

- **Mô tả:** `review_before_purchase` · 64 đánh giá tạo trước ngày mua (so theo ngày)
- **Bảng.cột:** order_reviews.review_creation_date · **Số dòng:** 64 (0.07%)
- **Ảnh hưởng:** điểm đánh giá theo đơn
- **Kết luận kiểm chứng:** Giả thuyết đúng một phần: 62% là đơn tách giỏ; phần còn lại chưa rõ nguyên nhân.
- **Xác nhận bởi:** notebook 02; review PR #6 (Ngọc, Diệp: so theo ngày)
- **Đề xuất xử lý:** gắn cờ, không xoá

<a id="13"></a>
### 13. EDA-REL-01-026 · P1 · lỗi thật

- **Mô tả:** `orphan_reference` · 13 dòng (2 giá trị) không có trong product_category_name_translation.product_category_name
- **Bảng.cột:** products.product_category_name · **Số dòng:** 13 (0.04%)
- **Ảnh hưởng:** nối bảng làm mất dòng nếu dùng INNER JOIN
- **Kết luận kiểm chứng:** (N1) lỗi thật
- **Xác nhận bởi:** họp nhóm 22/12 (Quốc): Silver bù bản dịch pc_gamer, portateis_cozinha_e_preparadores_de_alimentos
- **Đề xuất xử lý:** dùng LEFT JOIN

<a id="14"></a>
### 14. EDA-OLI-02-025 (+3) · P1 · lỗi thật

- **Mô tả:** `status_date_conflict` · 4 phát hiện; vd: 14 delivered nhưng thiếu ngày duyệt
- **Bảng.cột:** orders.order_status · **Số dòng:** tối đa 14 (0.01%)
- **Ảnh hưởng:** tỷ lệ giao, huỷ, thời gian giao
- **Kết luận kiểm chứng:** (N1) lỗi thật
- **Xác nhận bởi:** họp nhóm 22/12 (Quốc): delivered thiếu ngày duyệt đều mua 01–02/2017 (ghi thiếu theo đợt); canceled có ngày nhận phần lớn ở 10/2016
- **Đề xuất xử lý:** gắn cờ has_timestamp_anomaly

<a id="15"></a>
### 15. EDA-OLI-05-033 · P1 · lỗi thật

- **Mô tả:** `zero_weight` · 4 sản phẩm nặng 0 g
- **Bảng.cột:** products.product_weight_g · **Số dòng:** 4 (0.01%)
- **Ảnh hưởng:** phí ship theo cân nặng
- **Kết luận kiểm chứng:** (N1) lỗi thật
- **Xác nhận bởi:** họp nhóm 22/12 (Quốc): cùng danh mục, cùng kích thước, là cân nặng bị bỏ trống
- **Đề xuất xử lý:** coi là thiếu khi tính cước

<a id="16"></a>
### 16. EDA-OLI-05-022 · P1 · lỗi thật

- **Mô tả:** `outside_country` · 42 toạ độ ngoài hộp bao Brazil
- **Bảng.cột:** geolocation.geolocation_lat, geolocation_lng · **Số dòng:** 42 (0.00%)
- **Ảnh hưởng:** bản đồ, khoảng cách
- **Kết luận kiểm chứng:** Giả thuyết đảo dấu sai; 11 dòng là đảo Noronha hợp lệ (hộp bao quá chặt), 31 dòng geocode sai.
- **Xác nhận bởi:** notebook 02
- **Đề xuất xử lý:** loại khỏi bản đồ, giữ để nối zip

<a id="17"></a>
### 17. EDA-TIM-03-032 · P1 · lỗi thật

- **Mô tả:** `date_out_of_range` · 4 ngày nằm ngoài khung dữ liệu (ví dụ 2020-02-03 20:23:22 … 2020-04-09 22:35:08)
- **Bảng.cột:** order_items.shipping_limit_date · **Số dòng:** 4 (0.00%)
- **Ảnh hưởng:** hạn giao, thời gian xử lý của người bán
- **Kết luận kiểm chứng:** Giả thuyết đúng: 4 dòng nhập sai ngày (cách lúc mua gần 3 năm, không chỉ sai năm), không khôi phục được.
- **Xác nhận bởi:** notebook 02
- **Đề xuất xử lý:** đặt null và gắn cờ; xem notebook 02

<a id="18"></a>
### 18. EDA-DRF-01-035 · P1 · đặc thù tự nhiên

- **Mô tả:** `numeric_drift` · PSI lớn nhất so với kỳ 1 = 0.381
- **Bảng.cột:** order_items.freight_value · **Số dòng:** –
- **Ảnh hưởng:** ngưỡng, so sánh giữa các kỳ
- **Kết luận kiểm chứng:** Giả thuyết đúng: phí mỗi kg tăng 17% trong khi hàng nhẹ đi, đây là thay đổi giá cước thật.
- **Xác nhận bởi:** notebook 02
- **Đề xuất xử lý:** so sánh theo từng kỳ, không gộp

<a id="19"></a>
### 19. EDA-DRF-01-036 · P1 · đặc thù tự nhiên

- **Mô tả:** `null_drift` · tỷ lệ null theo kỳ: 100% → 100% → 91% → 62%
- **Bảng.cột:** order_reviews.review_comment_title · **Số dòng:** –
- **Ảnh hưởng:** so sánh giữa các giai đoạn
- **Kết luận kiểm chứng:** Giả thuyết đúng: tỷ lệ thiếu gãy mạnh ở tháng 2018-05; trước đó thiếu là do form, không phải khách bỏ trống.
- **Xác nhận bởi:** notebook 02
- **Đề xuất xử lý:** không so tỷ lệ thiếu giữa các kỳ

<a id="20"></a>
### 20. EDA-OLI-08-031 · P1 · lỗi thật

- **Mô tả:** `spelling_in_names` · lỗi chính tả trong tên: cột ['products.product_name_lenght', 'products.product_description_lenght']; danh mục ['costruction_tools_garden', 'home_confort', 'costruction_tools_tools', 'fashio_female_clothing']
- **Bảng.cột:** products.product_name_lenght, products.product_description_lenght · **Số dòng:** 6
- **Ảnh hưởng:** NL→SQL (M4), tra cứu danh mục
- **Kết luận kiểm chứng:** (N1) lỗi thật
- **Xác nhận bởi:** review PR #6 (Long #3)
- **Đề xuất xử lý:** đổi sang tên đúng ở Silver (length, fashion, comfort, construction) để NL→SQL ở M4 không gãy

<a id="21"></a>
### 21. EDA-TYP-01-049 (+2) · P2 · đặc thù tự nhiên

- **Mô tả:** `leading_zero_code` · 3 phát hiện; vd: 1,027 mã có số 0 đứng đầu: giữ dạng chuỗi
- **Bảng.cột:** sellers.seller_zip_code_prefix, geolocation.geolocation_zip_code_prefix, customers.customer_zip_code_prefix · **Số dòng:** tối đa 245,733 (24.57%)
- **Ảnh hưởng:** nối theo zip nếu ép sang số
- **Kết luận kiểm chứng:** (N1) đặc thù tự nhiên
- **Xác nhận bởi:** review PR #6 (Long #6)
- **Đề xuất xử lý:** giữ chuỗi đủ độ dài (vd LPAD 5 ký tự), không ép sang số

<a id="22"></a>
### 22. EDA-OLI-03-041 · P2 · đặc thù tự nhiên

- **Mô tả:** `review_before_delivery` · 5,126 đánh giá tạo trước ngày khách nhận hàng (đơn delivered, so theo ngày)
- **Bảng.cột:** order_reviews.review_creation_date · **Số dòng:** 5,126 (5.17%)
- **Ảnh hưởng:** phân tích điểm đánh giá theo trải nghiệm giao
- **Kết luận kiểm chứng:** (N1) đặc thù tự nhiên
- **Xác nhận bởi:** review PR #6 (Long #4)
- **Đề xuất xử lý:** gắn cờ is_reviewed_before_delivery (khảo sát gửi theo ngày hẹn)

<a id="23"></a>
### 23. EDA-OLI-03-044 · P2 · đặc thù tự nhiên

- **Mô tả:** `review_on_undelivered` · 2,863 đánh giá thuộc đơn chưa giao hoặc huỷ
- **Bảng.cột:** order_reviews.order_id · **Số dòng:** 2,863 (2.88%)
- **Ảnh hưởng:** avg_review_score (M2)
- **Kết luận kiểm chứng:** (N1) đặc thù tự nhiên
- **Xác nhận bởi:** review PR #6 (Long #5, chốt ở M2)
- **Đề xuất xử lý:** M2 chốt avg_review_score tính trên đơn nào

<a id="24"></a>
### 24. EDA-OLI-07-067 · P2 · cần xác nhận

- **Mô tả:** `payment_sequence_gap` · 80 đơn không có lượt thanh toán số 1
- **Bảng.cột:** order_payments.payment_sequential · **Số dòng:** 80 (0.08%)
- **Ảnh hưởng:** lọc lượt thanh toán đầu
- **Kết luận kiểm chứng:** (N1) cần xác nhận
- **Xác nhận bởi:** review PR #6 (Long #1)
- **Đề xuất xử lý:** lấy lượt đầu bằng ROW_NUMBER() theo payment_sequential, không lọc = 1

<a id="25"></a>
### 25. EDA-REL-02-089 · P2 · đặc thù tự nhiên

- **Mô tả:** `catalog_only_sold` · mọi sản phẩm và người bán đều có ít nhất 1 đơn: dữ liệu chỉ gồm thực thể đã bán
- **Bảng.cột:** products, sellers · **Số dòng:** –
- **Ảnh hưởng:** câu hỏi về sản phẩm/người bán chưa bán (M4)
- **Kết luận kiểm chứng:** (N1) đặc thù tự nhiên
- **Xác nhận bởi:** review PR #6 (Long #2)
- **Đề xuất xử lý:** M4: từ chối câu hỏi về sản phẩm/người bán chưa bán; ghi vào hạn chế

## Ghi nhận khác (chỉ trong issues.csv)

Ghi nhận P2 (đặc thù hiển nhiên hoặc kết quả của kiểm tra tổng quát), đã có cách xử lý mặc định, không cần nhóm quyết định. Sang M3 các loại này thành cảnh báo có ngưỡng, không phải check báo lỗi.

`null_values` 11, `rare_category` 8, `outlier_iqr` 5, `zero_values` 3, `padded_string` 3, `null_cooccur` 2, `near_unique_key` 2, `hidden_missing` 2, `orphan_reference` 2, `quantity_split_rows` 1, `multiple_payments` 1, `shared_review_id` 1, `orders_without_reviews` 1, `free_shipping` 1, `invalid_payment` 1, `orders_without_payments` 1, `no_key` 1, `operational_spike` 1, `spike_days` 1.
