# Báo cáo tổng hợp M1: Hiểu dữ liệu Olist

Tổng hợp kết quả M1 của cả nhóm. Nguồn: Bronze `kaggle_v1` (9 bảng chuỗi thô do `bronze_ingest.py` nạp từ CSV). Số liệu lấy từ [`notebooks/01_m1_eda.ipynb`](../../notebooks/01_m1_eda.ipynb) (khám phá, sổ vấn đề) và [`notebooks/02_m1_eda_checks.ipynb`](../../notebooks/02_m1_eda_checks.ipynb) (giả thuyết và kiểm chứng). Danh sách vấn đề dạng văn bản ở [`docs/m1_issues.md`](m1_issues.md), bảng đầy đủ ở [`docs/eda/results/`](../eda/results/).

## 0. Tóm tắt để duyệt M1

**Đầu ra M1 theo README** ("notebook profiling + danh sách vấn đề bằng văn bản"):

| Yêu cầu | Ở đâu | Trạng thái |
|---|---|---|
| 1.1 Tổng quan dữ liệu, ý nghĩa cột | Notebook 01 mục 01; data dictionary (mục 1 dưới đây) | Đạt |
| 1.2 Grain và khoá, bẫy nối bảng | Notebook 01 mục 02, 05.1, EDA-OLI-01 | Đạt |
| 1.3 Thiếu dữ liệu, có quan trọng không | Notebook 01 mục 03, drift null ở 05.3 | Đạt |
| 1.4 Phân phối, ngoại lai | Notebook 01 mục 04 | Đạt |
| 1.5 Bất thường (thứ tự ngày, quy tắc nghiệp vụ, độ phủ, drift) | Notebook 01 mục 05; kiểm chứng ở notebook 02 | Đạt |
| 1.6 Danh sách vấn đề: mô tả, mức độ, ảnh hưởng | Sổ vấn đề `m1_issues.md` (25 vấn đề); bản đầy đủ 91 phát hiện ở `issues.csv` (có cột `impact`) | Đạt |
| 3 câu hỏi tự kiểm tra | Notebook 01 mục 08 (số in từ code); mục 3 dưới đây | Đạt |
| Bảng profiling trong DB, sinh từ pipeline (OJT) | `python -m src.pipeline.profiling` chạy lại 2 notebook (`--execute`) và nạp 10 bảng `dq.eda_*` (ví dụ `dq.eda_issues`, `dq.eda_cleaning_rules`) | Đạt |

**Kết quả chính:** 91 phát hiện; sau kiểm chứng còn **P0 2 · P1 34 · P2 55**. Hai việc P0 là bỏ 261.831 dòng trùng trong `geolocation` và gộp bảng con về mức đơn trước khi nối (nối thẳng làm tiền hàng tăng 4,6%). Giai đoạn dùng được: **01/2017 – 08/2018**.

**Đánh giá theo góc PM:**
- **Rủi ro chấm điểm đã xử lý.** Dữ liệu sẽ bị thay bằng bản cài lỗi, nên mọi số liệu trong notebook, phần "Nhận xét" và `m1_issues.md` đều tính lại từ code (`python scripts/build_m1_issues.py`), không ghi cứng. Các kiểm tra ở mục 01–05.3 chạy tổng quát theo kiểu cột; chỉ mục 05.4 là quy tắc riêng của Olist.
- **Chưa làm, có chủ ý:**
  - Không chuyển vị trí các ô của notebook theo đúng bảng đề xuất của Diệp (ví dụ chuyển 05.1 lên 1.2). Đổi chỗ ô dễ làm hỏng biến dùng chung mà không thêm nội dung; tên mục đã ghi số bước và bảng trên đã đối chiếu từng bước.
  - "Nhận xét" in từ code thay vì ô markdown viết tay, để vẫn đúng khi đổi dữ liệu.
- **Sổ vấn đề chỉ giữ 25 vấn đề:** mọi vấn đề P0/P1 và các vấn đề nhóm đã xác nhận (notebook 02, review PR, họp nhóm), mỗi vấn đề ghi rõ *xác nhận bởi* ai. 48 phát hiện còn lại là ghi nhận P2 đã có cách xử lý mặc định, chỉ nằm trong `issues.csv`. Danh sách xác nhận nằm ở biến `CONFIRMED` trong `scripts/build_m1_issues.py`; nhóm chốt thêm thì thêm một dòng.
- **Mọi vấn đề trong sổ đều đã được xác nhận.** 8 vấn đề P1 trước đó chỉ là nhận định của notebook 01 đã được duyệt ngày 22/12 (Quốc), sau khi truy vấn lại Bronze. Một vấn đề đổi nhận định: một đơn có nhiều đánh giá là **đặc thù tự nhiên** (khách đánh giá lại là có thật; 458/547 đơn là do tách giỏ), không phải lỗi. "Tháng thưa" và "tháng cuối chưa giao" gộp thành một vấn đề.
- **Chuyển sang M2/M3:** các điểm còn mở của M1 (`avg_review_score` tính trên đơn nào, tỷ lệ phí ship/giá, cách xử lý từng cờ) đã chốt ở họp 23/12, xem mục 2.7 và [`docs/m2/plan_m2.md`](../m2/plan_m2.md). 41 phát hiện "cần xác nhận" (đều P2, đã có cách xử lý mặc định) sẽ thành ngưỡng của DQ suite ở M3.
- **Trạng thái:** PR #6 đã merge. PR `m1_update_eda` khép lại M1: nạp kết quả profiling vào DB bằng pipeline, ghi quyết định họp 23/12 vào sổ vấn đề và báo cáo.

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
| customer_zip_code_prefix | string | 5 số đầu mã bưu chính | 0 | 23.995 mã có số 0 đứng đầu: giữ chuỗi 5 ký tự (`LPAD`); 278 dòng không có trong `geolocation` |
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
| **order_id, payment_sequential** | string, bigint | Mã đơn, thứ tự lượt trả | 0 | 2.961 đơn trả nhiều lượt; 80 đơn không có lượt số 1 (lấy lượt đầu bằng `ROW_NUMBER()`, không lọc `= 1`) |
| payment_type | string | credit_card, boleto, voucher, debit_card, not_defined | 0 | 3 lượt not_defined |
| payment_installments | bigint | Số kỳ trả góp | 0 | 2 lượt = 0 kỳ |
| payment_value | double | Số tiền | 0 | Có thể lớn hơn tiền hàng do lãi trả góp; làm tròn xu trước khi so |

### order_reviews · 99.224 dòng · một dòng là một đánh giá của một đơn

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **review_id, order_id** | string | Khoá ghép | 0 | `review_id` đứng riêng **không** duy nhất; 2.863 đánh giá thuộc đơn chưa giao hoặc huỷ |
| review_score | bigint | 1–5 sao | 0 | |
| review_comment_title | string | Tiêu đề bình luận (tiếng Bồ Đào Nha) | **88,35** | Form có ô này từ 05/2018 |
| review_comment_message | string | Nội dung bình luận | 58,72 | Không bắt buộc |
| review_creation_date | timestamp | Ngày gửi khảo sát | 0 | Chỉ có ngày (giờ 00:00): so theo **ngày**. 5.126 đánh giá của đơn delivered tạo trước ngày nhận hàng (khảo sát gửi theo ngày hẹn) |
| review_answer_timestamp | timestamp | Lúc khách trả lời | 0 | |

### products · 32.951 dòng · một dòng là một sản phẩm

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **product_id** | string | Mã sản phẩm | 0 | |
| product_category_name | string | Danh mục (tiếng Bồ Đào Nha) | 1,85 | 2 danh mục thiếu bản dịch |
| product_name_lenght, product_description_lenght | bigint | Số ký tự tên, mô tả | 1,85 | "lenght" là lỗi chính tả của nguồn: Silver đổi thành `length` |
| product_photos_qty | bigint | Số ảnh | 1,85 | 4 cột trên thiếu cùng các dòng |
| product_weight_g | bigint | Cân nặng (g) | 0,01 | 4 sản phẩm = 0 g |
| product_length_cm, product_height_cm, product_width_cm | bigint | Kích thước (cm) | 0,01 | |

### sellers · 3.095 dòng · một dòng là một người bán

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **seller_id** | string | Mã người bán | 0 | |
| seller_zip_code_prefix, seller_city, seller_state | string | Địa chỉ người bán | 0 | ZIP giữ chuỗi 5 ký tự; 7 ZIP không có trong `geolocation` |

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
| product_category_name_english | string | Tên tiếng Anh (4 tên sai chính tả: `costruction_tools_garden`, `costruction_tools_tools`, `home_confort`, `fashio_female_clothing`; Silver sửa) |

### Chỉ số tự tính dùng trong phân tích

| Tên | Định nghĩa |
|---|---|
| gmv | Tổng `price` các món của đơn, **không gồm phí ship** (nhóm đã chốt) |
| delivery_days | Số ngày từ lúc đặt đến lúc khách nhận |
| delay_days | Ngày nhận trừ ngày dự kiến (theo ngày); dương là trễ |
| is_late | 1 nếu `delay_days` > 0 |

## 2. Danh sách vấn đề

Sổ vấn đề: [`m1_issues.md`](m1_issues.md), gồm **25 vấn đề** (P0/P1 và các vấn đề nhóm đã xác nhận). Mỗi vấn đề có mã, bảng.cột, mô tả, số dòng, mức, ảnh hưởng, kết luận kiểm chứng, nơi xác nhận và đề xuất xử lý. Toàn bộ 91 phát hiện của notebook 01 nằm trong output [`issues.csv`](../eda/results/issues.csv); bảng dưới đây đếm trên toàn bộ. Nguyên tắc: **gắn cờ, không xoá**.

**Cách xếp mức** (nhóm đã chốt). P0: lỗi thật có độ nặng cao hoặc ảnh hưởng ≥ 1% dòng. P1: độ nặng trung bình hoặc lỗi thật. P2: ghi nhận. **Đặc thù tự nhiên tối đa P1.**

| Nhận định cuối | P0 | P1 | P2 |
|---|---|---|---|
| Lỗi thật | 2 | 16 | 0 |
| Đặc thù tự nhiên | 0 | 18 | 14 |
| Cần xác nhận (ngoại lai, giá trị hiếm, null nhẹ; đã có cách xử lý) | 0 | 0 | 41 |

### 2.1 Lỗi thật cần xử lý ở Silver

| Vấn đề | Mức | Ảnh hưởng | Xử lý |
|---|---|---|---|
| Nối thẳng `order_items` với `order_payments` làm tiền hàng tăng 4,6% | **P0** | GMV, doanh thu, giá trị đơn bị nhân lên | Gộp bảng con về mức đơn trước khi nối |
| `geolocation`: 261.831 dòng trùng hoàn toàn (26%) | **P0** | Nối theo ZIP nhân dòng | Bỏ dòng trùng, gộp một dòng mỗi ZIP (toạ độ trung vị) |
| Thứ tự quy trình sai: 166 đơn giao vận chuyển trước lúc mua, 61 đơn khách nhận trước lúc duyệt, 23 đơn khách nhận trước khi giao vận chuyển | P1 | Thời gian giao, thời gian xử lý | Gắn cờ `has_timestamp_anomaly` |
| 30 đơn trạng thái mâu thuẫn ngày (14 delivered thiếu ngày duyệt, 8 thiếu ngày nhận, 2 thiếu ngày giao vận chuyển, 6 canceled có ngày nhận) | P1 | Tỷ lệ giao, huỷ | Gắn cờ |
| 64 đánh giá tạo trước ngày mua (so theo ngày) | P1 | Điểm đánh giá | 40 dòng là đơn tách giỏ mượn đánh giá; 24 dòng chưa rõ: gắn cờ |
| Lỗi chính tả trong tên: 2 cột `*_lenght`, 4 danh mục tiếng Anh | P1 | NL→SQL ở M4, tra cứu danh mục | Đổi sang tên đúng ở Silver |
| 4 dòng `shipping_limit_date` năm 2020 | P1 | Hạn giao | Đặt null, gắn cờ |
| 42 toạ độ ngoài hộp bao Brazil | P1 | Bản đồ | 11 điểm là đảo Fernando de Noronha (giữ); 31 điểm geocode sai (null) |
| 13 sản phẩm thuộc 2 danh mục thiếu bản dịch; 4 sản phẩm nặng 0 g | P1 | Phân tích danh mục, phí ship | Bù bản dịch, dùng LEFT JOIN; cân nặng 0 thành null |
| Tên thành phố viết nhiều cách (geolocation, customers, sellers) | P1 | Gom theo thành phố | Chuẩn hoá: số ZIP nhiều tên giảm 8.554 → 550 |

### 2.2 Đặc thù tự nhiên: gắn cờ, không xoá

- **Ngày duyệt ghi trễ (1.359 đơn giao vận chuyển trước lúc duyệt):** 66% lệch dưới 24 giờ, 88% vẫn giao sau lúc mua. Tính thời gian xử lý từ lúc mua, không từ `order_approved_at`. Họp 23/12 tách thành 2 cờ (mục 2.7).
- **Giao trễ so với ngày hẹn:** ngày hẹn không phải một bước của quy trình. Tỷ lệ trễ (theo ngày): 6,8% đơn đã giao; tháng 1–8: **3,50% năm 2017, 7,73% năm 2018**. Tháng trễ cao bất thường: 11/2017, 02/2018, 03/2018.
- **Đánh giá trước ngày nhận hàng:** 5.126 đánh giá (5,2% đơn delivered, so theo ngày) do khảo sát gửi theo ngày hẹn. Gắn cờ `is_reviewed_before_delivery`.
- **Đánh giá của đơn chưa giao/huỷ:** 2.863 đánh giá. M2 chốt `avg_review_score` tính trên đơn nào.
- **Một đơn nhiều đánh giá** (547 đơn; 202 đơn các đánh giá khác điểm): 458 đơn là do tách giỏ dùng chung đánh giá, phần còn lại là khách đánh giá lại (trung vị cách 5 ngày). Khoá `(review_id, order_id)`, gắn cờ `has_multiple_reviews`, điểm theo đơn lấy đánh giá mới nhất.
- **Khách mua nhiều lần và đơn tách giỏ:** 3.345 `customer_id` thừa so với 96.096 khách thật, đến từ 2.997 khách mua từ 2 đơn trở lên; trong đó 847 cặp đơn cách nhau ≤ 10 phút là đơn tách giỏ. Cả 789 `review_id` dùng chung đều cùng một khách. Đếm khách bằng `customer_unique_id`; M2 gộp đơn thật theo ngưỡng ≤ 24 giờ (mục 2.7).
- **775 đơn không có dòng hàng** (603 unavailable, 164 canceled): loại khỏi doanh thu.
- **Thanh toán lệch tiền hàng:** 249 đơn lệch > 1 BRL; nhóm trả nhiều hơn 98,7% là trả góp (lãi trả góp). 17 đơn trả ít hơn chưa rõ. 80 đơn không có lượt thanh toán số 1.
- **Bình luận thiếu nhiều** (tiêu đề 88%, nội dung 59%): ô tiêu đề có từ 05/2018. Không so tỷ lệ có bình luận giữa hai giai đoạn.
- **Phí ship tăng theo thời gian** (PSI 0,38): phí mỗi kg tăng 17% trong khi hàng nhẹ đi.
- **Mã ZIP có số 0 đứng đầu** (24% khách, 33% người bán): giữ chuỗi 5 ký tự, không ép sang số.
- **Chỉ có sản phẩm và người bán đã bán:** mọi sản phẩm và người bán đều có ít nhất 1 đơn. M4 phải từ chối câu hỏi "sản phẩm/người bán nào chưa bán"; ghi vào hạn chế ở M5.

### 2.3 Khung thời gian

- Dùng được **01/2017 – 08/2018**. 2016 rất thưa (11/2016 không có đơn). 09–10/2018 chỉ 20 đơn, không có đơn delivered: dữ liệu bị cắt.
- Ngày đông đơn nhất là Black Friday 24/11/2017 (1.176 đơn): khuyến mại, không coi là ngoại lai.

### 2.4 Kết quả kiểm chứng (notebook 02)

| Bất thường | Phát hiện trong sổ | Trước | Còn chưa giải thích |
|---|---|---|---|
| Giao vận chuyển trước lúc duyệt | EDA-TIM-02-002 | 1.359 | 166 (giao trước cả lúc mua) |
| Hạn giao năm 2020 | EDA-TIM-03-032 | 4 | 0 |
| Đánh giá trước ngày mua | EDA-OLI-03-020 | 64 | 24 |
| Thanh toán lệch tiền hàng | EDA-OLI-01-018 | 249 | 17 |
| Toạ độ ngoài Brazil | EDA-OLI-05-022 | 42 | 0 |
| Tên thành phố nhiều cách viết | EDA-DIS-03-005, -027, -028 | 8.554 ZIP | 550 ZIP |

Quy tắc làm sạch tương ứng ở [`cleaning_rules.csv`](../eda/results/cleaning_rules.csv) (có cột `issue_id`), là đầu vào cho Silver.

### 2.5 Hạn chế

- Ngoại lai IQR và drift chỉ là tín hiệu; 41 phát hiện "cần xác nhận" đều ở P2.
- Phát hiện tên gần trùng không bắt được lỗi gõ (ví dụ `sao pualo`).
- Tiền đang tính bằng `double`, đã làm tròn xu khi so, chưa chuyển decimal.

### 2.6 Quyết định đã chốt

| Quyết định | Chốt | Ghi chú |
|---|---|---|
| Mức ưu tiên của đặc thù tự nhiên | Tối đa **P1** | Vẫn gắn cờ ở Silver; chỉ lỗi thật mới là P0 |
| Doanh thu (GMV) | Tổng `order_items.price`, **không gồm phí ship** | Phí ship phân tích riêng; `payment_value` chỉ dùng cho phân tích thanh toán |
| `avg_review_score` (Long #5) | #12 chỉ tính đơn giao hợp lệ; #13 `last_review_score` tính mọi đơn; mỗi đơn lấy đánh giá trả lời muộn nhất đến 31/08/2018 | Họp 23/12, điểm 10 |


### 2.7 Cập nhật sau họp 23/12

Cách xử lý ở mục 2.1–2.2 là đề xuất của M1. Họp 23/12 chốt cách xử lý chính thức cho Silver và Gold như sau (chi tiết và người làm: [`docs/m2/plan_m2.md`](../m2/plan_m2.md), mục 1).

| Vấn đề M1 | Quyết định | Cờ hoặc cột |
|---|---|---|
| Thứ tự thời gian | 250 đơn sai thứ tự thật: loại khỏi chỉ số thời gian. 1.132 đơn chỉ ghi trễ ngày duyệt (1.359 trừ 227 đơn thuộc nhóm 250): vẫn tính. 30 đơn trạng thái lệch ngày (có 14 đơn delivered thiếu ngày duyệt): cờ riêng | `has_timestamp_anomaly`, `is_approval_logged_late`, `has_status_date_conflict` |
| Tên thành phố nhiều cách viết | Giữ tên gốc từng dòng, thêm cột chuẩn hoá để gom nhóm | `city`, `city_norm` |
| 64 đánh giá trước ngày mua | Giữ ở Silver, gắn cờ; không dùng khi tính điểm đánh giá | `has_review_before_purchase` |
| 610 sản phẩm thiếu danh mục (1,3% doanh thu) | Không xoá; null ở Silver, hiển thị `'unknown'` ở Gold | `is_category_missing` |
| Tiền trả lệch tiền hàng (> 1 BRL) | 232 đơn trả dư do trả góp: bình thường. 17 đơn trả thiếu chưa rõ lý do: gắn cờ | `is_installment_interest_overpay`, `has_payment_mismatch` |
| Ngày mốc và leak | Đơn chỉ tính là đã giao khi ngày giao ≤ `as_of_date` (59 đơn mua trước mốc nhưng giao sau mốc) | `as_of_date = 2018-08-31` |

Nguyên tắc chung (4 mức): chỉ xoá dòng trùng y hệt; giá trị sai không cứu được thì để null và gắn cờ; bất thường có thể là thật thì giữ và gắn cờ; loại khỏi phép tính ở Gold hoặc trong truy vấn.

## 3. Trả lời câu hỏi tự kiểm tra

Notebook 01 mục 08 in lại các câu trả lời này từ dữ liệu.

- **Một dòng `orders` là gì? `order_items`?** Một đơn hàng; một món trong đơn (mua 2 cái cùng sản phẩm là 2 dòng).
- **Cột nào null cao nhất, có quan trọng không?** `review_comment_title` (88%). Không quan trọng cho doanh thu, nhưng phải biết nó thiếu do form trước 05/2018, nếu không sẽ kết luận sai về hành vi bình luận.
- **Có khách trong `orders` mà không có trong `customers` không?** Không (0 dòng mồ côi).

## 4. Ghi nhận nhận xét review PR #6

| Người góp ý | Nhận xét | Đã xử lý |
|---|---|---|
| Long | Hỗ trợ `_corrupt_record`; báo nhầm "không có khoá" ở `order_items`; bảng 2017/2018 nhân dòng | Long sửa trong `32e21b1` |
| Long | Ghi `by_priority_final` vào `manifest.json`; bỏ đường dẫn cá nhân trong `setup_wsl.sh` | Long sửa trong `29736b6` |
| Ngọc, Diệp | P0 lẫn đặc thù tự nhiên | Đặc thù tự nhiên tối đa P1 (đã chốt) |
| Ngọc, Diệp | Sổ chưa cập nhật theo notebook 02 | Notebook 02 ghi `verdict_final`, `priority_final`, `n2_conclusion`; `cleaning_rules.csv` có `issue_id` |
| Ngọc, Diệp | 473 + 12 đơn hẹn giao trước ngày giao vận chuyển/lúc duyệt bị xếp là lỗi | Thứ tự ngày chỉ kiểm theo quy trình khai báo (`TIME_FLOW`) |
| Diệp | Giao trễ tính hai cách; tiền chưa làm tròn | `datediff(delivered, estimated) > 0` ở mọi chỗ; làm tròn xu: 380 → 303 |
| Ngọc, Diệp | Đánh giá trước lúc mua phải so theo ngày | 74 → 64 |
| Ngọc | Cột `action` trống; thiếu báo cáo văn bản; GMV | Mọi phát hiện có cách xử lý; báo cáo này; GMV chỉ `price` |
| Diệp | Thêm `m1_issues.md` theo khung, có cột ảnh hưởng | Cột `impact` trong `issues.csv`; `m1_issues.md` sinh bằng `scripts/build_m1_issues.py`: chỉ ghi vấn đề P0/P1 và vấn đề đã xác nhận (25), phần còn lại ở `issues.csv` |
| Diệp | Sắp notebook 01 theo bước 1.1–1.6, mỗi mục có "Nhận xét", thêm mục 8 | Đổi tên mục theo bước; "Nhận xét" in từ code; thêm mục 08. Không đổi chỗ ô (xem mục 0) |
| Long #1 | 80 đơn không có `payment_sequential = 1` | EDA-OLI-07: lấy lượt đầu bằng `ROW_NUMBER()` |
| Long #2 | Không có sản phẩm/người bán chưa bán | EDA-REL-02 `catalog_only_sold`: căn cứ cho M4 từ chối, hạn chế M5 |
| Long #3 | Lỗi chính tả tên cột, danh mục | EDA-OLI-08 (lỗi thật, P1): đổi tên ở Silver. Không có `home_confort_2` trong dữ liệu |
| Long #4 | Đánh giá trước khi nhận hàng | EDA-OLI-03 so theo ngày: 5.126 (8.319 nếu so timestamp); cờ `is_reviewed_before_delivery` |
| Long #6 | ZIP mất số 0 đầu | EDA-TYP-01 `leading_zero_code` (tổng quát, mọi cột mã): giữ chuỗi 5 ký tự |
| Long #5 | `avg_review_score` tính trên đơn nào | Ghi nhận 2.863 đánh giá của đơn chưa giao (EDA-OLI-03); **chốt ở M2** |
| Long #7 | Tỷ lệ phí ship/giá, tương quan với cân nặng | **Chuyển M2** (đặc trưng), M3 (ngưỡng ngoại lai) |
| Quốc (họp 22/12) | Xác nhận 8 vấn đề P1 còn "chưa" | Xác nhận cả 8; "một đơn nhiều đánh giá" đổi từ lỗi thật sang đặc thù tự nhiên (P1); gộp "tháng thưa" với "tháng cuối chưa giao" |
