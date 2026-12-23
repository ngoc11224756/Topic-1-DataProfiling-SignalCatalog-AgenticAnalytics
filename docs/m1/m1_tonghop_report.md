# Báo cáo M1: Đánh giá dữ liệu Olist

| | |
|---|---|
| **Dự án** | Chủ đề 1: Data Profiling → Signal Catalog → Agentic Analytics |
| **Giai đoạn** | M1: Hiểu dữ liệu |
| **Nhóm** | Phạm Thị Hồng Ngọc, Hoàng Minh Diệp, Trần Thanh Long, Nguyễn Văn Quốc |
| **Cập nhật** | 23/12/2026 (theo quyết định họp nhóm 23/12) |
| **Nguồn số liệu** | [`notebooks/01_m1_eda.ipynb`](../../notebooks/01_m1_eda.ipynb), [`notebooks/02_m1_eda_checks.ipynb`](../../notebooks/02_m1_eda_checks.ipynb), bảng kết quả ở [`docs/eda/results/`](../eda/results/) và schema `dq` trong PostgreSQL |

## Tóm tắt

Bộ dữ liệu Olist (9 bảng, khoảng 1,55 triệu dòng, đơn hàng từ 09/2016 đến 10/2018) **đủ tốt để làm Signal Catalog ở M2**, với ba điều kiện:

1. **Chỉ dùng giai đoạn 01/2017 – 08/2018.** Hai đầu dữ liệu quá thưa hoặc bị cắt. Ngày mốc tính tín hiệu là `as_of_date = 2018-08-31`.
2. **Gộp bảng con về mức đơn trước khi nối.** Nối thẳng `order_items` với `order_payments` làm tiền hàng tăng 4,6%. Đây là lỗi dễ mắc nhất và ảnh hưởng trực tiếp đến doanh thu.
3. **Bỏ 261.831 dòng trùng hoàn toàn trong `geolocation`** (26% bảng) và gộp một toạ độ cho mỗi mã ZIP.

Quét tự động ghi nhận **91 phát hiện**. Sau khi kiểm chứng: **2 P0, 34 P1, 55 P2**. Phần lớn bất thường là đặc điểm thật của nghiệp vụ, không phải lỗi. Ví dụ: ngày duyệt được ghi trễ, khảo sát gửi theo ngày hẹn giao, tiền trả dư do lãi trả góp. Các trường hợp này được giữ lại và gắn cờ. Lỗi thật chiếm dưới 0,3% số đơn.

Phát hiện nghiệp vụ đáng chú ý nhất: **giao trễ kéo điểm đánh giá xuống rõ rệt**. Đơn giao sớm hơn ngày hẹn được trung bình 4,29 sao; đơn trễ hơn 7 ngày chỉ còn 1,70 sao, và 79% trong số đó bị 1–2 sao. Tỷ lệ giao trễ (tháng 1–8) tăng từ 3,50% năm 2017 lên 7,73% năm 2018. Đây là ứng viên tín hiệu mạnh cho M2.

## 1. Phạm vi và phương pháp

### 1.1 Dữ liệu

Bộ Olist Brazilian E-Commerce (Kaggle), nạp nguyên dạng chuỗi vào tầng Bronze (`bronze_ingest.py`, phiên bản `kaggle_v1`). M1 đọc trực tiếp Bronze, chưa qua làm sạch, để thấy đúng tình trạng gốc.

| Bảng | Số dòng | Một dòng là |
|---|---:|---|
| orders | 99.441 | một đơn hàng |
| order_items | 112.650 | một món trong đơn |
| order_payments | 103.886 | một lượt thanh toán |
| order_reviews | 99.224 | một đánh giá của một đơn |
| customers | 99.441 | một mã khách theo đơn |
| products | 32.951 | một sản phẩm |
| sellers | 3.095 | một người bán |
| geolocation | 1.000.163 | một toạ độ của một mã ZIP (không có khoá) |
| product_category_name_translation | 71 | một danh mục |

Ý nghĩa từng cột ở [Phụ lục A](#phụ-lục-a-từ-điển-dữ-liệu).

### 1.2 Cách làm

Hai bước, mỗi bước một notebook:

1. **Quét tự động** (notebook 01). Kiểm tra theo 5 tiêu chí chất lượng: đầy đủ, hợp lệ, duy nhất, nhất quán, ổn định theo thời gian. Các kiểm tra chạy tổng quát theo kiểu cột nên dùng được cho dữ liệu khác. Chỉ phần quy tắc nghiệp vụ (mục 05.4) là riêng cho Olist. Mỗi phát hiện được xếp nhận định ban đầu và mức ưu tiên.
2. **Kiểm chứng** (notebook 02). Với mỗi bất thường lớn, đặt giả thuyết nghiệp vụ và truy vấn lại để xác nhận. Kết quả ghi vào cột `verdict_final`, `priority_final`.

Mọi con số trong notebook và báo cáo đều sinh từ code, không ghi tay, nên vẫn đúng khi thay bộ dữ liệu.

### 1.3 Cách xếp mức

| Mức | Tiêu chí |
|---|---|
| **P0** | Lỗi thật, độ nặng cao hoặc ảnh hưởng ≥ 1% số dòng. Phải xử lý trước khi dùng. |
| **P1** | Lỗi thật mức trung bình, hoặc đặc thù nghiệp vụ cần gắn cờ. Đặc thù tự nhiên tối đa P1. |
| **P2** | Ghi nhận (ngoại lai, giá trị hiếm, thiếu nhẹ), đã có cách xử lý mặc định. |

### 1.4 Đầu ra và cách chạy lại

| Đầu ra | Vị trí |
|---|---|
| Notebook profiling (có kết quả và nhận xét) | `notebooks/01_m1_eda.ipynb`, `notebooks/02_m1_eda_checks.ipynb` |
| Bảng kết quả (91 phát hiện, quy tắc làm sạch, drift, …) | `docs/eda/results/*.csv` |
| Bảng profiling trong DB | 10 bảng `dq.eda_*` trong PostgreSQL (ví dụ `dq.eda_issues`, `dq.eda_cleaning_rules`), tài khoản `agent_reader` đọc được |
| Sổ vấn đề (25 vấn đề chính) | [`docs/m1/m1_issues.md`](m1_issues.md) |

Chạy lại toàn bộ: `python -m src.pipeline.profiling --execute` (chạy lại 2 notebook rồi nạp vào schema `dq`). Hướng dẫn đầy đủ ở README, mục 5.

## 2. Tổng quan dữ liệu

### 2.1 Cấu trúc và khoá

- `orders` là bảng trung tâm. `customer_id` là mã khách **riêng của từng đơn** (quan hệ 1:1). Khách thật là `customer_unique_id`: 96.096 khách.
- `order_items`, `order_payments`, `order_reviews` đều có nhiều dòng cho một đơn. **Phải gộp về mức đơn trước khi nối với nhau.**
- `order_reviews`: `review_id` đứng riêng không duy nhất. Khoá đúng là `(review_id, order_id)`.
- `geolocation` không có khoá; một ZIP có trung vị 29 dòng.
- Toàn vẹn tham chiếu tốt: không có đơn nào trỏ tới khách không tồn tại. 13 sản phẩm thuộc 2 danh mục thiếu bản dịch; 278 ZIP khách và 7 ZIP người bán không có trong `geolocation`.

### 2.2 Khung thời gian

![Số đơn theo tháng](../eda/results/figures/EDA-TIM-01_monthly.png)

- Giai đoạn dùng được: **01/2017 – 08/2018**.
- 2016 rất thưa (11/2016 không có đơn). 09–10/2018 chỉ có 20 đơn, không đơn nào đã giao: dữ liệu bị cắt.
- Ngày đông đơn nhất là Black Friday 24/11/2017 (1.176 đơn). Đây là đợt khuyến mại, không coi là ngoại lai.

## 3. Chất lượng dữ liệu theo 5 tiêu chí

### 3.1 Đầy đủ

![Các cột thiếu nhiều nhất](../eda/results/figures/EDA-NUL-01_null_top.png)

- Thiếu nhiều nhất là bình luận đánh giá: tiêu đề 88%, nội dung 59%. Ô tiêu đề chỉ có trên form từ 05/2018, nên tỷ lệ thiếu theo kỳ giảm 100% → 100% → 91% → 62%. **Không so tỷ lệ có bình luận giữa hai giai đoạn.**
- Các ngày giao hàng thiếu 1,8–3,0%, đúng ở đơn chưa giao hoặc bị huỷ.
- 610 sản phẩm (1,85%) thiếu danh mục và 3 thuộc tính mô tả cùng lúc, chiếm khoảng 1,3% doanh thu.
- Số thiếu đã tính cả ô "thiếu ẩn" (`NA`, `-`, chuỗi rỗng).

### 3.2 Hợp lệ

- Mã ZIP có số 0 đứng đầu ở 24% khách và 33% người bán. Phải giữ dạng chuỗi 5 ký tự, không ép sang số.
- 4 dòng `shipping_limit_date` năm 2020 (nhập sai); 4 sản phẩm nặng 0 g; 42 toạ độ ngoài Brazil (11 điểm là đảo Fernando de Noronha, 31 điểm geocode sai).
- Lỗi chính tả trong tên: cột `product_name_lenght`, `product_description_lenght` và 4 tên danh mục tiếng Anh.
- Không có giá ≤ 0.

### 3.3 Duy nhất

- `geolocation`: 261.831 dòng trùng hoàn toàn (26%). **P0.**
- Tên thành phố có nhiều cách viết (khác dấu, hoa thường). Sau chuẩn hoá, số ZIP mang nhiều tên giảm từ 8.554 còn 550.
- 547 đơn có nhiều đánh giá: phần lớn do đơn tách giỏ dùng chung đánh giá, phần còn lại là khách đánh giá lại.

### 3.4 Nhất quán

- **Thứ tự quy trình.** 250 đơn sai thứ tự thật: 166 giao vận chuyển trước lúc mua, 61 khách nhận trước lúc duyệt, 23 khách nhận trước khi giao vận chuyển.
- **Ngày duyệt ghi trễ.** 1.359 đơn giao vận chuyển trước lúc duyệt. 66% lệch dưới 24 giờ: ngày duyệt được ghi muộn, không phải lỗi quy trình. Trong đó 227 đơn trùng với nhóm 250 ở trên.
- **Trạng thái mâu thuẫn ngày:** 30 đơn (ví dụ 14 đơn delivered thiếu ngày duyệt, 6 đơn canceled có ngày nhận).
- **Đánh giá.** 64 đánh giá tạo trước ngày mua. 5.126 đánh giá (5,2% đơn delivered) tạo trước ngày nhận hàng, do khảo sát gửi theo ngày hẹn giao.
- **Thanh toán lệch tiền hàng** quá 1 BRL ở 249 đơn: 232 đơn trả dư (98,7% là trả góp, do lãi) và 17 đơn trả thiếu chưa rõ lý do.
- 775 đơn không có dòng hàng (chủ yếu unavailable, canceled).

### 3.5 Ổn định theo thời gian

Chia mỗi bảng thành 4 kỳ có số dòng bằng nhau, so phân phối từng kỳ với kỳ 1 bằng PSI (cột số) và TVD (cột phân loại).

- Phí ship tăng rõ (PSI 0,38): phí mỗi kg tăng 17% trong khi hàng nhẹ đi.
- Tỷ lệ thiếu tiêu đề bình luận đổi mạnh do thay form (mục 3.1).
- Các cột còn lại ổn định.

## 4. Kiểm chứng giả thuyết

Notebook 02 kiểm chứng 6 nhóm bất thường lớn nhất. Cột "Còn lại" là số dòng vẫn chưa giải thích được sau khi kiểm chứng.

| Bất thường | Ban đầu | Giải thích | Còn lại |
|---|---:|---|---:|
| Giao vận chuyển trước lúc duyệt | 1.359 | Ngày duyệt ghi trễ | 166 (giao trước cả lúc mua) |
| Hạn giao năm 2020 | 4 | Nhập sai năm | 0 |
| Đánh giá trước ngày mua | 64 | 40 dùng chung `review_id` với đơn khác của cùng khách | 24 |
| Thanh toán lệch tiền hàng | 249 | Lãi trả góp | 17 |
| Toạ độ ngoài Brazil | 42 | 11 đảo thật, 31 geocode sai | 0 |
| Tên thành phố nhiều cách viết | 8.554 ZIP | Khác dấu, hoa thường | 550 ZIP |

Quy tắc làm sạch tương ứng nằm trong [`cleaning_rules.csv`](../eda/results/cleaning_rules.csv), mỗi quy tắc gắn với mã vấn đề (`issue_id`). Đây là đầu vào cho tầng Silver.

## 5. Vấn đề và cách xử lý

### 5.1 Nguyên tắc xử lý

Nhóm thống nhất 4 mức, áp dụng cho mọi vấn đề:

1. **Chỉ xoá dòng trùng y hệt.**
2. **Giá trị sai không cứu được:** để null và gắn cờ.
3. **Bất thường có thể là thật:** giữ nguyên và gắn cờ.
4. **Loại khỏi phép tính** ở tầng Gold hoặc trong truy vấn, không loại ở Silver.

### 5.2 Bảng xử lý

Cách xử lý cuối cùng, đã chốt ở họp nhóm 23/12. Chi tiết và người thực hiện ở [`docs/m2/plan_m2.md`](../m2/plan_m2.md).

| Vấn đề | Quy mô | Mức | Cách xử lý | Cờ hoặc cột |
|---|---|---|---|---|
| Nối bảng con làm nhân dòng | +4,6% tiền hàng | **P0** | Gộp về mức đơn trước khi nối | – |
| `geolocation` trùng hoàn toàn | 261.831 dòng | **P0** | Xoá dòng trùng; một toạ độ trung vị mỗi ZIP | – |
| Sai thứ tự quy trình | 250 đơn | P1 | Giữ; loại khỏi chỉ số thời gian | `has_timestamp_anomaly` |
| Ngày duyệt ghi trễ | 1.132 đơn (1.359 trừ 227 đã thuộc nhóm trên) | P1 | Giữ và vẫn tính; thời gian xử lý tính từ lúc mua | `is_approval_logged_late` |
| Trạng thái mâu thuẫn ngày | 30 đơn | P1 | Giữ, gắn cờ | `has_status_date_conflict` |
| Đánh giá trước ngày mua | 64 đánh giá | P1 | Giữ; không dùng khi tính điểm | `has_review_before_purchase` |
| Đánh giá trước ngày nhận | 5.126 đánh giá | P2 | Giữ, gắn cờ | `is_reviewed_before_delivery` |
| Một đơn nhiều đánh giá | 547 đơn | P1 | Khoá `(review_id, order_id)`; điểm của đơn lấy đánh giá trả lời muộn nhất | `has_multiple_reviews` |
| Điểm đánh giá trung bình | 2.863 đánh giá của đơn chưa giao/huỷ | – | `avg_review_score` chỉ tính đơn giao hợp lệ; `last_review_score` tính mọi đơn; chỉ lấy đánh giá đến 31/08/2018 | – |
| Sản phẩm thiếu danh mục | 610 sản phẩm, 1,3% doanh thu | P1 | Không xoá; null ở Silver, hiển thị `'unknown'` ở Gold | `is_category_missing` |
| Danh mục thiếu bản dịch | 13 sản phẩm | P1 | Bù bản dịch; dùng LEFT JOIN | – |
| Thanh toán lệch tiền hàng | 232 trả dư, 17 trả thiếu | P1 | Trả dư do trả góp là bình thường; trả thiếu gắn cờ | `is_installment_interest_overpay`, `has_payment_mismatch` |
| Tên thành phố nhiều cách viết | 8.554 ZIP | P1 | Giữ tên gốc, thêm cột chuẩn hoá để gom nhóm | `city`, `city_norm` |
| Lỗi chính tả tên cột, danh mục | 2 cột, 4 danh mục | P1 | Đổi sang tên đúng ở Silver (`*_length`) | – |
| Hạn giao năm 2020 | 4 dòng | P1 | Đặt null, gắn cờ | – |
| Sản phẩm nặng 0 g | 4 sản phẩm | P1 | Đặt null | – |
| Toạ độ ngoài Brazil | 42 điểm | P1 | Giữ 11 điểm đảo; 31 điểm sai đặt null | – |
| Mã ZIP mất số 0 đầu | 24–33% dòng | P2 | Giữ chuỗi 5 ký tự | – |
| Lượt thanh toán đầu | 80 đơn không có lượt số 1 | P2 | Lấy lượt đầu bằng `ROW_NUMBER()`, không lọc `= 1` | – |
| Đơn không có dòng hàng | 775 đơn | P1 | Loại khỏi doanh thu | – |
| Leak theo ngày mốc | 59 đơn mua trước mốc, giao sau mốc | – | Đơn chỉ tính là đã giao khi ngày giao ≤ `as_of_date` | `as_of_date = 2018-08-31` |

Danh sách đầy đủ 25 vấn đề (mô tả, số dòng, ảnh hưởng, người xác nhận) ở [`m1_issues.md`](m1_issues.md). Toàn bộ 91 phát hiện ở [`issues.csv`](../eda/results/issues.csv).

## 6. Phát hiện nghiệp vụ

### 6.1 Giao trễ và điểm đánh giá

Đơn đã giao, điểm đánh giá lấy theo đánh giá mới nhất của mỗi đơn, độ trễ tính theo ngày so với ngày hẹn.

| Thời điểm giao so với ngày hẹn | Số đơn | Điểm trung bình | Tỷ lệ 1–2 sao |
|---|---:|---:|---:|
| Sớm hơn | 88.163 | 4,29 | 9,2% |
| Đúng ngày | 1.280 | 4,03 | 12,4% |
| Trễ 1–3 ngày | 1.852 | 3,29 | 32,1% |
| Trễ 4–7 ngày | 1.748 | 2,10 | 67,7% |
| Trễ hơn 7 ngày | 2.781 | 1,70 | 79,3% |

Điểm giảm đều theo độ trễ. Chỉ cần trễ 1–3 ngày, tỷ lệ đánh giá xấu đã gấp 3,5 lần đơn giao sớm. Đây là căn cứ cho các tín hiệu về giao hàng ở M2 và cho mô hình dự đoán ở M3.

### 6.2 Xu hướng giao trễ

- Tỷ lệ giao trễ chung: 6,8% đơn đã giao.
- So cùng tháng 1–8: **3,50% năm 2017, 7,73% năm 2018**, tức tăng hơn gấp đôi.
- Các tháng trễ cao bất thường: 11/2017 (sau Black Friday), 02/2018, 03/2018.

![Vận hành theo tháng](../eda/results/figures/EDA-OLI-06_monthly_ops.png)

### 6.3 Khách hàng

- 96.096 khách thật, nhưng chỉ khoảng 3% mua từ 2 đơn trở lên. Với ngưỡng gộp đơn thật ≤ 24 giờ (chốt ở M2), còn 1.991 khách mua lại (2,13%).
- Hệ quả: tín hiệu dựa trên lịch sử mua lặp sẽ rất thưa. Churn cần định nghĩa cẩn thận ở M2.

### 6.4 Phí ship

Phí ship tăng theo thời gian trong khi hàng nhẹ đi (phí mỗi kg +17%). Tỷ lệ phí ship trên giá và tương quan với cân nặng sẽ được xem xét làm tín hiệu ở M2.

## 7. Hạn chế

- Ngoại lai (IQR) và drift chỉ là tín hiệu thống kê. 41 phát hiện "cần xác nhận" đều ở P2 và sẽ thành ngưỡng của bộ kiểm tra chất lượng ở M3.
- Phát hiện tên gần trùng chỉ bắt khác dấu và hoa thường, không bắt lỗi gõ (ví dụ `sao pualo`).
- Tiền đang tính bằng `double` (đã làm tròn xu khi so sánh), chưa chuyển sang decimal.
- Dữ liệu chỉ gồm sản phẩm và người bán đã có đơn. Chatbot ở M4 phải từ chối câu hỏi "sản phẩm hoặc người bán nào chưa bán được".
- Ngưỡng TVD đang dùng chung với ngưỡng PSI, chưa hiệu chỉnh riêng.

## 8. Bàn giao sang M2

| Hạng mục | Người nhận | Đầu vào từ M1 |
|---|---|---|
| Tầng Silver theo quy tắc làm sạch | Long | `cleaning_rules.csv`, bảng xử lý mục 5.2 |
| Định nghĩa tín hiệu và Feature Card | Ngọc, Diệp, Quốc | Phát hiện mục 3 và 6; ngày mốc `as_of_date = 2018-08-31` |
| Ngưỡng của bộ kiểm tra chất lượng (M3) | Cả nhóm | 41 phát hiện P2 "cần xác nhận" trong `dq.eda_issues` |

Kế hoạch chi tiết và thứ tự phụ thuộc ở [`docs/m2/plan_m2.md`](../m2/plan_m2.md).

---

## Phụ lục A. Từ điển dữ liệu

Khoá được in **đậm**. Kiểu là kiểu notebook 01 suy luận từ chuỗi thô; mã và ZIP luôn giữ dạng chuỗi (ZIP có số 0 đứng đầu). Tiền tính bằng BRL. `% null` gồm cả ô thiếu ẩn (`NA`, `-`, rỗng).

### orders · 99.441 dòng · một dòng là một đơn hàng

| Cột | Kiểu | Ý nghĩa | % null | Lưu ý |
|---|---|---|---|---|
| **order_id** | string | Mã đơn | 0 | |
| customer_id | string | Mã khách **riêng của đơn này**, nối sang `customers` | 0 | Quan hệ 1:1 với đơn; không dùng để đếm khách |
| order_status | string | delivered, shipped, canceled, unavailable, invoiced, processing, created, approved | 0 | 97% là delivered |
| order_purchase_timestamp | timestamp | Lúc đặt hàng | 0 | 2016-09-04 → 2018-10-17; dùng được 01/2017–08/2018 |
| order_approved_at | timestamp | Lúc thanh toán được duyệt | 0,16 | Có lúc ghi trễ sau khi đã giao vận chuyển (xem mục 3.4) |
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

### Chỉ số dẫn xuất

| Tên | Định nghĩa |
|---|---|
| gmv | Tổng `price` các món của đơn, **không gồm phí ship** (nhóm đã chốt) |
| delivery_days | Số ngày từ lúc đặt đến lúc khách nhận |
| delay_days | Ngày nhận trừ ngày dự kiến (theo ngày); dương là trễ |
| is_late | 1 nếu `delay_days` > 0 |

## Phụ lục B. Đối chiếu yêu cầu M1

| Yêu cầu | Đáp ứng ở |
|---|---|
| 1.1 Tổng quan dữ liệu, ý nghĩa cột | Notebook 01 mục 01; mục 1.1 và Phụ lục A |
| 1.2 Grain, khoá, bẫy nối bảng | Notebook 01 mục 02, 05.1; mục 2.1 |
| 1.3 Thiếu dữ liệu và mức quan trọng | Notebook 01 mục 03, 05.3; mục 3.1 |
| 1.4 Phân phối, ngoại lai | Notebook 01 mục 04; mục 3.2, 7 |
| 1.5 Bất thường (thứ tự ngày, quy tắc nghiệp vụ, độ phủ, drift) | Notebook 01 mục 05, notebook 02; mục 3.4, 3.5, 4 |
| 1.6 Danh sách vấn đề: mô tả, mức độ, ảnh hưởng | `m1_issues.md`, `issues.csv`; mục 5 |
| Câu hỏi tự kiểm tra | Notebook 01 mục 08; Phụ lục C |
| Bảng profiling trong DB, sinh từ pipeline | `python -m src.pipeline.profiling`, schema `dq`; mục 1.4 |

## Phụ lục C. Câu hỏi tự kiểm tra

- **Một dòng `orders` là gì? `order_items` là gì?** Một đơn hàng; một món trong đơn (mua 2 cái cùng sản phẩm là 2 dòng).
- **Cột nào thiếu nhiều nhất, có quan trọng không?** `review_comment_title` (88%). Không ảnh hưởng doanh thu, nhưng phải biết nó thiếu do form trước 05/2018 chưa có ô này; nếu không sẽ kết luận sai về hành vi bình luận.
- **Có khách trong `orders` mà không có trong `customers` không?** Không (0 dòng mồ côi).

Lịch sử góp ý review và cách xử lý: [`review_log.md`](review_log.md).
