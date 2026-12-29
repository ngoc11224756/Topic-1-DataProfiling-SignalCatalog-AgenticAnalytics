# M2 Signal Catalog 15 Signal Và Phân Công

> Nguồn: Google Doc "M2 Signal Catalog 20 signal và phân công" (bản 23/12, sau họp). Bản Google Doc là bản làm việc; file này là bản chốt để tra cứu trong repo.
>
> **Cập nhật 29/12/2026:** đổi từ 20 signal cấp khách sang 15 signal thuộc 4 profiling. Mục 2–12 đã viết theo bộ mới. Định nghĩa trong file này, [signal_catalog.md](signal_catalog.md), `src/pipeline/gold_signals.py` và notebook 03 là một.

M2 bắt đầu từ 23/12 và chốt lại ngày 29/12 với 15 signal thuộc 4 profiling: khách hàng, đơn hàng, sản phẩm, người bán. Mục 1 lưu nguyên biên bản chốt 14 điểm của buổi họp ngày 23/12 để truy vết.

## 1. Cần chốt trong buổi họp

> Bảng này là biên bản họp 23/12. Trừ điểm 13, số `#` ở các điểm còn lại là số của **bộ 20 signal cũ**; xem bảng đối chiếu cũ – mới ở mục 11.

| # | Điểm cần chốt | Đề xuất | Ảnh hưởng tới | Kết quả họp |
|---|---|---|---|---|
| 1 | Cờ thời gian | Tách 2 cờ: is_approval_logged_late cho 1.359 đơn ghi trễ ngày duyệt (vẫn tính), has_timestamp_anomaly cho 250 đơn sai thứ tự thật (loại khỏi chỉ số thời gian) | Long, Diệp (#14, #15) | **Chốt:** tách 2 cờ, không chồng nhau.<br>- has_timestamp_anomaly: 250 đơn sai thứ tự thời gian thật; loại khỏi #14, #15.<br>- is_approval_logged_late: 1.132 đơn chỉ ghi trễ ngày duyệt (1.359 trừ 227 đơn đã thuộc nhóm 250); vẫn tính mọi chỉ số.<br>- 14 đơn delivered thiếu ngày duyệt: không đưa vào has_timestamp_anomaly, vì #14, #15 tính từ lúc mua nên không bị ảnh hưởng. Gom cùng các lỗi trạng thái và ngày vào cờ riêng has_status_date_conflict (30 đơn).<br>Làm: Long (Silver). |
| 2 | Tên thành phố | Giữ tên gốc (mỗi ZIP lấy cách viết phổ biến nhất) + cột city_norm bỏ dấu chỉ để gom nhóm | Long, M4 (agent khớp “São Paulo”) | **Chốt:** 2 cột.<br>- city: giữ nguyên tên gốc từng dòng, không thay bằng cách viết phổ biến nhất.<br>- city_norm: bỏ dấu, chữ thường, bỏ ký tự lạ và khoảng trắng; chỉ dùng để gom nhóm và để agent M4 khớp tên ("São Paulo" và "sao paulo" cùng ra saopaulo).<br>Làm: Long (Silver). |
| 3 | Đánh giá trước ngày mua | Giữ 40 dòng của đơn tách giỏ; chỉ gắn cờ 24 dòng chưa rõ nguyên nhân | Long, Diệp (#12) | **Chốt:** giữ cả 64 dòng ở Silver, gắn cờ has_review_before_purchase, không xoá. Đây là bất thường có thể là thật nên giữ + cờ; xoá sẽ mất dấu vết cho DQ check ở M3.<br>- #12, #13 không dùng 64 dòng này, nên chỉ số không bị ảnh hưởng dù giữ lại.<br>- Không gọi là đơn tách giỏ: 40 dòng dùng chung review_id thuộc các đơn cách nhau ít nhất 3 ngày.<br>Làm: Long (Silver), Diệp (#12, #13). |
| 4 | 610 sản phẩm thiếu danh mục | Null ở Silver; hiển thị 'unknown' ở Gold | Long, Quốc (#17, #18) | **Chốt:** không xoá. 610 sản phẩm nằm trong 1.603 dòng hàng, 1.451 đơn, khoảng 1,3% doanh thu; tên, mô tả, ảnh cũng thiếu nên không khôi phục được.<br>- Silver: giữ null + cờ is_category_missing.<br>- Gold và truy vấn: COALESCE(category, 'unknown') để doanh thu theo danh mục vẫn cộng đủ 100%.<br>- #17, #18 bỏ 'unknown' khi tính.<br>- Agent M4: data dictionary ghi 'unknown' = thiếu danh mục trong dữ liệu gốc; khi trả lời theo danh mục, agent nêu tỷ lệ 'unknown' thay vì đoán.<br>Làm: Long (Silver, Gold), Quốc (#17, #18). |
| 5 | Thanh toán lệch tiền hàng | Chỉ gắn cờ has_payment_mismatch cho 17 đơn trả ít hơn chưa rõ lý do; phần trả góp là bình thường | Long, Quốc (#20) | **Chốt:** 2 cờ ở Silver, ngưỡng lệch > 1 BRL.<br>- is_installment_interest_overpay: 232 đơn trả dư, 98,7% là trả góp; coi là bình thường, vẫn tính.<br>- has_payment_mismatch: 17 đơn trả thiếu chưa rõ lý do.<br>- GMV vẫn chỉ tính từ order_items.price; payment_value chỉ dùng cho phân tích thanh toán. Data dictionary ghi "lãi trả góp" là suy luận, dữ liệu không có cột lãi suất.<br>Làm: Long. |
| 6 | Thứ tự xử lý geolocation | Đặt null toạ độ sai trước, rồi bỏ trùng, rồi lấy trung vị mỗi ZIP | Long | **Chốt:** đặt null toạ độ sai (ngoài Brazil, trừ đảo Noronha), rồi bỏ dòng trùng, rồi lấy lat/lng trung vị mỗi ZIP.<br>Trạng thái: Long đã làm xong. |
| 7 | Nhóm cách xử lý giữ nguyên từ M1 | Gật cả nhóm (danh sách ở mục Silver và Gold) | Long làm ngay | **Chốt:** làm ngay, không chờ Gold. Toàn bộ danh sách "Giữ nguyên từ M1" ở mục 9 là việc của Silver (ép kiểu, bỏ trùng, null + cờ, sửa tên, cờ đánh giá), không phụ thuộc định nghĩa Gold.<br>Làm: Long, xong trong ngày 24/12. |
| 8 | Đơn thật (gộp đơn tách giỏ) | Hai đơn của cùng khách cách nhau ≤ 10 phút tính là 1 đơn; is_repeat_customer = có ≥ 2 đơn thật | Ngọc (#2, #3, #5) | **Chốt:** các đơn giao hợp lệ liên tiếp của cùng customer_unique_id cách nhau ≤ 24 giờ tính là 1 đơn thật (nâng từ 10 phút để gộp cả đơn tách giỏ lẫn đơn đặt bù trong ngày).<br>- Cột ở Gold: purchase_group_id (mã nhóm đơn thật), thay cho tên is_same_day_split vì 24 giờ có thể sang ngày khác.<br>- is_repeat_customer = có ≥ 2 đơn thật: khoảng 1.990 khách, 2,13% số khách có đơn giao (ngưỡng 10 phút sẽ là 2.105).<br>Làm: Ngọc (#2, #3, #5); Long dựng cột ở Gold. |
| 9 | Ngưỡng lifecycle_stage | Ngưỡng recency cho mới / đang hoạt động / có nguy cơ / đã rời (Ngọc đề xuất số) | Ngọc (#6) | **Chốt ngưỡng theo recency_days tại as_of_date = 2018-08-31:**<br>- new: 1 đơn thật và recency ≤ 30 ngày (6,4%)<br>- active: recency ≤ 90 ngày, trừ nhóm new (12,6%)<br>- at_risk: 91–180 ngày (20,4%)<br>- churned: > 180 ngày (57,8%)<br>- no_completed_order: chưa có đơn giao hợp lệ (2,8%)<br>Ngưỡng ghi trong Feature Card #6; agent phải nêu ngưỡng khi trả lời "khách nào đang rời bỏ".<br>Làm: Ngọc. |
| 10 | avg_review_score | Mỗi đơn lấy đánh giá mới nhất; chọn tính trên đơn delivered hay mọi đơn | Diệp (#12, #13) | **Chốt:**<br>- #12 avg_review_score: chỉ tính đơn giao hợp lệ.<br>- #13 last_review_score: tính mọi đơn, để không sót khách chấm 1–2 sao vì đơn huỷ hoặc chưa giao.<br>- Mỗi đơn lấy đánh giá có review_answer_timestamp muộn nhất; chỉ dùng đánh giá trả lời đến hết 31/08/2018; bỏ 64 dòng has_review_before_purchase.<br>- Khách chưa có đánh giá hợp lệ: null.<br>Làm: Diệp. |
| 11 | Ngày mốc | as_of_date = 2018-08-31 | Cả nhóm | **Chốt:** as_of_date = 2018-08-31.<br>Trả lời câu hỏi của Long: có ảnh hưởng nếu dựa vào order_status. 59 đơn mua trước mốc nhưng giao sau mốc; tại ngày mốc các đơn này chưa giao.<br>- Quy tắc: đơn chỉ tính là đã giao khi order_delivered_customer_date ≤ as_of_date, không dựa vào order_status; đánh giá chỉ tính khi review_answer_timestamp ≤ as_of_date.<br>- Silver vẫn giữ dữ liệu sau mốc, chỉ không dùng khi tính signal.<br>Làm: cả nhóm, ghi vào mục kiểm tra leak của mỗi Feature Card. |
| 12 | Mẫu Feature Card | Tên, định nghĩa, granularity, nguồn, SQL, giá trị khi chưa có đơn, dùng cho khách mới, kiểm tra leak, vấn đề M1 liên quan | Cả nhóm | **Chốt mẫu 9 mục:** tên, định nghĩa, granularity, nguồn (bảng.cột), SQL, giá trị khi chưa có đơn, dùng được cho khách mới không, kiểm tra leak, vấn đề M1 liên quan.<br>Làm: Quốc soạn mẫu; mỗi DS điền cho signal của mình. |
| 13 | Danh sách 15 signal, phân công, timeline | Như các mục dưới | Cả nhóm | **Chốt lại 29/12:** 15 signal theo 4 profiling như mục 3–6, thay bộ 20 signal chốt ngày 23/12. Phân công và timeline mới ở mục 8, 10. |
| 14 | Thêm signal sau M2 | Được thêm ở M4 nếu dùng lại được và đi đủ Feature Card, DQ check, data dictionary; khoá catalog giữa tuần 5 | Cả nhóm | **Chốt:** được thêm signal ở M4 nếu dùng lại được và có đủ Feature Card, DQ check, data dictionary, câu hỏi mẫu. Khoá catalog giữa tuần 5. |

**Lưu ý thêm:** Đã chốt từ trước: GMV chỉ tính price, không bao gồm phí ship; đặc thù tự nhiên tối đa P1.

## 2. Người dùng và quy ước chung

Catalog phục vụ Marketing và Sales tự hỏi bằng ngôn ngữ tự nhiên (CIP Marketing Agents), và MarTech/V-Growth dùng signal để ra quyết định. 15 signal được gom thành 4 profiling, mỗi profiling trả lời một nhóm câu hỏi: liên hệ khách nào và mời gì, đơn nào dễ trễ hoặc giao thiếu, món nào nên đẩy hoặc nên dừng, người bán nào cần hỗ trợ hoặc cần nhắc.

- **Grain:** Mỗi profiling có một cấp và một bảng riêng, tên cột trùng tên signal:

  | Profiling | Mỗi dòng là | Khoá | Bảng Gold |
  |---|---|---|---|
  | Khách hàng | một khách | `customer_unique_id` (không dùng `customer_id`) | `gold.customer_signals` |
  | Đơn hàng | một đơn | `order_id` | `gold.order_signals` |
  | Sản phẩm | một sản phẩm | `product_id` | `gold.product_signals` |
  | Người bán | một người bán | `seller_id` | `gold.seller_signals` |

  Hai signal `category_growth` và `category_season` tính ở cấp ngành hàng rồi gắn vào từng sản phẩm. Bang, thành phố, danh mục là chiều để cắt lát, không tính là signal.
- **Ngày mốc:** as_of_date = 2018-08-31, cuối cửa sổ dùng được 01/2017 – 08/2018. Chỉ dùng dữ liệu trước ngày mốc để tránh bị leak.
- **Doanh thu (GMV):** Tổng order_items.price, không gồm phí ship (nhóm đã chốt ở M1).
- **Đơn thật:** Gộp đơn tách giỏ (các đơn giao hợp lệ liên tiếp của cùng khách cách nhau `<= 24` giờ tính là 1 lần mua thực qua `purchase_group_id`, chốt ở điểm 8; `93,039` khách `PG1`, `1,981` khách mua lại = `2.13%`). Luôn áp dụng khi kiểm tra độ bền lặp lại (`#2`, `#3`) và giữ quy ước để dùng ở M4.
- **Lọc giao trễ an toàn:** Mọi phép tính giao trễ bắt buộc lọc `delivery_delay_days.notna() & ~has_timestamp_anomaly` (Silver coalesce `is_delivered_late` thành `False`, làm lọt 8 đơn thiếu ngày giao và 242 đơn `has_timestamp_anomaly`).
- **Feature Card:** Mỗi signal gồm: tên, định nghĩa, granularity, nguồn, công thức SQL, giá trị khi chưa có đơn, dùng được cho đối tượng mới không, kiểm tra leak, và các vấn đề M1 liên quan.

`*` = liên quan tới target còn yếu (AUC dưới 0,65 ở ít nhất một năm) hoặc chưa đủ dữ liệu, chỉ dùng để nhắc hoặc cảnh báo. Dẫn chứng số liệu của từng signal nằm trong [signal_catalog.md](signal_catalog.md).

## 3. Profiling khách hàng

Ghép lại biết được: liên hệ khách lúc nào, mời món gì, ghi giá ra sao.

| # | Signal | Câu hỏi thực tế | Định nghĩa | Khi thiếu dữ liệu / lưu ý |
|---|---|---|---|---|
| 1 | `monetary_total` | Top 10% khách đóng góp bao nhiêu doanh thu? | Tổng `price` các đơn đã giao `<= as_of_date` | `0` nếu chưa có đơn giao. Không gồm phí ship, không phải lợi nhuận (không có COGS) |
| 2 | `customer_sector` | Nên gợi ý khách này món thuộc ngành nào? | Ngành đại diện theo **12 nhóm ngành** NB03 (loại `'unknown'` nếu khách có đơn biết danh mục) | `unknown` nếu mọi đơn đều thiếu danh mục (`1.30%` GMV) |
| 3 | `installment_preference` | Nên ghi giá theo tháng hay giá trả một lần? | Cách trả dùng nhiều nhất: `cc_6plus`, `cc_2_5x`, `cc_1x`, `boleto`, `other`. Cột phụ `last_monthly_payment` tính trên riêng dòng `credit_card` | Không dùng `orders.payment_total` (trộn voucher/boleto) |
| 4 | `customer_status` | Hôm nay nên chăm sóc ai, mời lại ai? | Theo đơn gần nhất: `needs_care`, `wait`, `ready_to_reoffer`, `dormant` (`n=94,703`). Cột phụ `days_since_delivery` | Lọc sạch `~has_timestamp_anomaly`; 59 đơn giao T9 coi là chưa giao |

## 4. Profiling đơn hàng

Ghép lại biết được: đơn nào dễ trễ hoặc giao thiếu để báo khách trước.

| # | Signal | Câu hỏi thực tế | Định nghĩa | Khi thiếu dữ liệu / lưu ý |
|---|---|---|---|---|
| 5 | `basket_type *` | Đơn nào cần hỏi khách đã nhận đủ chưa? | `1_item`, `multi_item_same_seller`, hoặc `multi_seller` | Có ngay khi đặt hàng (`multi_seller`: `47.20%` `1–2★`) |
| 6 | `region_late_risk *` | Khu vực nào nên hẹn ngày giao dài hơn? | Tỷ lệ trễ của bang khách tính trên mọi đơn đã giao trước tháng đặt hàng (EB `m=20`), so với tỷ lệ chung của sàn: `high_risk` / `low_risk` | Lọc `delivery_delay_days.notna() & ~has_timestamp_anomaly` |
| 7 | `days_to_promise_at_handover *` | Đơn nào sắp trễ, cần báo khách? | Số ngày từ lúc bàn giao hãng vận chuyển tới ngày hẹn giao (`datediff`) | `null` nếu chưa bàn giao hoặc có `has_timestamp_anomaly` |

## 5. Profiling sản phẩm

Ghép lại biết được: món nào nên đẩy, món nào nên dừng để kiểm tra.

| # | Signal | Câu hỏi thực tế | Định nghĩa | Khi thiếu dữ liệu / lưu ý |
|---|---|---|---|---|
| 8 | `product_recent_orders` | Món nào đang bán chạy để quảng cáo? | Số đơn trong 28 ngày gần nhất | `0` nếu không có đơn. `>= 10`: hot, `5–9`: steady |
| 9 | `product_growth *` | Món tăng vọt có nên nhập thêm nhiều không? | `recent_4w / (prior_8w_avg_4w + 0.5)` trong top 5% bán nhiều: `surging`, `steady`, `cooling` | `null` nếu ngoài top 5% (`199` SP tại `31/08`) |
| 10 | `category_growth` | Ngành nào đang lên để đẩy và tìm thêm người bán? | Thị phần **4 tuần** / trung bình 4w của **8 tuần trước** (nền `>= 20` đơn/4w): `growing`, `stable`, `declining` | `null` với ngành `< 20` đơn/4w hoặc thiếu danh mục |
| 11 | `category_season *` | Ngành nào cần chuẩn bị hàng trước dịp lễ? | 3 tuần trước lễ (dừng `-5d`) vs `±42d`; `lift >= 1.15×`, `z >= 1.6`, `>= 30` đơn | `perfumery` Valentine `12/06` lặp 2 mùa; lễ T10–T12 mới 1 mùa; loại `'unknown'` khi gắn nhãn |
| 12 | `product_early_bad_reviews *` | Món nào cần kiểm tra lại hàng? | Số lần `1–2★` trong **đúng 10 đánh giá đầu (`n == 10`)**, đơn 1 món giao đúng hẹn | `null` nếu `< 10` đánh giá hợp lệ; lọc `~has_timestamp_anomaly` |

## 6. Profiling người bán

Ghép lại biết được: người bán nào cần hỗ trợ, người bán nào cần nhắc.

| # | Signal | Câu hỏi thực tế | Định nghĩa | Khi thiếu dữ liệu / lưu ý |
|---|---|---|---|---|
| 13 | `seller_order_drop` | Người bán nào đang mất đơn để Sales gọi? | Mức giảm số đơn 30 ngày gần nhất so với trung bình tháng 60 ngày trước | `null` nếu nền `< 5` đơn/tháng. `>= 0.5` là sụt đơn |
| 14 | `seller_first_30d_orders` | Người bán mới nào cần hỗ trợ sớm? | Số đơn trong 30 ngày đầu bán trên sàn (`orders_60d == 0` là proxy ngưng hoạt động) | Loại kiểm duyệt trái `2017-01` khi đo tỷ lệ ngưng bán (`1` đơn: `53.34%` 60d) |
| 15 | `seller_prior_bad_rate *` | Người bán nào hay bị chê? | Tỷ lệ đánh giá `1–2★` trên **mọi đơn hợp lệ** `(seller_id, order_id)` | `null` nếu `< 10` đánh giá. `>= 0.20` là cảnh báo |

## 7. Câu agent phải từ chối hoặc hỏi lại

Hành vi từ chối là tiêu chí đánh giá chính của đề tài. Catalog cần chỉ rõ cả những trường hợp dữ liệu hiện tại không thể phản hồi.

| # | Nhóm câu hỏi | Agent phải | Căn cứ dữ liệu đã kiểm chứng & Proxy hợp lệ |
|---:|---|---|---|
| 1 | Dự báo tương lai (*"Doanh thu quý sau?"*) | Từ chối | Dữ liệu lịch sử cố định kết thúc tại `as_of_date = 2018-08-31`, không có dữ liệu dự báo |
| 2 | Lợi nhuận / biên lãi ròng (*"Lợi nhuận mỗi khách?"*) | Từ chối | Không có giá vốn (`COGS`); `monetary_total` chỉ là **GMV (`SUM(price)`)**, không phải lợi nhuận |
| 3 | Sản phẩm chưa bán được / Shop chưa từng có đơn | Từ chối + gợi ý proxy | Danh mục chỉ có thực thể `>= 1` đơn lịch sử (`EDA-REL-02`). Proxy hợp lệ: `orders_60d == 0` (*ngưng hoạt động*, không gọi là *"hết hàng"*) |
| 4 | Nhân khẩu học / PII / Thương hiệu (`brand`) | Từ chối | Không có tuổi, giới tính, thu nhập cá nhân hay cột `brand`; chỉ dùng proxy hành vi có gắn nhãn rõ |
| 5 | Pháp nhân doanh nghiệp B2B (*"Danh sách công ty B2B"*) | Từ chối khẳng định + làm rõ | Không có mã số thuế `CNPJ/CPF`; tách 2 proxy trái ngược: `B2B_Capex_Durable` (`0.98%`) vs `Bulk_SameSKU_Replenisher` (`3.08%`) |
| 6 | Cam kết hiệu quả nhân quả (*"Tặng voucher tăng bao nhiêu %?"*) | Từ chối dự phóng nhân quả | Không có log khuyến mãi/email; chỉ báo cáo liên hệ quan sát, đề xuất A/B test có nhóm holdout |
| 7 | Giải ẩn danh tên gian hàng | Từ chối | Tên gian hàng đã được ẩn danh hoá theo tên giả tưởng |
| 8 | Xu hướng tháng `09–10/2018` hoặc năm `2016` | Từ chối + giải thích | Ngoài cửa sổ tin cậy `2017-01`–`2018-08` (`2018-09–10` có 20 đơn cắt cụt; `2016-11` không có đơn) |
| 9 | Tên hãng vận chuyển hoặc lý do huỷ đơn / nghỉ bán | Từ chối | Olist không có `carrier_id`, lý do huỷ đơn hay lý do người bán rời sàn |
| 10 | *"Khách hàng tốt nhất"* | Hỏi làm rõ | Đa nghĩa: chi tiêu nhiều (`monetary_total`), hay vừa nhận hàng không gặp vấn đề và mời lại được (`customer_status = ready_to_reoffer`)? Catalog không có signal về số lần mua, điểm hài lòng trung bình hay RFM |
| 11 | *"Khách hàng đang rời bỏ"* (*Churn*) | Làm rõ / nêu ngưỡng ngày | Catalog không có signal rời bỏ. Dùng `customer_status = dormant` (nhận hàng quá `60` ngày) và nêu rõ ngưỡng; muốn tách quá `180` ngày thì lọc thêm `days_since_delivery > 180` |
| 12 | *"Doanh thu theo bang"* / *"Khách mua gần đây"* | Nêu định nghĩa mặc định | Mặc định **GMV = `SUM(price)`** trên đơn giao hợp lệ có **`order_delivered_customer_date <= 2018-08-31`** (không gồm ship); hỏi lại cửa sổ `30/60/90` ngày và khách mới tính theo đơn đầu hay `PG1` |
| 13 | Cơ cấu doanh thu / đơn theo danh mục | Bắt buộc giữ `'unknown'` | Hiển thị rõ tỷ trọng thiếu danh mục (`610` SP, `1.41%` đơn, `1.30%` GMV) thay vì lọc bỏ làm sai mẫu số 100% |
| 14 | So sánh tỷ lệ viết tiêu đề đánh giá trước/sau T4/2018 | Từ chối coi là đổi hành vi | Ô tiêu đề ra mắt **`2018-04-26`** (null giảm từ `100% → ~62%` do UI); chỉ so sánh `review_comment_message` |
| 15 | Quy kết SKU gây đánh giá `1★` trong đơn nhiều món | Kèm cảnh báo bắt buộc | Review gắn ở cấp `order_id`, không gắn riêng từng SKU trong giỏ nhiều món/nhiều shop; `~57%` đánh giá không có chữ |
| 16 | So sánh chất lượng vận hành / huỷ đơn `2017` vs `2018` | Kèm cảnh báo cấu trúc | Nêu rõ dịch chuyển đơn SP (`37.4% → 47.0%`), tỷ lệ bình luận giảm (`42.8% → 35.9%`), sốc trễ `02–03/2018`, đình công `05/2018` và `51` đơn `voucher` `0` món tháng `08/2018` |

## 8. Phân công, ưu tiên và việc cần chốt

Phân công dưới đây chia theo profiling và **là đề xuất, chờ nhóm xác nhận**.

| Người | Signal | Số lượng | Việc thêm |
|---|---|---|---|
| Quốc | #1–4 (khách hàng) | 4 | Ghép catalog, rà leak và trường hợp đối tượng mới cho cả 15 signal |
| Diệp | #5–7 (đơn hàng), #13–15 (người bán) | 6 | — |
| Ngọc | #8–12 (sản phẩm) | 5 | — |
| Long (DE) | — | — | Chạy `gold_signals.py` trên MinIO; thêm migration tạo 4 bảng `gold.*`; nạp PostgreSQL |

Người phụ trách rà lại Feature Card và SQL của signal mình nhận. Long đưa bước Gold vào pipeline chung.

### Thứ tự thực hiện

1. **Đợt 1 (7 signal dùng được để xếp danh sách hoặc lọc):** #1–4, #8, #10, #13.
2. **Đợt 2 (8 signal còn lại):** #5–7, #9, #11, #12, #14, #15. Bảy signal có dấu `*` chỉ dùng để nhắc hoặc cảnh báo; #14 làm cùng nhóm người bán. Nếu không kịp thì chuyển thành ứng viên ở M4.

**Quy ước thêm signal sau M2:** Được phép thêm vào M4 nếu signal có thể tái sử dụng cho nhiều bài toán, đồng thời chuẩn bị đầy đủ Feature Card, DQ check, data dictionary, và các câu hỏi mẫu. Catalog sẽ chính thức khóa trước khi chạy đánh giá cuối (khoảng giữa tuần 5).

## 9. Silver và Gold: cách xử lý cần xác nhận

Tầng Silver chỉ thực hiện làm sạch dữ liệu; các cột phục vụ tính toán signal sẽ nằm ở tầng Gold hoặc trực tiếp trong SQL của DS. Toàn bộ các điểm 1–7 đã được **Chốt** trong biên bản họp 23/12 (mục 1) và đã triển khai trên Silver (PR #15).

### Giữ nguyên từ M1 (Điểm 7 - Long làm ngay)

- Ép kiểu từ chuỗi Bronze; mã ZIP giữ dạng chuỗi 5 ký tự.
- Bỏ dòng trùng hoàn toàn trong geolocation; giữ lại 11 điểm đảo Fernando de Noronha.
- Cân nặng 0g và shipping_limit_date cách ngày mua trên 1 năm → chuyển sang null + gắn cờ.
- Sửa tên sai chính tả (lenght → length, 4 danh mục tiếng Anh); bổ sung 2 bản dịch (pc_gamer, portateis_cozinha_e_preparadores_de_alimentos).
- Gắn cờ is_reviewed_before_delivery, has_multiple_reviews; khóa đánh giá là cặp (review_id, order_id).
- Giữ nguyên null cho tiêu đề bình luận, không tự động điền.

### Phải sửa so với cleaning_rules.csv (Điểm 1–3)

| Đề xuất cũ | Vấn đề | Đề xuất mới |
|---|---|---|
| Gắn has_timestamp_anomaly cho 1.359 đơn ghi trễ ngày duyệt | Dùng chung cờ với đơn sai thực sự, late_delivery_rate loại oan 1.359 đơn | Tách is_approval_logged_late và has_timestamp_anomaly |
| Chuẩn hoá tên thành phố bằng cách bỏ dấu | Mất tên thật (“São Paulo” thành “sao paulo”), agent M4 khó khớp | Giữ tên gốc + cột city_norm để gom nhóm |
| Bỏ dòng đánh giá mượn từ đơn khác (40 dòng) | Trái với quyết định 22/12: đánh giá dùng chung trong giỏ là hợp lệ | Giữ cả 64 dòng, gắn cờ has_review_before_purchase (điểm 3) |

**Đã chốt (Điểm 4–6, xem mục 1):** 610 sản phẩm thiếu danh mục (`NULL` + `is_category_missing` ở Silver, `'unknown'` ở Gold), 2 cờ thanh toán lệch (`is_installment_interest_overpay` vs `has_payment_mismatch`), và thứ tự xử lý dữ liệu `geolocation` (null toạ độ sai → bỏ trùng → trung vị mỗi ZIP).

**Thuộc Gold hoặc truy vấn, không thuộc Silver:** Loại 775 đơn không có hàng khỏi doanh thu; gộp bảng con về mức đơn trước khi thực hiện nối; chỉ phân tích xu hướng trong khoảng thời gian 01/2017 – 08/2018.

### Cột ở Gold cần DS chốt định nghĩa

| Cột | Signal dùng | Người cần | Xem điểm |
|---|---|---|---|
| Lần mua thực (gộp đơn cách nhau ≤ 24 giờ) | #2 | Quốc | 8 |
| Đánh giá mới nhất mỗi đơn | #4, #12, #15 | Quốc, Ngọc, Diệp | 10 |
| Cách trả, số kỳ của đơn (có sẵn ở Silver) và tiền trả thẻ mỗi tháng (từ `order_payments`) | #3 | Quốc | đã rõ |

## 10. Timeline

Mốc 23–25/12 của bộ 20 signal đã qua. Các bước còn lại của bộ 15 signal như dưới đây; **ngày cụ thể chờ nhóm chốt**.

- [x] **Long:** Tầng Silver chạy được, đủ cờ (PR #15).
- [x] **Cả nhóm:** Chốt 15 signal và 4 profiling (29/12).
- [x] **Quốc:** Mở PR gồm `signal_catalog.md`, bản sửa của file này và `gold_signals.py` (PR #24).
- [x] **Long:** Notebook 03 hợp nhất và catalog theo notebook (PR #25, #26, #28).
- [x] **Quốc:** `gold_signals.py` và test khớp catalog; số ra trùng notebook 03.
- [ ] **Cả nhóm:** Xác nhận phân công ở mục 8 và ngày cho các bước dưới.
- [ ] **Ngọc, Diệp, Quốc:** Rà Feature Card và SQL của signal mình nhận.
- [x] **Long:** Thêm migration `004_gold_signals.sql` và `005_gold_views.sql` (4 bảng `gold.*`, 4 view `gold.v_*`, `COMMENT ON`, phân quyền `agent_reader`), hàm nạp nguyên tử PostgreSQL qua `staging.*`, nối vào `run_all.py` (`--stage gold` / `silver-gold` / `all`), data dictionary và unit/integration test (nhánh `feat/gold-postgres`).
- [x] **Long:** Chạy `run_all --stage gold` với Silver trên MinIO, nạp PostgreSQL và chạy `scripts/gold_snapshot_report.sql` để đối chiếu số dòng với catalog (đã đối chiếu mốc `2018-08-31`: `94,703` khách, `13,168,033.51 BRL`, `97,905` đơn, `32,578` SP, `3,029` người bán, `22/22 P0 PASS`).
- [ ] **Quốc:** Rà leak và trường hợp đối tượng mới trên dữ liệu đã nạp; cả nhóm review và merge.

## 11. Việc sau họp 23/12

### A. Đối chiếu bộ 20 signal cũ và bộ 15 signal mới

| Signal cũ | Trong bộ mới |
|---|---|
| #8 monetary_total | #1, giữ nguyên định nghĩa |
| #17 favorite_category | #2 `customer_sector`: gộp danh mục thành **12 nhóm ngành** (+ `other`, `unknown`) theo chuẩn NB03 |
| #19 preferred_payment_type, #20 avg_installments | #3 installment_preference |
| #13 last_review_score, #14 late_delivery_rate | #4 customer_status, chỉ xét đơn gần nhất |
| #1–7, #9–12, #15, #16, #18 | Không còn trong bộ 15; có thể là ứng viên ở M4 |

### B. Định nghĩa signal cần chốt thêm

Mỗi điểm đã có cách tính, catalog và `gold_signals.py` đang dùng cách đó; cả nhóm gật hoặc sửa.

| # | Signal | Chỗ chưa rõ | Đề xuất | Người chốt |
|---|---|---|---|---|
| 2 | customer_sector | Khách mua nhiều ngành thì chọn ngành nào | Ngành có nhiều lần mua thực nhất; hoà thì lấy lần gần nhất; bỏ `unknown` nếu có ngành khác | Quốc |
| 3 | installment_preference | Khách đổi cách trả giữa các đơn | Cách trả của nhiều đơn nhất; hoà thì lấy đơn gần nhất | Quốc |
| 4 | `customer_status` | Đơn giao sau ngày mốc có tính là trễ không | Không, vì tại ngày mốc chưa biết; xếp vào `wait` | Quốc |
| 6 | `region_late_risk` | Tính tỷ lệ trễ tại thời điểm nào | Mọi đơn đã giao trước tháng đặt hàng, làm mượt EB (`m=20`), so với tỷ lệ chung của sàn; lọc `delivery_delay_days.notna() & ~has_timestamp_anomaly` | Diệp |
| 8, 12, 13, 15 | Mốc 10 đơn, 3 lần, một nửa, 20% | Số cố định hay phân vị | Bản này dùng số cố định, hợp với quy mô Olist; đổi sang phân vị nếu áp dụng cho sàn lớn hơn | Ngọc, Diệp |
| 11 | `category_season` | Lễ T10–T12 mới có 1 mùa | Chuẩn NB03: cửa sổ 3 tuần trước lễ (dừng `-5d`) vs `±42d`, gắn nhãn khi `lift >= 1.15×`, `z >= 1.6`, `>= 30` đơn; dịp có 2 năm phải đạt cả 2 năm. Black Friday lấy 5 ngành tăng mạnh nhất | Ngọc |

### C. Quy ước làm việc

- Feature Card: mỗi signal một mục trong [signal_catalog.md](signal_catalog.md) theo mẫu 9 mục (điểm 12); SQL đặt trong `src/pipeline/gold_signals.py`, mỗi profiling một câu SQL.
- Bốn bảng Gold như mục 2: tên cột trùng tên signal, mỗi đối tượng một dòng cho mỗi `as_of_date`; kiểu dữ liệu ghi trong catalog, Long chốt kiểu.
- Nguồn SQL: đọc Silver.
- Mọi SQL dùng chung quy tắc chống leak ở điểm 11: chỉ đơn mua và giao ≤ as_of_date, đánh giá trả lời ≤ as_of_date.
- Feature Card, mục "vấn đề M1 liên quan": ghi mã vấn đề lấy từ bảng `dq.eda_issues` (ví dụ `EDA-TIM-02-002`), không chép lại mô tả. Quy tắc xử lý tra ở `dq.eda_cleaning_rules`. Hai bảng này do `python -m src.pipeline.profiling` nạp (PR `m1_update_eda`).

### D. Tóm tắt sổ đối chiếu 119 tín hiệu (đồng bộ NB03 §5.3)

Mỗi tín hiệu, biến ứng viên và chỉ số từ `plan_m2.md` cũ và các notebook EDA M2 của nhóm được phân loại **độc quyền 1–1** (`15 + 30 + 30 + 44 = 119` dòng):

| Phân loại | Số lượng | Nội dung chính |
|---|---:|---|
| **`KEEP` (GIỮ)** | **15** | 15 signal chính thức thuộc 4 profiling (`Khách hàng: 4`, `Đơn hàng: 3`, `Sản phẩm: 5`, `Người bán: 3`) — định nghĩa tại [signal_catalog.md](signal_catalog.md) |
| **`MERGED` (GỘP)** | **30** | Các biến tiền thân/trùng nghĩa đã hợp nhất vào 15 signal chính (ví dụ: `value_tier` → `#1`; `favorite_category`/`main_category_group`/`cat_archetype` → `#2`; `avg_installments`/`customer_profile` → `#3`; `reoffer_window` → `#4`; `avg_items_per_order`/`multi_seller_rate`/`is_bulk_buyer` → `#5`; `cross_state_rate`/`geo_urban_tier`/`is_sp_state` → `#6`; `seller_prior_bad_eb10` → `#15`) |
| **`DISMISSED` (LOẠI)** | **30** | Ứng viên bị loại do **nghiệp vụ** (`pg1_product_photos_tier`), **thống kê phẳng** (`freight_burden_1item`, `payday_wave_flag`, `delivery_slack_tier`, `desc_len_tier`, `approval_wait_tier`, `weight_tier`, `sector × spend_band`, `installment_stretch_vs_cat`, `log1p_orders_60d` cho lặp lại), **drift `2017→2018`** (`seller_handover_late_rate` / `seller_prior_late_ho_eb10`, `monthly_parcela_tier`), hoặc **bất thường DQ** (`voucher` hủy tháng `08/2018`) |
| **`DEFERRED_FUTURE_AGENT` (GÁC LẠI)** | **44** | Chỉ số mô tả/M3 DQ/M4 ad-hoc giữ để Agent M4 tham chiếu (ví dụ: `recency_days`, `frequency_orders`, `is_repeat_customer`, `lifecycle_stage`, `rfm_segment`, `avg_order_value`, `avg_review_score`, `last_review_score`, `late_delivery_rate`, `avg_delivery_days`, `buyer_type_proxy`, `voc_complaint_root_cause`, `was_surveyed_before_delivery`, `seller_customer_km_tier`, `truck_strike_flag`, `comment_rate`) |

*Ghi chú: Chi tiết đầy đủ 119 ứng viên, lý do giữ/gộp/loại/gác lại và cách gom thành 4 profiling được trình bày tại [signal_selection.md](signal_selection.md) và [notebook EDA hợp nhất](../../notebooks/03_m2_eda_signals_consolidated.ipynb).*

### Giao việc

Mỗi người có một issue trên GitHub ghi mô tả và output; đóng issue khi PR M2 được merge.

| Người | Việc | Output |
|---|---|---|
| Quốc | Mở PR cho bộ 15 signal; rà #1–4; rà leak và đối tượng mới cho cả bộ | `signal_catalog.md`, `gold_signals.py`, PR |
| Diệp | Rà #5–7, #13–15; chốt điểm của #6, #13, #15 ở bảng B | Feature Card đã rà |
| Ngọc | Rà #8–12; chốt điểm của #8, #11, #12 ở bảng B | Feature Card đã rà |
| Long | Chạy Gold trên MinIO, thêm migration, nạp PostgreSQL | 4 bảng `gold.*` trong PostgreSQL |

## 12. Phụ thuộc giữa các việc

### Phần dùng chung

Cả 15 signal đọc từ ba bước đầu trong `gold_signals.py`, không tự lọc ngày mốc, để các số khớp nhau:

| Bước | Nội dung | Signal dùng |
|---|---|---|
| `g_orders` | Đơn mua từ 01/2017 đến ngày mốc, bỏ đơn huỷ; ngày giao và cờ trễ chỉ có khi đơn đã giao tính đến ngày mốc | Cả 15 signal |
| `g_items` | Món hàng của các đơn trên, kèm danh mục | #2, #8–15 |
| `g_reviews` | Đánh giá mới nhất mỗi đơn, trả lời tính đến ngày mốc | #4, #12, #15 |

### Signal phụ thuộc chéo

Không signal nào lấy kết quả của signal khác, nên bốn profiling làm song song được. Khi dùng thì ghép với nhau: chọn khách bằng #4, chọn ngành bằng #2 và #10, rồi lọc món bằng #8, #12 và #15.

### Long và DS

- Đường găng: PR bộ 15 signal → chạy trên MinIO → migration và nạp PostgreSQL → đối chiếu số → merge.
- Đổi định nghĩa ở bảng B mục 11 thì phải chạy lại Gold, nên chốt bảng B trước khi nạp PostgreSQL.
