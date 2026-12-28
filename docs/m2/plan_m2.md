# M2 Signal Catalog 20 Signal Và Phân Công

> Nguồn: Google Doc "M2 Signal Catalog 20 signal và phân công" (bản 23/12, sau họp). Bản Google Doc là bản làm việc; file này là bản chốt để tra cứu trong repo.

M2 hoàn thành trong khoảng thời gian từ 23–25/12 với 20 signal cấp khách hàng. Buổi họp ngày 23/12 cần chốt 14 điểm dưới đây trước khi Long dựng Silver và DS viết SQL. Cách xử lý từ M1 mới là đề xuất: nhóm đã xác nhận nhận định và mức độ của 25 vấn đề, chưa xác nhận cách xử lý chính thức.

## 1. Cần chốt trong buổi họp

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
| 13 | Danh sách 20 signal, phân công, timeline | Như các mục dưới | Cả nhóm | **Chốt:** 20 signal và phân công như mục 3–8. Đợt 1 là 12 signal lõi (24/12); Đợt 2 không kịp ngày 25/12 thì chuyển thành ứng viên M4. |
| 14 | Thêm signal sau M2 | Được thêm ở M4 nếu dùng lại được và đi đủ Feature Card, DQ check, data dictionary; khoá catalog giữa tuần 5 | Cả nhóm | **Chốt:** được thêm signal ở M4 nếu dùng lại được và có đủ Feature Card, DQ check, data dictionary, câu hỏi mẫu. Khoá catalog giữa tuần 5. |

**Lưu ý thêm:** Đã chốt từ trước: GMV chỉ tính price, không bao gồm phí ship; đặc thù tự nhiên tối đa P1.

## 2. Người dùng và quy ước chung

Catalog phục vụ Marketing và Sales tự hỏi bằng ngôn ngữ tự nhiên (CIP Marketing Agents), và MarTech/V-Growth dùng signal để ra quyết định. 20 signal được chia theo 4 quyết định cốt lõi: giữ chân ai, đầu tư vào ai, vì sao khách không quay lại, và gửi nội dung gì.

- **Grain:** Mọi signal ở cấp khách customer_unique_id, không dùng customer_id. Bang, thành phố, danh mục là chiều để cắt lát, không tính là signal.
- **Ngày mốc:** as_of_date = 2018-08-31, cuối cửa sổ dùng được 01/2017 – 08/2018. Chỉ dùng dữ liệu trước ngày mốc để tránh bị leak.
- **Doanh thu (GMV):** Tổng order_items.price, không gồm phí ship (nhóm đã chốt ở M1).
- **Đơn thật:** Gộp đơn tách giỏ (các đơn liên tiếp của cùng khách cách nhau ≤ 24 giờ tính là 1 đơn, chốt ở điểm 8).
- **Feature Card:** Mỗi signal gồm: tên, định nghĩa, granularity, nguồn, công thức SQL, giá trị khi khách chưa có đơn, dùng được cho khách mới không, kiểm tra leak, và các vấn đề M1 liên quan.

✅ = có trong bản nháp của Ngọc (nhánh ngoc), giữ lại và sửa theo M1. 🆕 = signal mới bổ sung.

## 3. A. Giữ chân và vòng đời khách (Ngọc)

Dùng cho CRM và chăm sóc khách hàng: xác định ai đang rời bỏ, ai quay lại, và khi nào nên gửi thông báo nhắc mua.

| # | Signal | Câu hỏi thực tế | Định nghĩa | Khách chưa có đơn / lưu ý |
|---|---|---|---|---|
| 1 | recency_days ✅ | Bao nhiêu khách đã hơn 6 tháng không quay lại? | Số ngày từ đơn giao gần nhất đến ngày mốc | null |
| 2 | frequency_orders ✅ | Khách mua trung bình mấy đơn? | Số đơn thật đã giao (gộp đơn tách giỏ) | 0. Khoảng 97% khách chỉ mua 1 lần |
| 3 | is_repeat_customer 🆕 | Tỷ lệ khách quay lại? Bang nào giữ khách tốt nhất? | Có ≥ 2 đơn thật hay không | false. Câu hỏi hay gặp nhất, cần định nghĩa chung |
| 4 | customer_tenure_days ✅ | Khách mới trong 30 ngày qua chi bao nhiêu? | Số ngày từ đơn đầu tiên đến ngày mốc | Dùng được cho 100% khách |
| 5 | avg_days_between_orders 🆕 | Khách quay lại sau bao lâu? Gửi nhắc mua lại vào ngày thứ mấy? | Khoảng cách trung bình giữa các đơn thật | null với khách 1 đơn (~97%); cảnh báo cỡ mẫu nhỏ |
| 6 | lifecycle_stage 🆕 | Có bao nhiêu khách đang có nguy cơ rời bỏ? | Mới / đang hoạt động / có nguy cơ / đã rời, theo ngưỡng recency | Ngưỡng phải ghi rõ trong Feature Card |
| 7 | rfm_segment ✅ | Phân khúc nào chi tiêu trung bình cao nhất? (câu mẫu của đề) | 7 phân khúc theo R, F, M | No_Completed_Order |

## 4. B. Giá trị khách (Quốc; #11 Diệp)

Dùng để phân bổ ngân sách chăm sóc, thiết lập ngưỡng freeship, và thiết kế các kịch bản bán thêm (upsell).

| # | Signal | Câu hỏi thực tế | Định nghĩa | Lưu ý |
|---|---|---|---|---|
| 8 | monetary_total ✅ | Top 10% khách đóng góp bao nhiêu doanh thu? | Tổng price các đơn đã giao | Không gồm phí ship. Không phải lợi nhuận |
| 9 | avg_order_value ✅ | Nên đặt ngưỡng freeship bao nhiêu? | monetary_total / frequency_orders | null nếu chưa có đơn |
| 10 | avg_items_per_order 🆕 | Khách hay mua 1 món hay mua combo? Có nên bán bundle? | Số món trung bình mỗi đơn | Mua 2 cái cùng sản phẩm là 2 dòng |
| 11 | freight_to_price_ratio 🆕 | Khách nào nhạy cảm với phí ship? Freeship nên nhắm vào ai? | Tổng phí ship / tổng tiền hàng | Góp ý của Long (#7). Ngoại lai lớn với hàng rẻ |

## 5. C. Trải nghiệm khách (Diệp)

Dùng để trả lời nguyên nhân khách không quay lại, và chủ động xác định những khách cần được chăm sóc lại ngay lập tức.

| # | Signal | Câu hỏi thực tế | Định nghĩa | Lưu ý |
|---|---|---|---|---|
| 12 | avg_review_score ✅ | Điểm hài lòng trung bình của nhóm Champions? | Trung bình điểm, mỗi đơn lấy đánh giá mới nhất | Chỉ đơn delivered; mỗi đơn lấy đánh giá trả lời muộn nhất đến 31/08/2018 (điểm 10) |
| 13 | last_review_score 🆕 | Danh sách khách vừa chấm 1–2 sao để chăm sóc lại | Điểm của đánh giá gần nhất | Hành động được ngay, khác với điểm trung bình |
| 14 | late_delivery_rate ✅ | Khách bị giao trễ có ít quay lại hơn không? | Tỷ lệ đơn trễ so với ngày hẹn (so theo ngày) | Chỉ loại 250 đơn sai thứ tự thật, không loại 1.359 đơn ghi trễ ngày duyệt |
| 15 | avg_delivery_days 🆕 | Khách miền Bắc chờ hàng lâu hơn miền Nam bao nhiêu ngày? | Số ngày trung bình từ lúc mua đến lúc nhận | Tính từ lúc mua, không từ lúc duyệt |
| 16 | cancel_rate ✅ | Khách nào hay huỷ đơn? | Tỷ lệ đơn canceled hoặc unavailable | Tính được cả cho khách chưa có đơn giao |

## 6. D. Sở thích (Quốc)

Dùng để cá nhân hoá nội dung truyền thông, gợi ý bán chéo (cross-sell) giữa các ngành hàng, và lựa chọn kênh ưu đãi phù hợp.

| # | Signal | Câu hỏi thực tế | Định nghĩa | Lưu ý |
|---|---|---|---|---|
| 17 | favorite_category ✅ | Bao nhiêu khách thích đồ gia dụng để gửi email theo ngành? | Danh mục mua nhiều nhất | Dùng tên danh mục đã sửa chính tả |
| 18 | category_diversity 🆕 | Khách mua 1 ngành hay nhiều ngành? Ai nên được gợi ý chéo? | Số danh mục khác nhau đã mua |  |
| 19 | preferred_payment_type 🆕 | Khuyến mãi qua thẻ hay boleto thì tới được nhiều khách hơn? | Phương thức thanh toán dùng nhiều nhất | Lấy lượt đầu bằng ROW_NUMBER() (80 đơn không có lượt số 1) |
| 20 | avg_installments 🆕 | Khách trả góp nhiều có chi tiêu cao hơn không? | Số kỳ trả góp trung bình | Gắn với việc đơn lệch tiền chủ yếu do lãi trả góp |

## 7. Câu agent phải từ chối hoặc hỏi lại

Hành vi từ chối là tiêu chí đánh giá chính của đề tài. Catalog cần chỉ rõ cả những trường hợp dữ liệu hiện tại không thể phản hồi.

| Câu hỏi | Agent phải | Vì sao |
|---|---|---|
| Doanh thu quý sau bao nhiêu? | Từ chối | Dự báo, không có trong dữ liệu |
| Lợi nhuận theo khách là bao nhiêu? | Từ chối | Không có giá vốn; monetary_total không phải lợi nhuận |
| Sản phẩm nào chưa bán được? | Từ chối | Dữ liệu chỉ có sản phẩm đã bán (M1) |
| Khách nam hay nữ mua nhiều hơn? | Từ chối | Không có giới tính, tuổi |
| Xu hướng tháng 10/2018? | Từ chối, kèm giải thích | Ngoài cửa sổ dùng được, dữ liệu bị cắt |
| Cho tôi xem khách tốt | Hỏi lại | “Tốt” là chi nhiều (#8), mua thường (#2), hài lòng (#12) hay Champions (#7)? |
| Khách nào đang rời bỏ? | Hỏi lại hoặc nêu định nghĩa | Phải nói ngưỡng của lifecycle_stage (#6) |
| Khách mới gần đây mua gì nhiều? | Hỏi lại | Làm rõ 2 điểm: (1) "gần đây" là 30 / 60 / 90 ngày trước `2018-08-31`? (2) "khách mới mua" lọc theo `customer_tenure_days <= X` hay `lifecycle_stage = 'new'`? |
| Doanh thu / tổng chi tiêu theo bang? | Nêu rõ định nghĩa hoặc hỏi lại | Mặc định tính GMV (`SUM(order_items.price)`, không gồm phí ship) trên đơn `delivered` (`<= 2018-08-31`); hỏi lại nếu người dùng muốn `gross` (gồm ship) hoặc `payment_value` |

## 8. Phân công, ưu tiên và việc cần chốt

| Người | Signal | Số lượng | Việc thêm |
|---|---|---|---|
| Ngọc | #1–7 | 7 (5 có sẵn, 2 mới) | Sửa bản nháp cũ theo M1 |
| Diệp | #11–16 | 6 (3 có sẵn, 3 mới) | Chốt avg_review_score tính trên đơn nào |
| Quốc | #8–10, #17–20 | 7 (3 có sẵn, 4 mới) | Mẫu Feature Card, ghép catalog, kiểm tra leak và cold-start cho cả 20 signal |
| Long (DE) | — | — | Dựng Silver theo cleaning_rules.csv; chuyển gold_signals.py sang đọc Silver trên MinIO; tạo bảng gold.customer_signals trong Postgres |

Mỗi DS có nhiệm vụ bàn giao Feature Card và SQL. Long có trách nhiệm chuyển hóa SQL thành pipeline Gold hoạt động được.

### Thứ tự thực hiện

1.  **Đợt 1 (Lõi 12 signal):** #1–4, 6–9, 12, 14, 16, 17.
2.  **Đợt 2 (8 signal bổ sung):** #5, 10, 11, 13, 15, 18–20. Trường hợp chưa hoàn thành kịp ở tuần 2 sẽ chuyển sang danh sách ứng viên ở M4.

**Quy ước thêm signal sau M2:** Được phép thêm vào M4 nếu signal có thể tái sử dụng cho nhiều bài toán, đồng thời chuẩn bị đầy đủ Feature Card, DQ check, data dictionary, và các câu hỏi mẫu. Catalog sẽ chính thức khóa trước khi chạy đánh giá cuối (khoảng giữa tuần 5).

## 9. Silver và Gold: cách xử lý cần xác nhận

Tầng Silver chỉ thực hiện làm sạch dữ liệu; các cột phục vụ tính toán signal sẽ nằm ở tầng Gold hoặc trực tiếp trong SQL của DS. Long triển khai ngay nhóm quy tắc “giữ nguyên”; đối với các điểm 1–6 sẽ thực hiện sau khi họp thống nhất.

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

**Cần quyết định (Điểm 4–6):** Xử lý 610 sản phẩm thiếu danh mục, cờ thanh toán lệch, và thứ tự xử lý dữ liệu geolocation (xem đề xuất chi tiết tại bảng đầu tài liệu).

**Thuộc Gold hoặc truy vấn, không thuộc Silver:** Loại 775 đơn không có hàng khỏi doanh thu; gộp bảng con về mức đơn trước khi thực hiện nối; chỉ phân tích xu hướng trong khoảng thời gian 01/2017 – 08/2018.

### Cột ở Gold cần DS chốt định nghĩa

| Cột | Signal dùng | Người cần | Xem điểm |
|---|---|---|---|
| Cờ đơn tách giỏ (đơn thật) | #2, #3, #5 | Ngọc | 8 |
| Đánh giá mới nhất mỗi đơn | #12, #13 | Diệp | 10 |
| Lượt thanh toán đầu (ROW_NUMBER() theo payment_sequential, không lọc = 1) | #19 | Quốc | đã rõ |
| Ngưỡng lifecycle_stage | #6 | Ngọc | 9 |

## 10. Timeline 3 ngày

M2 được triển khai trong 3 ngày (23–25/12): 2 ngày đầu dành cho công việc Đợt 1 và dựng tầng Silver; ngày thứ 3 dùng để kiểm tra, ghép catalog và tiến hành merge.
*(Sơ đồ timeline có trong bản Google Doc.)*

### Ngày 23/12

- [ ] **Cả nhóm:** Họp chốt 14 điểm ở bảng đầu tài liệu, cập nhật kết quả vào cột "Kết quả họp".
- [ ] **DS:** Chốt định nghĩa các cột ở tầng Gold và bàn giao cho Long.
- [ ] **DS:** Bắt đầu soạn Feature Card và truy vấn SQL cho Đợt 1 trên nền Bronze.
- [ ] **Long:** Xử lý ngay nhóm quy tắc "giữ nguyên"; xử lý điểm 1–6 sau khi họp chốt theo cleaning_rules.csv.

### Ngày 24/12

- [ ] **DS:** Hoàn thành Feature Card và SQL cho 12 signal Đợt 1.
- [ ] **Long:** Hoàn thiện tầng Silver chạy được, tích hợp đầy đủ các cờ kiểm tra từ M1.
- [ ] **Quốc:** Rà soát rò rỉ dữ liệu (leak), trường hợp khởi đầu lạnh (cold-start) và giá trị thiếu cho Đợt 1.

### Ngày 25/12

- [ ] **DS:** Triển khai Đợt 2 (8 signal) nếu thời gian cho phép; nếu không kịp sẽ chuyển làm ứng viên cho M4.
- [ ] **Long:** Thiết lập bảng gold.customer_signals trong Postgres; DS chuyển nguồn dữ liệu sang Silver và tiến hành đối soát số liệu.
- [ ] **Quốc:** Tổng hợp ghép catalog và mở PR M2; toàn nhóm review và thực hiện merge vào cuối ngày.

## 11. Việc sau họp 23/12

### B. Định nghĩa signal cần chốt thêm

Mỗi điểm đã có đề xuất; cả nhóm gật hoặc sửa, rồi người phụ trách ghi vào Feature Card của signal đó.

| # | Signal | Chỗ chưa rõ | Đề xuất | Người chốt |
|---|---|---|---|---|
| 1 | recency_days | Tính từ ngày mua hay ngày giao của đơn gần nhất | Ngày mua của đơn thật gần nhất, thống nhất với #4 và #5 | Ngọc |
| 4 | customer_tenure_days | Từ đơn đầu tiên mọi trạng thái hay chỉ đơn đã giao | Mọi trạng thái (mua ≤ as_of_date), để khách cold-start cũng có giá trị | Ngọc |
| 7 | rfm_segment | 7 phân khúc chưa có ngưỡng; F gần như luôn bằng 1 | R và M theo ngũ phân vị; F chia 2 mức (1 lần / ≥ 2 lần); Ngọc chốt tên 7 phân khúc | Ngọc |
| 11 | freight_to_price_ratio | Hàng rẻ đẩy tỷ lệ rất cao | Tổng phí ship / tổng tiền hàng trên mọi đơn của khách, không lấy trung bình từng đơn | Diệp |
| 16 | cancel_rate | Không có ngày huỷ nên đơn sát mốc có thể huỷ sau mốc (leak nhẹ) | Chấp nhận và ghi trong mục Leak; mẫu số là mọi đơn mua ≤ as_of_date | Diệp |
| 17 | favorite_category | Hoà nhau thì chọn danh mục nào | Chọn danh mục có doanh thu cao hơn; bỏ 'unknown' | Quốc |
| 19 | preferred_payment_type | Doc mâu thuẫn: "dùng nhiều nhất" và "lượt đầu" | Mỗi đơn lấy lượt có payment_sequential nhỏ nhất, rồi lấy loại xuất hiện nhiều nhất; hoà lấy đơn gần nhất; bỏ not_defined | Quốc |
| 20 | avg_installments | Có tính boleto/voucher (luôn 1 kỳ) và 11 thanh toán 0 kỳ không | Chỉ lượt credit_card, bỏ 0 kỳ; khách không dùng thẻ thì null | Quốc |

### C. Quy ước làm việc

- Feature Card: mỗi signal một mục trong docs/m2/signal_catalog.md theo mẫu 9 mục (điểm 12); SQL đặt trong sql/signals/{tên_signal}.sql.
- Bảng gold.customer_signals: tên cột trùng tên signal, mỗi khách một dòng; kiểu dữ liệu ghi trong Feature Card, Long chốt kiểu.
- Nguồn SQL: ngày 24/12 DS viết trên Bronze; ngày 25/12 chuyển sang đọc Silver và đối chiếu số liệu với bản Bronze.
- Mọi SQL dùng chung quy tắc chống leak ở điểm 11: chỉ đơn mua và giao ≤ as_of_date, đánh giá trả lời ≤ as_of_date.
- Feature Card, mục "vấn đề M1 liên quan": ghi mã vấn đề lấy từ bảng `dq.eda_issues` (ví dụ `EDA-TIM-02-002`), không chép lại mô tả. Quy tắc xử lý tra ở `dq.eda_cleaning_rules`. Hai bảng này do `python -m src.pipeline.profiling` nạp (PR `m1_update_eda`).

### Giao việc

Mỗi người có một issue trên GitHub ghi mô tả và output; đóng issue khi PR M2 được merge.

| Người | 23/12 | 24/12 | 25/12 | Output |
|---|---|---|---|---|
| Long | Silver: nhóm giữ nguyên (điểm 7) và điểm 1–5 theo quyết định | Silver chạy được, đủ cờ; gửi danh sách cột Silver cho DS | Gold: purchase_group_id, đánh giá mới nhất mỗi đơn, lượt thanh toán đầu; bảng gold.customer_signals | Pipeline Silver + Gold, bảng gold.customer_signals trong Postgres |
| Ngọc | Đẩy sql/signals/_base.sql (đơn giao hợp lệ + đơn thật) trước tối 23/12; chốt ngưỡng R/M và tên 7 phân khúc #7; Feature Card #1–4, #6 | SQL #1–4, #6, #7 (đợt 1) | #5 (đợt 2); chuyển SQL sang Silver, đối chiếu số | Feature Card + SQL #1–7 |
| Diệp | Feature Card #12, #14, #16 | SQL #12, #14, #16 (đợt 1) | #11, #13, #15 (đợt 2); chuyển sang Silver, đối chiếu số | Feature Card + SQL #11–16 |
| Quốc | Mẫu Feature Card và docs/m2/signal_catalog.md, gửi trước tối 23/12; Feature Card #8, #9, #17 | SQL #8, #9, #17; rà leak và cold-start 12 signal đợt 1 | #10, #18–20 (đợt 2); ghép catalog, mở PR M2 | Feature Card + SQL #8–10, #17–20; catalog ghép; PR M2 |

## 12. Phụ thuộc giữa các việc và mốc giờ

### Phần dùng chung (xong trong 23/12)

| Việc | Ai | Ai đang chờ |
|---|---|---|
| Mẫu Feature Card + khung `docs/m2/signal_catalog.md` | Quốc | Ngọc, Diệp (viết Feature Card cùng một mẫu, khỏi sửa khi ghép) |
| `sql/signals/_base.sql`: đơn giao hợp lệ (mua và giao ≤ 2018-08-31) + `purchase_group_id` (gộp đơn ≤ 24 giờ) + `customer_unique_id` | Ngọc | Gần như mọi signal: #1–10, #14, #15, #17–20 |

Mọi SQL signal đọc từ `_base.sql`, không tự lọc ngày mốc hay tự gộp đơn, để các signal khớp số với nhau.

### Signal phụ thuộc chéo

- #9 `avg_order_value` (Quốc) = #8 / #2: cần #2 của Ngọc.
- #7 `rfm_segment` (Ngọc) cần #1, #2 và #8 của Quốc.
- #3, #5, #6 dùng #1, #2 (cùng Ngọc). #12, #13 (Diệp) chỉ cần bước đánh giá mới nhất mỗi đơn do Diệp tự viết.

### Long và DS

- Long dựng Silver không chờ ai (quyết định đã chốt); DS viết SQL trên Bronze trong 24/12 nên không chờ Long.
- Đường găng: SQL đợt 1 của DS → Long chuyển thành Gold → đối chiếu số → PR. SQL đợt 1 trễ sang tối 24/12 thì Gold không kịp 25/12.
- Thứ tự merge: PR `m1_update_eda` (bước profiling, nạp `dq.eda_*`) merge trước PR Silver của Long. Khi merge PR Silver: nếu `README.md` conflict thì giữ cả hai phần, rồi chạy `python -m src.pipeline.profiling` một lần để schema `dq` có đủ bảng `eda_*`.

### Mốc giờ

| Mốc | Việc |
|---|---|
| Tối 23/12 | Quốc gửi mẫu Feature Card; Ngọc đẩy `_base.sql` |
| 12h 24/12 | DS xong SQL đợt 1; Quốc xong #8 sớm để Ngọc làm #7 |
| Chiều 24/12 | Quốc rà leak, cold-start, báo lỗi cho từng người |
| Tối 24/12 | Long: Silver chạy được, gửi danh sách cột |
| Sáng 25/12 | Long dựng Gold; DS chuyển SQL sang Silver |
| Chiều 25/12 | Đối chiếu số, ghép catalog, mở PR, merge |

## 13. Đồng bộ với 12 insight EDA Silver (`Trao đổi nhóm(3).docx` / NB03)

Kết quả thảo luận và thực thi 12 insight trên tầng Silver (Diệp #1–4, Ngọc #5–8, Quốc #9–12) đã được tổng hợp đầy đủ tại [`docs/m2/m2_silver_eda_report.md`](m2_silver_eda_report.md) (nguồn: `Trao đổi nhóm(3).docx` và [`notebooks/03_m2_eda_silver.ipynb`](../../notebooks/03_m2_eda_silver.ipynb)).

### Lưu ý cập nhật cho 20 signal lõi
- **`#11 freight_to_price_ratio`:** NB03 #6 xác nhận khi chỉ xét đơn 1 món, tỷ lệ `1–2★` gần như phẳng giữa các bậc phí ship (`8–9%` ở đơn ≥ 250 BRL) — **không** dùng làm dấu hiệu đoán khách bất mãn.
- **`#14 late_delivery_rate`:** NB03 #12 phát hiện `2/3` đánh giá `1–2★` nằm trên đơn giao đúng hẹn (đơn đa seller bị `45%` `1–2★`, `72%` phàn nàn thiếu hàng) — cần đi kèm `multi_seller_order_rate` / `pg1_basket_archetype`.
- **Voucher (`#19`):** Không gắn cờ rủi ro huỷ cho khách trả voucher (`51/57` đơn huỷ rơi vào đột biến rỗng T08/2018).

### 6 ứng viên M4 bổ sung từ NB03 (xem đối soát với 17 Feature Card ở `m2_silver_eda_report.md`)
- `value_tier` (top 10% theo `#8 monetary_total`, ngưỡng động theo `as_of_date`; dùng cho VIP/chi tiêu, **không** dùng chấm điểm CR).
- `main_category_group` (12 nhóm — nên hợp nhất với `customer_sector` 9 nhóm ở Card 1 của [`customer_profile_signals_proposal.md`](customer_profile_signals_proposal.md)).
- `first_order_item_count` (nâng cấp thành `pg1_basket_archetype` Card 4 & `buyer_type_proxy` Card 3).
- `last_order_late_handover` (nâng cấp thành `pg1_delivery_fault_owner` NB06 Draft Card A & `silent_friction_risk_tier` Card 17).
- `multi_seller_order_rate` (bổ trợ cảnh báo CSKH tách kiện).
- `cross_state_order_rate` (ưu tiên thay bằng `seller_customer_km_tier` Card 13, OOT `ΔAUC = +0,0082`).
