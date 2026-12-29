# Cách chọn signal

Người tổng hợp: Phạm Thị Hồng Ngọc. Cập nhật: 29/12/2026.

Olist là sàn bán hàng online ở Brazil. Nhóm phân tích gần 100 nghìn đơn, từ 01/2017 đến 08/2018, để tìm các **signal**: những chỉ số giúp Sales, Marketing và DA quyết định nên làm gì.

Quá trình chọn gồm ba bước:

1. Từ insight trong dữ liệu, đề xuất 119 signal ban đầu.
2. Sàng lọc theo hai tiêu chí: kiến thức nghiệp vụ và thống kê.
3. Chốt 15 signal.

## 1. Từ insight đến signal ban đầu

Bảng dưới gồm các insight chính và những signal tiêu biểu được đề xuất từ đó.

| Đối tượng | Insight | Signal ban đầu |
|---|---|---|
| Khách hàng | 97,87% khách chỉ mua một lần | `frequency_orders`, `recency_days`, `avg_days_between_orders`, `rfm_segment` |
| | 10% khách chi nhiều nhất mang về 41,10% doanh thu | `monetary_total`, `value_tier`, `avg_order_value` |
| | Khi mua lại, 48,83% khách chọn đúng ngành cũ; chọn ngẫu nhiên chỉ trúng 15,13% | `customer_sector`, `favorite_category`, `main_category_group` |
| | Đơn trả góp từ 6 kỳ chiếm 16,10% số đơn nhưng 32,00% doanh thu | `installment_preference`, `avg_installments`, `monthly_parcela_tier` |
| | Tại 31/08/2018, 1.659 khách vừa nhận hàng trong 60 ngày nhưng bị giao trễ hoặc chấm 1–2 sao | `customer_status`, `reoffer_window`, `last_review_score` |
| Đơn hàng | 47,20% đơn từ nhiều người bán bị 1–2 sao; đơn 1 món chỉ 11,25% | `basket_type`, `multi_seller_order_rate`, `freight_to_price_ratio` |
| | Năm 2018, nửa số bang hay trễ có 13,20% đơn trễ; nửa còn lại 5,65% | `region_late_risk`, `geo_macro_region`, `cross_state_order_rate` |
| | Khi gửi hàng mà chỉ còn tối đa 3 ngày tới hẹn, 49,23% đơn giao trễ | `days_to_promise_at_handover`, `seller_handover_late_rate` |
| Sản phẩm | 72,10% món có từ 10 đơn trong 4 tuần vẫn bán được ít nhất 5 đơn ở 4 tuần sau | `product_recent_orders`, `product_profile` |
| | Món bán chạy vừa tăng vọt thường khó giữ vị trí ở kỳ sau | `product_growth`, `product_trend_ratio` |
| | Ngành đang tăng thị phần thường giữ được đà sau 5–8 tuần | `category_growth` |
| | Nước hoa bán tốt hơn trước lễ tình nhân Brazil ở cả hai năm | `category_season`, `category_occasion_lift` |
| | Món bị chê từ 3 lần trong 10 đánh giá đầu thì về sau có 14,43% đánh giá xấu; món không bị lần nào chỉ 5,49% | `product_early_bad_reviews` |
| | Món có 1 ảnh được mua lại nhiều hơn món có từ 4 ảnh (2,05% so với 1,57%) | `pg1_product_photos_tier` |
| Người bán | 66,39% người bán vừa mất từ một nửa số đơn vẫn mất ít nhất nửa số đơn trong 3 tháng sau | `seller_order_drop`, `seller_profile` |
| | 53,34% người bán chỉ có 1 đơn trong 30 ngày đầu không có đơn nào trong 60 ngày sau | `seller_first_30d_orders` |
| | Người bán từng bị chê trên 30% số đơn thì 27,12% đơn mới bị 1–2 sao | `seller_prior_bad_rate`, `seller_trust_tier_n10` |

## 2. Tiêu chí 1: Kiến thức nghiệp vụ

Nhóm đóng vai từng người dùng và hỏi: **biết signal này thì mình có làm khác đi không?**

| Vai | Việc cần quyết định | Signal trả lời được |
|---|---|---|
| Sales | Gọi hỏi, hỗ trợ hay nhắc người bán nào? Ngành nào cần thêm người bán? | `seller_order_drop`, `seller_first_30d_orders`, `seller_prior_bad_rate`, `category_growth` |
| Marketing | Liên hệ khách nào, lúc nào, mời món gì, ghi giá ra sao? Quảng cáo món nào? | `monetary_total`, `customer_sector`, `installment_preference`, `customer_status`, `product_recent_orders`, `product_growth`, `category_season` |
| DA | Đơn và món nào có rủi ro, cần cảnh báo cho các bên? | `basket_type`, `region_late_risk`, `days_to_promise_at_handover`, `product_early_bad_reviews` |

Một signal không được chọn ở bước này nếu:

- **Trùng ý với signal khác.** Nhóm giữ cái rõ nhất và gộp phần còn lại. Ví dụ, `value_tier` chỉ chia `monetary_total` thành các bậc.
- **Chưa cần cho các quyết định trên.** Ví dụ, phần lớn khách chỉ mua một lần nên `frequency_orders` gần như bằng 1 với mọi khách. Các chỉ số này được để dành cho báo cáo hoặc câu hỏi riêng.
- **Không dẫn tới hành động hợp lý.** Ví dụ, món 1 ảnh được mua lại nhiều hơn là do loại hàng, nên không thể khuyên người bán bớt ảnh.

## 3. Tiêu chí 2: Thống kê với target

**Target** là điều signal cần giúp đoán, ví dụ đơn có giao trễ không. Với mỗi signal, nhóm chọn một target rồi đo mức liên quan bằng **AUC**: 0,5 là đoán mò, 1 là đoán đúng hết.

AUC được đo riêng cho 2017 và 2018. Signal được giữ khi có liên quan tới target ở cả hai năm. Mỗi signal có target khác nhau, nên không so AUC giữa các signal.

| Signal | Target | AUC 2017 | AUC 2018 | Kết quả |
|---|---|---:|---:|---|
| `customer_sector` | Lần sau khách mua lại đúng ngành đó | 0,77 | 0,69 | Giữ |
| `installment_preference` | Lần sau khách góp từ 6 kỳ | 0,76 | 0,74 | Giữ |
| `basket_type` | Đơn bị 1–2 sao | 0,56 | 0,57 | Giữ \* |
| `region_late_risk` | Đơn giao trễ | 0,60 | 0,56 | Giữ \* |
| `days_to_promise_at_handover` | Đơn giao trễ | 0,59 | 0,58 | Giữ \* |
| `product_recent_orders` | Món bán được từ 5 đơn trong 4 tuần sau | 0,79 | 0,75 | Giữ |
| `product_growth` | Món rơi khỏi top 5% bán chạy ở kỳ sau | 0,58 | 0,63 | Giữ \* |
| `category_growth` | Thị phần ngành vẫn cao hơn mức cũ sau 5–8 tuần | 0,77 | 0,74 | Giữ |
| `product_early_bad_reviews` | Đánh giá về sau là 1–2 sao | 0,57 | 0,58 | Giữ \* |
| `seller_order_drop` | Người bán vẫn mất từ nửa số đơn trong 3 tháng sau | 0,77 | 0,76 | Giữ |
| `seller_first_30d_orders` | Người bán mới không có đơn trong 60 ngày sau | 0,73 | 0,77 | Giữ |
| `seller_prior_bad_rate` | Đơn mới bị 1–2 sao | 0,56 | 0,57 | Giữ \* |
| `seller_handover_late_rate` | Đơn giao trễ | 0,59 | 0,53 | Loại: năm 2018 gần như đoán mò |
| `monthly_parcela_tier` | Khách mua lại trong 90 ngày | 0,55 | 0,50 | Loại: năm 2018 là đoán mò |

\* AUC dưới 0,65 ở ít nhất một năm. Nhóm vẫn giữ vì signal chỉ ra được nhóm nhỏ có rủi ro cao hơn hẳn, như đơn từ nhiều người bán, nhưng chỉ nên dùng để nhắc hoặc cảnh báo.

`freight_to_price_ratio` cũng bị loại. Với đơn 1 món, AUC khi đoán đơn bị 1–2 sao chỉ là 0,50 trên toàn bộ dữ liệu.

Ba signal không đo bằng AUC:

- `monetary_total` và `customer_status` được chọn theo nghiệp vụ, vì dùng để ưu tiên khách và chọn lúc liên hệ, không dùng để dự đoán.
- `category_season` được kiểm tra bằng mức tăng thị phần trước lễ. Signal này cũng có dấu \*, vì các dịp lễ cuối năm mới có dữ liệu một năm.

## 4. Kết quả: 15 signal

| Kết quả sàng lọc | Số signal |
|---|---:|
| **Giữ** | **15** |
| Gộp vào signal được giữ | 30 |
| Loại | 30 |
| Để dành | 44 |
| Tổng | 119 |

| Đối tượng | Signal | Cho biết | Dùng để |
|---|---|---|---|
| Khách hàng | `monetary_total` | Tổng tiền khách đã mua | Ưu tiên khách chi nhiều |
| | `customer_sector` | Khách hay mua ngành nào | Gợi ý món cùng ngành |
| | `installment_preference` | Khách thích trả góp hay trả một lần | Ghi giá theo tháng hoặc giá trả một lần |
| | `customer_status` | Khách cần chăm sóc, nên chờ hay mời lại được | Chọn lúc liên hệ |
| Đơn hàng | `basket_type` \* | Đơn có mấy món, của mấy người bán | Hỏi khách đã nhận đủ hàng chưa |
| | `region_late_risk` \* | Bang của khách có hay bị giao trễ không | Hẹn ngày giao sát thực tế |
| | `days_to_promise_at_handover` \* | Khi gửi hàng còn mấy ngày là tới hẹn | Báo khách khi đơn sắp trễ |
| Sản phẩm | `product_recent_orders` | Món bán được bao nhiêu đơn trong 4 tuần gần nhất | Chọn món để quảng cáo |
| | `product_growth` \* | Món bán chạy đang tăng hay chậm lại | Tránh nhập quá nhiều món vừa tăng vọt |
| | `category_growth` | Ngành đang tăng hay giảm | Chọn ngành để đẩy, tìm thêm người bán |
| | `category_season` \* | Ngành bán chạy trước dịp lễ nào | Chuẩn bị hàng trước lễ khoảng 3 tuần |
| | `product_early_bad_reviews` \* | Số lần bị 1–2 sao trong 10 đánh giá đầu | Kiểm tra lại hàng |
| Người bán | `seller_order_drop` | Người bán đang mất bao nhiêu đơn | Gọi hỏi lý do |
| | `seller_first_30d_orders` | Người bán mới có bao nhiêu đơn trong 30 ngày đầu | Hỗ trợ người bán mới ít đơn |
| | `seller_prior_bad_rate` \* | Người bán hay bị chê không | Nhắc người bán, tạm ngừng quảng cáo |
