# Cách chọn signal

Người tổng hợp: Phạm Thị Hồng Ngọc. Cập nhật: 29/12/2026.

Olist là sàn bán hàng online ở Brazil. Nhóm dùng dữ liệu gần 100 nghìn đơn, từ 01/2017 đến 08/2018, để tạo các **signal**: những chỉ số giúp Sales, Marketing và DA quyết định nên làm gì. Các signal cùng nói về một đối tượng được gom thành một **profiling** (hồ sơ).

Nhóm xem xét 119 đề xuất và chốt **15 signal, thuộc 4 profiling**.

| Quyết định | Số lượng | Ý nghĩa |
|---|---:|---|
| Giữ | 15 | Dùng chính thức |
| Gộp | 30 | Trùng ý với một signal được giữ |
| Loại | 30 | Không giúp ra quyết định hoặc số liệu không ủng hộ |
| Để dành | 44 | Có ích nhưng chưa cần trong bộ chính |

## 1. Đề xuất ban đầu

Bản kế hoạch ngày 23/12 có 20 signal, tất cả đều nói về khách hàng. Các đề xuất còn lại đến từ phần phân tích dữ liệu của Diệp, Long, Ngọc và Quốc.

Khi phân tích, nhóm thấy chỉ nhìn vào khách hàng là chưa đủ:

- **97,87% khách chỉ mua một lần.** Vì vậy nhiều chỉ số về lịch sử mua gần như trùng nhau. Ví dụ, với khách mua một lần, tổng chi tiêu cũng chính là giá trị đơn trung bình.
- **Nhiều quyết định không nằm ở khách hàng.** Sàn còn cần biết đơn nào dễ trễ, món nào nên quảng cáo và người bán nào cần hỗ trợ.

Nhóm vì thế mở rộng sang đơn hàng, sản phẩm và người bán.

## 2. Tiêu chí chọn

Một signal phải có ích cho công việc. Nếu dùng để dự đoán, signal còn phải được số liệu ủng hộ.

| Tiêu chí | Câu hỏi kiểm tra | Ví dụ giữ | Ví dụ loại |
|---|---|---|---|
| Nghiệp vụ | Biết signal này thì Sales, Marketing hoặc DA có làm khác đi không? | `customer_status` cho biết khách nào cần chăm sóc, khách nào mời mua lại được | Số ảnh sản phẩm: sản phẩm 1 ảnh có tỷ lệ mua lại cao hơn, nhưng do loại hàng chứ không do ảnh |
| Thống kê | Signal có liên quan tới điều cần đoán, ở cả năm 2017 và 2018 không? | `seller_first_30d_orders` phân biệt tốt người bán sẽ ngừng có đơn ở cả hai năm | Tỷ lệ người bán gửi hàng muộn: sang 2018 gần như không còn giúp đoán đơn trễ |

Mức liên quan được đo bằng **AUC**: 0,5 là đoán mò, 1 là đoán đúng hết. Mỗi signal đoán một việc khác nhau, nên không so AUC giữa các signal.

Nếu hai signal nói cùng một điều, nhóm giữ cái rõ hơn. Khi kiểm tra, nhóm chỉ dùng thông tin đã có tại thời điểm cần đoán.

## 3. 15 signal được giữ

Số khách, sản phẩm và người bán dưới đây tính tại ngày 31/08/2018.

### Khách hàng

| Signal | Cho biết | Vì sao giữ | AUC 2017 / 2018 | Dùng để |
|---|---|---|---|---|
| `monetary_total` | Tổng tiền khách đã mua | 10% khách chi nhiều nhất (từ 280 BRL) mang về 41,10% doanh thu | Chọn theo nghiệp vụ | Ưu tiên khách chi nhiều |
| `customer_sector` | Khách hay mua ngành nào | Khi mua lại, 48,83% khách chọn đúng ngành cũ; nếu chọn ngẫu nhiên chỉ 15,13% | 0,77 / 0,69 | Gợi ý món cùng ngành |
| `installment_preference` | Khách thích trả góp hay trả một lần | 46,61% khách từng góp từ 6 kỳ sẽ góp dài lại ở lần sau; khách trả thẻ một lần chỉ 11,61% | 0,76 / 0,74 | Ghi giá theo tháng hoặc giá trả một lần |
| `customer_status` | Khách cần chăm sóc, nên chờ hay mời lại được | Tách được 1.659 khách cần chăm sóc và 9.146 khách có thể mời lại | Chọn theo nghiệp vụ | Chọn lúc liên hệ |

### Đơn hàng

| Signal | Cho biết | Vì sao giữ | AUC 2017 / 2018 | Dùng để |
|---|---|---|---|---|
| `basket_type` \* | Đơn có mấy món, của mấy người bán | 47,20% đơn từ nhiều người bán bị 1–2 sao; đơn 1 món chỉ 11,25% | 0,56 / 0,57 | Hỏi khách đã nhận đủ hàng chưa |
| `region_late_risk` \* | Bang của khách có hay bị giao trễ không | Năm 2018, nhóm bang hay trễ có 13,20% đơn trễ; nhóm còn lại 5,65% | 0,60 / 0,56 | Hẹn ngày giao sát thực tế |
| `days_to_promise_at_handover` \* | Khi gửi hàng còn mấy ngày là tới hẹn | Còn tối đa 3 ngày thì 49,23% đơn giao trễ; còn hơn 7 ngày chỉ 6,25% | 0,59 / 0,58 | Báo khách khi đơn sắp trễ |

### Sản phẩm

| Signal | Cho biết | Vì sao giữ | AUC 2017 / 2018 | Dùng để |
|---|---|---|---|---|
| `product_recent_orders` | Món bán được bao nhiêu đơn trong 4 tuần gần nhất | 72,10% món có từ 10 đơn vẫn bán được ít nhất 5 đơn trong 4 tuần sau; món có 3–4 đơn chỉ 12,04% | 0,79 / 0,75 | Chọn món để quảng cáo |
| `product_growth` \* | Món bán chạy đang tăng hay chậm lại | Năm 2018, chỉ 32,50% món tăng mạnh nhất còn trong top 5% bán chạy ở kỳ sau; các món bán chạy khác là 52,82% | 0,58 / 0,63 | Tránh nhập quá nhiều món vừa tăng vọt |
| `category_growth` | Ngành đang tăng hay giảm | Năm 2018, 76,27% ngành tăng mạnh nhất vẫn cao hơn mức cũ sau 5–8 tuần; nhóm giảm mạnh nhất chỉ 17,24% | 0,77 / 0,74 | Chọn ngành để đẩy, tìm thêm người bán |
| `category_season` \* | Ngành bán chạy trước dịp lễ nào | Nước hoa tăng trước lễ tình nhân Brazil ở cả hai năm (1,31 và 1,20 lần) | Không đo | Chuẩn bị hàng trước lễ khoảng 3 tuần |
| `product_early_bad_reviews` \* | Số lần bị 1–2 sao trong 10 đánh giá đầu | Món bị từ 3 lần thì về sau vẫn có 14,43% đánh giá xấu; món không bị lần nào chỉ 5,49% | 0,57 / 0,58 | Kiểm tra lại hàng |

### Người bán

| Signal | Cho biết | Vì sao giữ | AUC 2017 / 2018 | Dùng để |
|---|---|---|---|---|
| `seller_order_drop` | Người bán đang mất bao nhiêu đơn | Người bán giảm từ một nửa số đơn: 66,39% vẫn mất ít nhất nửa số đơn trong 3 tháng sau; nhóm ổn định chỉ 22,26% | 0,77 / 0,76 | Sales gọi hỏi |
| `seller_first_30d_orders` | Người bán mới có bao nhiêu đơn trong 30 ngày đầu | Người bán chỉ có 1 đơn: 53,34% không có đơn trong 60 ngày sau; nhóm từ 10 đơn chỉ 2,76% | 0,73 / 0,77 | Hỗ trợ người bán mới ít đơn |
| `seller_prior_bad_rate` \* | Người bán hay bị chê không | Người bán từng bị chê trên 30%: 27,12% đơn mới bị 1–2 sao; nhóm dưới 10% là 11,84% | 0,56 / 0,57 | Nhắc người bán, tạm ngừng quảng cáo |

\* Tín hiệu còn yếu (AUC dưới 0,65 ở ít nhất một năm), chỉ nên dùng để nhắc hoặc cảnh báo. Riêng `category_season` có dấu này vì các dịp lễ cuối năm mới có dữ liệu một năm.

## 4. Gom thành 4 profiling

Mỗi signal chỉ cho biết một mặt. Ghép các signal của cùng một đối tượng sẽ trả lời được câu hỏi công việc.

| Profiling | Mỗi dòng là | Trả lời câu hỏi | Ví dụ |
|---|---|---|---|
| Khách hàng | Một khách (94.703) | Liên hệ lúc nào, mời món gì, ghi giá ra sao? | Khách mua chăn ga 158 BRL, góp 8 kỳ, nhận hàng 25 ngày trước và không gặp lỗi: mời món trang trí 100 BRL, ghi "khoảng 12,5 BRL/tháng" |
| Đơn hàng | Một đơn (97.905) | Đơn nào dễ trễ hoặc giao thiếu? | Đơn của 2 người bán: hỏi khách đã nhận đủ hai kiện chưa, trước khi khách chấm điểm |
| Sản phẩm | Một sản phẩm (32.578) | Món nào nên đẩy, món nào nên dừng? | Món bán chạy, ngành đang tăng, ít bị chê: quảng cáo. Món nhiều đánh giá xấu: kiểm tra lại hàng |
| Người bán | Một người bán (3.029) | Ai cần hỗ trợ, ai cần nhắc? | Người bán thường có 10 đơn/tháng, tháng này còn 4: Sales gọi hỏi lý do |

Bốn hồ sơ cũng dùng chung được với nhau. Để mời khách mua lại, Marketing lấy khách có thể mời lại, tìm món cùng ngành đang bán tốt, rồi bỏ món hoặc người bán hay bị chê. Thử với 9.146 khách có thể mời lại, 8.873 khách (97,02%) tìm được món phù hợp.

## 5. Đề xuất không đưa vào bộ chính

### Gộp: 30 đề xuất

Các đề xuất này đo cùng một điều với signal được giữ.

| Gộp vào | Đề xuất | Lý do |
|---|---|---|
| `monetary_total` | `value_tier`, `pg1_gmv_quartile` | Chỉ chia tổng chi tiêu thành các bậc |
| `customer_sector` | `favorite_category`, `main_category_group`, `customer_sector` (bản 9 nhóm), `cat_archetype` / `is_gateway_category` | Cùng nói về ngành khách mua. Bản 12 nhóm phân biệt khách rõ hơn bản 9 nhóm |
| `installment_preference` | `avg_installments`, `installment_habit`, `customer_profile`, `pg1_payment_archetype` / `payment_archetype`, `is_boleto` | Cùng nói về cách trả tiền |
| `customer_status` | `customer_status` (bản 5 trạng thái), `reoffer_window` | Cùng nói về thời điểm liên hệ khách |
| `basket_type` | `avg_items_per_order`, `first_order_item_count` / `first_order_items`, `multi_seller_order_rate`, `pg1_basket_archetype`, `is_bulk_buyer` | Cùng nói về số món và số người bán trong đơn |
| `region_late_risk` | `cross_state_order_rate`, `geo_urban_tier`, `geo_macro_region`, `is_sp_state`, `is_remote_single_item` | Cùng nói về nơi giao. Tỷ lệ trễ của bang trả lời trực tiếp hơn |
| `product_growth` | `product_trend_ratio`, `product_profile` | Tên cũ, hoặc suy ra được từ số đơn và đà tăng |
| `category_season` | `category_occasion_lift` | Tên cũ |
| `seller_order_drop` | `seller_profile` | Đã tách thành người bán tụt đơn và người bán mới |
| `seller_prior_bad_rate` | `pg1_prior_seller_risk_tier`, `seller_prior_bad_eb10`, `seller.ontime_bad_rev_rate` | Các cách tính khác của tỷ lệ bị chê |

### Loại: 30 đề xuất

| Lý do | Đề xuất |
|---|---|
| **Không dẫn tới hành động hợp lý (3)** | `pg1_product_photos_tier`: số ảnh phản ánh loại hàng, không thể khuyên người bán bớt ảnh<br>`city_income`: trong cùng một vùng, giá trị đơn không tăng theo thu nhập của thành phố<br>Mô hình đoán từng khách có mua lại không: AUC cao nhất chỉ 0,58 |
| **Không ổn định giữa hai năm (3)** | `seller_handover_late_rate` (người bán gửi hàng muộn): AUC giảm từ 0,59 xuống 0,53<br>`monthly_parcela_tier` (tiền góp mỗi tháng): AUC giảm từ 0,55 xuống 0,50<br>Đà tăng của ngành trong 1 tháng: dao động quá nhiều, đã thay bằng `category_growth` |
| **Gần như không liên quan tới điều cần đoán (16)** | Về đơn hàng: `freight_to_price_ratio` / `freight_burden_1item` (tỷ lệ phí ship), `payday_wave_flag` (mua gần ngày lĩnh lương), `delivery_slack_tier` (giao sớm hơn hẹn), `approval_wait_tier` (thời gian chờ duyệt thanh toán), `shopping_clock_segment` (giờ mua), `installment_stretch_vs_cat` (góp dài hơn mức thường của ngành)<br>Về sản phẩm: `desc_len_tier` (độ dài mô tả), `weight_tier` (cân nặng), `sector × spend_band` (ngành kết hợp mức chi), `pg1_prior_cat_risk_tier` (tỷ lệ đánh giá xấu của ngành)<br>Về người bán: `seller_sku_breadth_tier` (số mặt hàng), `log1p_orders_60d` (số đơn 60 ngày), `seller_prior_avg_rev_tier` (điểm trung bình), `seller_prior_orders_tier` (tổng số đơn)<br>Về bình luận: `voc_gift_flag` (có nhắc tới quà tặng), `voc_complaint_topic` (chủ đề phàn nàn, bản đầu) |
| **Quá hiếm (3)** | `split_tender_flag` (trả bằng nhiều cách, 2,53%), `inst_overpay_flag` (trả góp dư tiền, 0,34%), `has_score_text_mismatch` (điểm sao trái với lời bình) |
| **Trùng với signal đã có (2)** | `zip3_density_2017_tier` không thêm thông tin so với `region_late_risk`<br>`seller_trust_tier_n10` trùng với `seller_prior_bad_rate` |
| **Kết quả dễ gây hiểu sai (3)** | Gộp 8 đặc điểm từ bình luận vào mô hình: tốt trên dữ liệu cũ nhưng kém hơn trên dữ liệu mới<br>Cho rằng tuần tăng đơn làm người bán gửi trễ: khi so với mức thường ngày của chính họ thì gần như không khác, trừ Black Friday<br>Coi đơn dùng `voucher` là dễ huỷ: tỷ lệ huỷ chỉ tăng vọt trong 08/2018 (38,93%, trước đó 1,09%), nhiều khả năng do lỗi dữ liệu |

### Để dành: 44 đề xuất

Các chỉ số này vẫn có ích khi kiểm tra dữ liệu hoặc trả lời câu hỏi riêng lẻ.

| Nhóm | Dùng khi | Đề xuất |
|---|---|---|
| Chỉ số khách hàng cơ bản (15) | Làm báo cáo, hoặc áp dụng cho sàn có nhiều khách mua lại hơn | `recency_days`, `frequency_orders`, `is_repeat_customer`, `customer_tenure_days`, `avg_days_between_orders`, `lifecycle_stage`, `rfm_segment`, `avg_order_value`, `avg_review_score`, `last_review_score`, `late_delivery_rate`, `avg_delivery_days`, `cancel_rate`, `category_diversity`, `preferred_payment_type` |
| Hành vi ở đơn đầu và khoảng cách giao (13) | Thử nghiệm cách mời khách mua lại | `replenishability_proxy`, `buyer_type_proxy`, `pg1_price_tier_in_category`, `review_response_speed_tier`, `voc_engagement_tier`, `voc_repeat_intent_flag`, `repeat_approach_tier_delivery`, `repeat_approach_tier_post_review`, `canceled_first_order_recovery_flag`, `seller_customer_km_tier`, `pg1_sku_rolling90d_hot`, `pg1_seller_cat_breadth_tier`, `silent_friction_risk_tier` |
| Nội dung đánh giá và lỗi giao hàng (6) | Tìm hiểu khách phàn nàn vì điều gì | `pg1_delivery_fault_owner`, `voc_complaint_root_cause`, `voc_praise_driver`, `was_surveyed_before_delivery`, `had_score_revision`, `comment_rate` |
| Mùa vụ, nguồn cung, giá và phí ship (10) | Giải thích biến động bất thường, phân tích giá hoặc phí ship | `acq_cohort`, `truck_strike_flag`, `checkout_zombie_leakage`, `category_seller_hhi`, `good_small_seller`, `multi_item_freight_ratio`, `discount_elasticity`, `city_penetration_per_1k_hh`, `product_first_30d_orders`, `cat.bad_rev_pct` & `n_categories` |

## 6. Giới hạn

- **Không có lợi nhuận và thông tin cá nhân.** Dữ liệu không có giá vốn, tuổi, giới tính hay hành vi xem hàng. `monetary_total` là doanh thu, không phải lợi nhuận.
- **Không biết người bán đã nghỉ hẳn chưa.** Dữ liệu chỉ cho thấy họ không có đơn trong một khoảng thời gian.
- **Dịp lễ cuối năm mới có dữ liệu một năm.** Cần thêm một năm để xác nhận kết quả của Ngày Thiếu nhi, Black Friday và Giáng sinh.
- **Các con số chỉ cho thấy mối liên quan, chưa chứng minh nguyên nhân.** Khi chạy chiến dịch thật, cần giữ lại một nhóm khách không tác động để so sánh hiệu quả.
