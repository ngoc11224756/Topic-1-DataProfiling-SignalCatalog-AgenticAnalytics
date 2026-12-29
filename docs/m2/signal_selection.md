# Phương Pháp Chọn Signal, Sổ Quyết Định 119 Ứng Viên & Kiến Trúc 4 Profiling

> **Người tổng hợp:** Phạm Thị Hồng Ngọc  
> **Cập nhật:** 29/12/2026 · **Ngày mốc chống rò rỉ:** `as_of_date = 2018-08-31` *(cửa sổ dữ liệu `2017-01-01` – `2018-08-31`)*  
> **Đồng bộ một nguồn duy nhất với:** [signal_catalog.md](signal_catalog.md) · [plan_m2.md](plan_m2.md) · [03_m2_eda_signals_consolidated.ipynb](../../notebooks/03_m2_eda_signals_consolidated.ipynb) · [gold_signals.py](../../src/pipeline/gold_signals.py)

Tài liệu này trả lời trọn vẹn 3 câu hỏi cốt lõi của giai đoạn M2: **(1) Nhóm đã đề xuất những tín hiệu nào**, **(2) Giữ, gộp, loại hay gác lại từng tín hiệu vì sao**, và **(3) 15 signal chính thức được gom thành 4 profiling như thế nào để hành động trong thực tế**.

---

## Tóm tắt nhanh (Phễu sàng lọc 119 → 15)

| Nhóm quyết định | Số lượng | Vai trò trong hệ thống |
|---|---:|---|
| **`KEEP` — GIỮ (chính thức)** | **15** | 15 signal active nạp vào 4 bảng `gold.*`, tạo thành **4 Profiling** (`Khách hàng: 4`, `Đơn hàng: 3`, `Sản phẩm: 5`, `Người bán: 3`) |
| **`MERGED` — GỘP** | **30** | Biến tiền thân, tên gọi cũ hoặc biến trùng nghĩa/tương quan cao đã hợp nhất vào 15 signal chính |
| **`DISMISSED` — LOẠI** | **30** | Ứng viên bị loại dứt điểm do không hành động được, phẳng thống kê, đảo chiều drift `2017 → 2018`, quá khớp hoặc lỗi dữ liệu cục bộ |
| **`DEFERRED` — GÁC LẠI** | **44** | Chỉ số mô tả, cảnh báo DQ (M3) và câu hỏi ad-hoc (M4) lưu trữ tại [`notebooks/team/`](../../notebooks/team/README.md) để Agent M4 tham chiếu |
| **Tổng cộng** | **119** | **Khớp 1–1 toàn bộ nguồn đề xuất M2 (không trùng lặp, không bỏ sót)** |

---

## 1. Vì sao chuyển sang 15 signal trên 4 profiling & Quy trình tuyển chọn

### 1.1 Bối cảnh bài toán Olist (lý do đổi từ 20 signal cấp khách sang 15 signal · 4 profiling)
Ở bản nháp ngày 23/12, nhóm đề xuất **20 signal đều ở cấp khách hàng** (xoay quanh RFM và lịch sử mua lặp lại). Qua vòng EDA chuyên sâu trên tầng Silver (`93.039` khách có đơn giao hợp lệ `PG1`), nhóm xác định 2 đặc thù quyết định:
1. **97,87% khách hàng chỉ mua đúng 1 lần thực** (chỉ `1.981` khách = `2,13%` có `>= 2` lần mua sau gộp đơn `<= 24 giờ`), khiến nhiều cặp chỉ số lịch sử bị trùng gần tuyệt đối (`|ρ| >= 0,95`, như `frequency_orders ↔ is_repeat_customer`, `monetary_total ↔ avg_order_value`, `recency_days ↔ customer_tenure_days`, `avg_review_score ↔ last_review_score`).
2. **Quyết định của sàn thương mại điện tử không chỉ nằm ở khách hàng**, mà cần nối liền 4 đối tượng: **Khách hàng** (liên hệ ai, mời gì, ghi giá sao) · **Đơn hàng** (đơn nào dễ trễ/thiếu kiện để báo trước) · **Sản phẩm** (món/ngành nào nên đẩy, nhập thận trọng hay kiểm tra chất lượng) · **Người bán** (shop nào mới tốt cần ươm mầm, đang tụt đơn hay hay bị chê).

Vì vậy ngày 29/12, nhóm chuyển sang **15 signal trên 4 profiling** (tinh gọn, hành động được ngay từ đơn đầu tiên), đồng thời vẫn **gác lại 44 chỉ số mô tả** (gồm các chỉ số RFM/lặp lại của bộ 20 cũ) làm tài liệu tham chiếu cho M3 DQ và Agent M4.

### 1.2 Quy trình tuyển chọn 2 cổng kiểm định (5 bước)
Mỗi ứng viên phải vượt qua **2 cổng kiểm định** theo trình tự:

| Cổng / Bước | Cách kiểm tra | Ví dụ GIỮ | Ví dụ LOẠI |
|---|---|---|---|
| **Cổng 1 · Nghiệp vụ** *(Business Actionability)* | Đóng vai **Marketing, CSKH, Sales**: biết giá trị của signal này thì có làm khác đi không? Gắn thẳng với một hành động cụ thể. | `customer_status`: biết ngay ai cần CSKH (`1.659`), ai nên chờ (`4.874`), ai đủ điều kiện mời lại (`9.146`) tại `31/08/2018`. | `pg1_product_photos_tier`: `1 ảnh` có tỷ lệ lặp 180d cao hơn `4+ ảnh` (`2,05%` vs `1,57%`), nhưng thực chất chỉ là "bóng" ngành hàng tiêu dùng vs đồ bền — không thể khuyên shop bớt ảnh. |
| **Cổng 2 · Thống kê & Độ bền theo năm** *(2017 vs 2018, chống rò rỉ)* | Gắn **target cần đoán** rõ ràng, đo độ phân tách **AUC** *(0,5 = đoán mò → 1,0 = đoán đúng hết)* độc lập ở cả **2017** và **2018** theo thiết kế *point-in-time / out-of-time*. Hai biến trùng nghĩa hoặc tương quan mạnh thì chỉ giữ biến mạnh hơn, trực diện hơn. | `seller_first_30d_orders`: bền cả 2 năm (**AUC `0,7328 / 0,7662`**); shop 1 đơn/30d đầu có `53,34%` không có đơn trong 60d kế vs `2,76%` ở `>= 10` đơn. | `seller_handover_late_rate`: AUC dự báo giao trễ sụp từ `0,5853 (2017)` xuống `0,5348 (2018)`; AUC lặp 90d đảo chiều xuống `0,4790 (< 0,50)`. |

**3 quy ước minh bạch khi đọc kết quả tuyển chọn:**
- **Dấu `*` (cảnh báo / lưu ý):** Gắn cho **7 signal** có `AUC < 0,65` ở ít nhất một năm (`basket_type *`, `region_late_risk *`, `days_to_promise_at_handover *`, `product_growth *`, `product_early_bad_reviews *`, `seller_prior_bad_rate *`) — vẫn giữ vì là cờ cảnh báo rủi ro rất sắc trên nhóm mục tiêu hẹp — và `category_season *` (mới có 1 mùa cho dịp lễ cuối năm).
- **2 signal chọn thuần theo Nghiệp vụ:** `monetary_total` và `customer_status` phục vụ phân tầng VIP và điều phối CSKH/CRM, không dùng làm biến dự báo xác suất lặp lại đơn lẻ.
- **Không so chéo AUC khác target & không suy diễn nhân quả:** Mỗi dòng đo trên một target khác nhau nên luôn đọc kèm target, cỡ mẫu và chênh lệch/Lift; mọi con số là mối liên hệ quan sát (*"đi cùng"*, *"báo trước"*), chưa phải bằng chứng nhân quả A/B.

---

## 2. Nguồn đề xuất ban đầu (119 ứng viên đến từ đâu?)

Toàn bộ 119 ứng viên được tập hợp từ 5 nguồn phân tích độc lập của cả 4 thành viên trước khi hợp nhất trong [notebook 03](../../notebooks/03_m2_eda_signals_consolidated.ipynb):

| Nguồn đề xuất | Thành viên | Phạm vi phân tích & Số ứng viên đóng góp |
|---|---|---|
| `docs/m2/plan_m2.md` (bản 23/12) | Cả nhóm | **20 signal** cấp khách hàng (vòng đời, giá trị, trải nghiệm, sở thích thanh toán) |
| Đợt 1 · 12 Insight tầng Silver (`PR #16, #18, #19 → #20`) | Quốc, Diệp, Ngọc | **10 nhóm tín hiệu nền tảng**: lặp lại 24h, ngành hàng 12 nhóm, Top 10% VIP, nút thắt giao hàng, phí ship/khoảng cách, trả góp, huỷ đơn & từ khoá bình luận |
| Đợt 2 · Chân dung khách & NLP đánh giá (`PR #21 · NB04–07`) | Long | **17 Feature Card + 13 biến sàng lọc loại trừ + 8 biến NLP tiếng Bồ Đào Nha** (đo OOT `2017 → 2018 H1` chống rò rỉ, checkout/zombie leakage, HHI ngành) |
| Đợt 2 · Quyết định sàn, trạng thái & nguồn cung (`PR #22 · NB08–11`) | Quốc | **Nhóm tín hiệu 4 đối tượng**: trạng thái khách, bàn giao sát hẹn, động lượng sản phẩm, mùa vụ dịp lễ, sụt đơn & 30 ngày đầu người bán, độ co giãn giá & thu nhập thành phố |
| Đợt 2 · Profiling 3 thực thể & Bản đồ tương quan (`ngoc_05`) | Ngọc | **Ma trận tương quan Spearman 23 signal** (phát hiện 5 cặp `|ρ| >= 0,95`), chân dung 3 thực thể (Khách × Shop × Danh mục) và bản đồ feature cho 4 bài toán ML |

---

## 3. Sổ quyết định chi tiết: GIỮ · GỘP · LOẠI · GÁC LẠI

### 3.1 `KEEP (GIỮ)` — 15 Signal chính thức (4 Profiling)

*Chi tiết công thức SQL, xử lý `null`, đối tượng mới và mã lỗi M1 liên quan xem tại [signal_catalog.md](signal_catalog.md).*

| # | Profiling | Signal (`snake_case`) | Cấp độ (Grain) | Tiêu chí giữ | Target & Bằng chứng thực nghiệm (`as_of_date = 2018-08-31`) | AUC `2017 / 2018` | Quyết định vận hành |
|---:|---|---|---|---|---|---|---|
| 1 | **Khách hàng** | `monetary_total` | `customer_unique_id` | **Nghiệp vụ** | Top 10% (`>= 279,99 BRL`) tạo **41,10% GMV**, nhưng `93,35%` chỉ mua 1 lần; lặp lại 180d phẳng (`1,70%–1,84%`) | *(Không dùng dự báo: `0,50 / 0,51`)* | Phân tầng VIP, ưu tiên chăm sóc khách chi nhiều *(GMV ≠ lợi nhuận)* |
| 2 | **Khách hàng** | `customer_sector` | `customer_unique_id` | Nghiệp vụ + Thống kê | 12 nhóm ngành (`n = 1.927` cặp lặp): **48,83%** mua lại đúng ngành cũ vs **15,13%** ngẫu nhiên (**lift `3,23×`**) | **`0,7704 / 0,6941`** *(OvR `0,75 / 0,67`)* | Gợi ý sản phẩm cùng ngành quan tâm *(tách riêng `unknown` `1,30%` GMV)* |
| 3 | **Khách hàng** | `installment_preference` | `customer_unique_id` | Nghiệp vụ + Thống kê | Thẻ `cc_6plus` chiếm `16,10%` đơn, **32,00% GMV** (`~23,05 BRL/tháng`); **46,61%** tiếp tục góp `>= 6` kỳ vs `11,61%` (`cc_1x`), `4,86%` (`boleto`) | **`0,7576 / 0,7420`** | Chọn cách niêm yết giá (giá/tháng cho góp dài, trả thẳng cho `cc_1x`, nhắc `boleto`) |
| 4 | **Khách hàng** | `customer_status` | `customer_unique_id` | **Nghiệp vụ** | 4 trạng thái chống leak (`94.703` khách): `needs_care` (**1.659**) · `wait` (**4.874**) · `ready_to_reoffer` (**9.146**) · `dormant` (**79.024**) | *(Máy trạng thái)* | Chặn quảng cáo khách vừa gặp sự cố; mời lại đúng cửa sổ `14–60` ngày sau giao |
| 5 | **Đơn hàng** | `basket_type *` | `order_id` | Nghiệp vụ + Cảnh báo `*` | Đơn `multi_seller` (`1,32%` đơn) bị **47,20%** `1–2★` (giao đúng hẹn vẫn **46,78%**) vs `11,25%` ở `1_item` (**~4,2×**) | `0,5592 / 0,5667` *(đúng hẹn `0,58 / 0,61`)* | Chủ động nhắn hỏi *"đã nhận đủ kiện chưa?"* với đơn tách nhiều người bán |
| 6 | **Đơn hàng** | `region_late_risk *` | `order_id` | Nghiệp vụ + Cảnh báo `*` | Nửa bang rủi ro cao (nền 2017) trễ **10,03% / 13,20%** vs **3,79% / 5,65%** nửa thấp; EB `m=20` trước tháng đặt: **7,49% / 13,08%** vs **4,44% / 5,47%** | `0,6036 / 0,5610` *(OOT `0,6146`)* | Cộng biên dự phòng ngày hẹn giao tuyến xa; theo dõi cú sốc vận chuyển theo tháng |
| 7 | **Đơn hàng** | `days_to_promise_at_handover *` | `order_id` | Nghiệp vụ + Cảnh báo `*` | Bàn giao hãng vận chuyển khi còn `<= 3` ngày tới hạn hẹn: **49,23%** giao trễ (`2017-06+`; toàn kỳ **50,81%**) vs **6,25%** khi còn `> 7` ngày | `0,5915 / 0,5847` *(toàn kỳ `0,61 / 0,58`)* | Cảnh báo sắp trễ ngay lúc bàn giao, ưu tiên điều vận & báo trước cho khách |
| 8 | **Sản phẩm** | `product_recent_orders` | `product_id` | Nghiệp vụ + Thống kê | Đạt `>= 10` đơn/28d: **72,10%** kỳ sau vẫn bán `>= 5` đơn (`78,58%` lọt top 5%) vs `12,04%` ở `3–4` đơn. `31/08`: **28** hot, **101** steady | **`0,7920 / 0,7506`** | Chọn sản phẩm đủ sức cầu để chạy quảng cáo và đưa vào danh sách mời mua lại |
| 9 | **Sản phẩm** | `product_growth *` | `product_id` | Nghiệp vụ + Cảnh báo `*` | Trong top 5% bán chạy, nhóm 25% tăng nóng nhất chỉ trụ lại top 5% kỳ sau **37,92% / 32,50%** vs **48,05% / 52,82%** nhóm bán đều *(đảo chiều trung bình)* | `0,5784 / 0,6275` *(loại lễ/đình công `0,59 / 0,64`)* | Đẩy hiển thị khi đang lên nhưng nhập kho thận trọng (~60% mức đỉnh) |
| 10 | **Sản phẩm** | `category_growth` | `category_en` → `product_id` | Nghiệp vụ + Thống kê | Top 25% danh mục tăng thị phần nhanh giữ trên nền ở tuần 5–8 đạt **71,43% / 76,27%** (tuần 1–8: `74,60% / 86,44%`) vs `15,87% / 17,24%` nhóm cuối | **`0,7710 / 0,7439`** *(w1–8 `0,79 / 0,79`)* | Phân bổ ngân sách trung hạn & mở rộng nhà bán cho ngành đang tăng thực chất |
| 11 | **Sản phẩm** | `category_season *` | `category_en` → `product_id` | Nghiệp vụ + 1 mùa `*` | Cửa sổ 3 tuần trước lễ (dừng trước 5d): `perfumery` Valentine `12/06` lặp **2 năm** (`1,31× / 1,20×`); Thiếu nhi, BF (`4,20×` sàn), Noel mới có **1 mùa** | *(Kiểm định `z-score` & lặp mùa)* | Lên kế hoạch hàng và chiến dịch trước dịp lễ 3–4 tuần |
| 12 | **Sản phẩm** | `product_early_bad_reviews *` | `product_id` | Nghiệp vụ + Cảnh báo `*` | Đơn 1 món đúng hẹn (sau đánh giá #10): bị `>= 3/10` xấu tiếp tục nhận **14,43%** xấu về sau vs **5,49%** ở `0/10` (**2,63×**). `31/08`: **23** SP bán 4w (`87` toàn kỳ) | `0,5713 / 0,5844` *(cấp SP `0,6905`)* | Tạm dừng quảng cáo và kiểm tra chất lượng / mô tả ngay sau 10 đánh giá đầu |
| 13 | **Người bán** | `seller_order_drop` | `seller_id` | Nghiệp vụ + Thống kê | Shop nền `>= 5` đơn/tháng sụt `>= 50%`: **66,39%** mất nửa đơn sau 3 tháng (giữ `42,30%` doanh thu) vs `22,26%` ổn định. `31/08`: **67–71** shop sụt | **`0,7728 / 0,7603`** *(tách nền `~0,70`)* | Sales gọi hỏi lý do thực tế và hỗ trợ giữ người bán lớn đang mất đà |
| 14 | **Người bán** | `seller_first_30d_orders` | `seller_id` | Nghiệp vụ + Thống kê | Shop mới chỉ `1` đơn/30d đầu: **53,34%** không có đơn trong 60d kế (`38,42%` trong 150d) vs **2,76%** (`0,92%`) ở `>= 10` đơn. `31/08`: **25** shop mới tốt | **`0,7328 / 0,7662`** | Hỗ trợ vận hành sớm cho shop mới ít đơn và ươm mầm shop khởi đầu tốt (`>= 10` đơn) |
| 15 | **Người bán** | `seller_prior_bad_rate *` | `seller_id` | Nghiệp vụ + Cảnh báo `*` | Lịch sử `1–2★` trước ngày mua (`n >= 10`): shop `> 30%` có **27,12%** đơn mới bị `1–2★` vs **11,84%** ở `< 10%` (1 shop: `26,97%` vs `11,12%`). `31/08`: **126** shop active 28d `>= 20%` | `0,5642 / 0,5651` *(1 shop `0,57 / 0,56`)* | Nhắc nhở người bán, tạm dừng quảng cáo & lọc khi chọn người bán thay thế |

---

### 3.2 `MERGED (GỘP)` — 30 Biến tiền thân / trùng lặp đã hợp nhất vào 15 Signal chính

Để tránh trùng lặp cột trong Gold và giảm đa cộng tuyến khi dùng cho mô hình hoặc Agent, **30 biến** đề xuất từ các nhánh khác nhau đã được gộp gọn theo đúng nghĩa nghiệp vụ:

| Signal đích (`GIỮ`) | Các biến đã gộp vào (tổng 30 biến) | Lý do gộp & Chuẩn hoá |
|---|---|---|
| **#1 `monetary_total`** *(2)* | `value_tier`, `pg1_gmv_quartile` | Đều là phân bậc cắt trực tiếp từ `monetary_total` theo ngưỡng động; giữ 1 biến gốc để không lưu trùng. |
| **#2 `customer_sector`** *(4)* | `favorite_category`, `main_category_group` (12 nhóm), `customer_sector` (bản 9 nhóm NB05), `cat_archetype` / `is_gateway_category` | 74 danh mục gốc quá thưa trên `1.981` khách mua lại; bản **12 nhóm NB03** sắc nét hơn bản 9 nhóm (`lift 3,23×` vs `2,70×`, AUC `0,7209` vs `0,7195`). |
| **#3 `installment_preference`** *(5)* | `avg_installments`, `installment_habit`, `customer_profile` (6 hồ sơ NB10), `pg1_payment_archetype` / `payment_archetype`, `is_boleto` | Hợp nhất số kỳ trung bình, cờ `boleto` và các nhãn thanh toán thành 1 biến hành vi 5 bậc (`cc_6plus`, `cc_2_5x`, `cc_1x`, `boleto`, `other`) kèm cột phụ `last_monthly_payment`. |
| **#4 `customer_status`** *(2)* | `customer_status` (bản 5 trạng thái NB10), `reoffer_window` | Chuẩn hoá thành 4 trạng thái chống leak (`needs_care`, `wait`, `ready_to_reoffer`, `dormant`) + cột phụ `days_since_delivery`; giữ kèm bản mở rộng `customer_status_7` trong NB03 để tham chiếu. |
| **#5 `basket_type *`** *(5)* | `avg_items_per_order`, `first_order_item_count` / `first_order_items`, `multi_seller_order_rate`, `pg1_basket_archetype`, `is_bulk_buyer` | `avg_items_per_order` trùng `|ρ| = 0,95` với số món đơn đầu; gộp toàn bộ thành biến cấp đơn `1_item` / `multi_item_same_seller` / `multi_seller` để tách rõ lỗi tách kiện nhiều shop. |
| **#6 `region_late_risk *`** *(5)* | `cross_state_order_rate`, `geo_urban_tier`, `geo_macro_region`, `is_sp_state`, `is_remote_single_item` | Các biến địa lý rời rạc (nội/xuyên bang, 5 vùng, thủ phủ, bang SP) được thống nhất thành rủi ro giao trễ định lượng theo từng bang (EB `m = 20`). |
| **#9 `product_growth *`** *(2)* | `product_trend_ratio`, `product_profile` | Chuẩn hoá tên từ `product_trend_ratio`; nhãn `rising / steady / hot` của `product_profile` sinh trực tiếp từ cặp `#8 + #9`. |
| **#11 `category_season *`** *(1)* | `category_occasion_lift` | Đổi tên chuẩn hoá cho chỉ số lift thị phần danh mục 3 tuần trước dịp lễ. |
| **#13 `seller_order_drop`** *(1)* | `seller_profile` | Nhãn tổng hợp `seller_profile` tách rạch ròi thành `#13` (shop cũ sụt đơn) và `#14` (shop mới 30 ngày đầu). |
| **#15 `seller_prior_bad_rate *`** *(3)* | `pg1_prior_seller_risk_tier`, `seller_prior_bad_eb10`, `seller.ontime_bad_rev_rate` | Hợp nhất các phiên bản tính tỷ lệ `1–2★` của shop về 1 thước đo chống leak duy nhất ở cấp `seller_id`. |

---

### 3.3 `DISMISSED (LOẠI)` — 30 Ứng viên bị loại (4 nhóm lý do)

Toàn bộ **30 ứng viên** dưới đây bị loại khỏi bộ signal chính thức kèm bằng chứng thực nghiệm cụ thể:

#### Nhóm A · Không hành động được / Ảo giác proxy & Trần dữ liệu (3 biến)
| # | Ứng viên bị loại | Nguồn | Bằng chứng & Lý do loại |
|---:|---|---|---|
| 1 | `pg1_product_photos_tier` | PR #21 NB05/07 | `1 ảnh` lặp 180d `2,05%` vs `4+ ảnh` `1,57%`, nhưng `1 ảnh` lệch về hàng thiết yếu (`bed_bath_table 14,31%`, `health_beauty 10,28%`). Là proxy loại hàng, không thể khuyên shop xoá ảnh. |
| 2 | `city_income` vs AOV | PR #22 NB09 | Trong cùng vùng địa lý, AOV phẳng theo thu nhập thành phố (vùng xa thu nhập thấp `169 BRL` vs cao `145 BRL`). Loại để tránh ngụy biện sinh thái (*ecological fallacy*). |
| 3 | Mô hình dự báo nhị phân cá nhân `PG1 → PG2` | PR #21 NB05/07; PR #22 NB09 | Trần `AUC OOT ≈ 0,55–0,57` (tổ hợp tối đa `0,5832`) do thiếu clickstream/email/promo log. Không dùng dự đoán nhị phân từng cá nhân; chỉ dùng xếp hạng tương đối. |

#### Nhóm B · Drift / Đảo chiều qua thời gian `2017 → 2018` (3 biến)
| # | Ứng viên bị loại | Nguồn | Bằng chứng & Lý do loại |
|---:|---|---|---|
| 4 | `seller_handover_late_rate` *(và `seller_prior_late_ho_eb10`, `last_order_late_handover`)* | PR #18/#20; NB05; `ngoc_05` | AUC dự báo giao trễ sụp `0,5853 (2017) → 0,5348 (2018)`; AUC lặp 90d đảo chiều `0,5186 → 0,4790` (`OOT ΔAUC = -0,0096`). Cảnh báo bàn giao sát hạn đã có `#7` trực diện hơn. |
| 5 | `monthly_parcela_tier` *(và `monthly_budget`, `monthly_parcela_brl`)* | PR #21 NB05/07; PR #22; `ngoc_05` | Đứng đầu IV 180d (`0,0270`) nhưng AUC lặp 90d rơi từ `0,5480 (2017)` xuống `0,4966 (2018)` (`ΔAUC = -0,0074`). Loại khỏi chấm điểm; chỉ giữ cột phụ `last_monthly_payment` trong `#3` để lọc khoảng giá `0,5×–2,0×`. |
| 6 | Đà tăng trưởng danh mục ngắn hạn 1 tháng | PR #22 NB11 | Tương quan âm `r = -0,19` với biến động 4 tuần kế tiếp (nhiễu giật cục). Đã thay bằng `#10 category_growth` (thị phần giữ nền 8 tuần, AUC `0,77 / 0,74`). |

#### Nhóm C · Phẳng thống kê, nhiễu cấu trúc, dư thừa hoặc quá khớp (23 biến)
| # | Ứng viên bị loại | Bằng chứng định lượng & Lý do loại |
|---:|---|---|
| 7 | `freight_to_price_ratio` (#11 cũ) / `freight_burden_1item` | Trên `85.404` đơn 1 món đã giao: `AUC 1–2★ = 0,5014` (`10,72%–11,83%` phẳng); lặp 90d `ΔAUC = -0,0125`. Hiệu ứng thô bị nhiễu bởi giỏ nhiều món. |
| 8 | `payday_wave_flag` / `payday_window` | Lặp 180d phẳng (`1,72% / 1,96% / 1,70%`), `p90 = 0,7579`, `OOT ΔAUC = -0,0143` (kém nhất vòng sàng lọc). |
| 9 | `delivery_slack_tier` | Giao sớm hơn ngày hẹn hào phóng không tăng mua lại (`1–7d: 1,71%`, `8–14d: 1,89%`, `15+d: 1,78%`; `p180 = 0,4675`, `ΔAUC = -0,0136`). |
| 10 | `desc_len_tier` | Độ dài mô tả không liên quan lặp lại (`p180 = 0,6331`, `p90 = 0,6063`, `ΔAUC = -0,0070`). |
| 11 | `approval_wait_tier` | Thời gian chờ duyệt thanh toán không dự báo lặp lại (`p180 = 0,3634`, `ΔAUC = -0,0039`). |
| 12 | `weight_tier` / `avg_product_weight_g` | Không phân tách hành vi mua lại (`p180 = 0,3800`, `p90 = 0,7406`, `ΔAUC = +0,0017`). |
| 13 | `split_tender_flag` | Thanh toán ghép nhiều phương thức rất hiếm (`2,53%`) và phẳng (`p180 = 0,7117`). |
| 14 | `inst_overpay_flag` *(biến dự báo)* | Quá thưa (`0,34%`, `p180 = 0,3380`); chỉ giữ cờ Silver cho đối soát DQ M3. |
| 15 | `zip3_density_2017_tier` | Dư thừa hoàn toàn sau khi có `#6 region_late_risk *` (`ΔAUC = +0,000003`, `zip5 p180 = 0,7883`). |
| 16 | `seller_sku_breadth_tier` | Số lượng SKU của shop không cải thiện OOT (`p180 = 0,1708`, `ΔAUC = -0,0021`). |
| 17 | `sector × spend_band` | `0 / 9` nhóm ngành có ý nghĩa thống kê (`p = 0,4736–0,9729`). |
| 18 | `shopping_clock_segment` / `clock_late_night` | `p180 = 0,0684`, `p90 = 0,3354`; độ bền khung giờ lần 2 yếu (`41%` vs `30%` ngẫu nhiên). |
| 19 | Gói 8 cờ văn bản đánh giá nhồi chung vào ML | Quá khớp: in-sample tăng `+0,0052` nhưng OOT 90d sụt `-0,0216` (`t0_delivery`) và `-0,0079` (`t0_post_review`). |
| 20 | `installment_stretch_vs_cat` | Phẳng / âm trên sàng lọc OOT 90d, không vượt trên `#3`. |
| 21 | `log1p_orders_60d` *(cho lặp lại `PG1 → PG2`)* | Quy mô đơn 60d của shop không kéo khách quay lại (`OOT ΔAUC = -0,0038`). |
| 22 | `seller_trust_tier_n10` | Trùng với `#15` và không nâng AUC mua lại (`ΔAUC = -0,0003`). |
| 23 | `seller_prior_avg_rev_tier` | Điểm sao TB quá khứ của shop phẳng với mua lại (`p180 = 0,7324`, `IV = 0,0014`). |
| 24 | `seller_prior_orders_tier` | Tổng đơn lịch sử của shop phẳng với mua lại (`p180 = 0,8200`, `IV = 0,0010`). |
| 25 | `pg1_prior_cat_risk_tier` | Tỷ lệ xấu cấp danh mục không dự báo `PG1 → PG2` (`p180 = 0,2116`, `OR = 0,96`). |
| 26 | `voc_gift_flag` | Từ khoá quà tặng hoàn toàn phẳng (`p180 = 1,0000`, `IV = 0,0000`). |
| 27 | `voc_complaint_topic` *(regex đời đầu NB05)* | Phẳng (`p180 = 0,5499`); đã thay bằng bộ phân loại có kiểm soát phủ định (`voc_complaint_root_cause`). |
| 28 | `has_score_text_mismatch` | Lệch điểm sao – lời bình rất hiếm và phẳng (`1,65%` vs `1,69%`, `p180 = 1,0000`). |
| 29 | Quy kết tuần tăng đơn vọt → shop bàn giao trễ | Lệch chọn mẫu: nhìn gộp `14%` vs `7%`, nhưng so với nền của chính shop đó thì độ lệch `≈ 0` ngoài Black Friday. |

#### Nhóm D · Bất thường DQ cục bộ (1 biến)
| # | Ứng viên bị loại | Nguồn | Bằng chứng & Lý do loại |
|---:|---|---|---|
| 30 | Cờ rủi ro huỷ đơn `voucher` | PR #16/#20 NB03 #9 | Trước `2018-08`, tỷ lệ huỷ/hết hàng của `voucher` chỉ `1,09%` (thấp hơn thẻ `1,16%`, boleto `1,26%`); riêng tháng `08/2018` vọt `38,93%` (`51` đơn `0` món). Là sự cố dữ liệu tháng `08/2018`, không gắn nhãn rủi ro cho khách dùng voucher. |

---

### 3.4 `DEFERRED_FUTURE_AGENT (GÁC LẠI)` — 44 Chỉ số lưu trữ cho M3 DQ & Agent M4

Các chỉ số này **không sai**, nhưng chưa đưa vào 15 signal active (vì trùng lặp trên Olist 97,9% mua 1 lần, mang tính mô tả hậu kiểm, hoặc phục vụ riêng cho kiểm tra chất lượng M3 và câu hỏi ad-hoc M4). Toàn bộ code & số liệu được bảo toàn tại [`notebooks/team/`](../../notebooks/team/README.md):

| Nhóm mục đích tái sử dụng | Danh sách chỉ số gác lại (tổng 44) | Vai trò dự kiến ở M3 / M4 |
|---|---|---|
| **1. Bộ 15 chỉ số nền từ `plan_m2.md` cũ** *(15)* | `recency_days`, `frequency_orders`, `is_repeat_customer`, `customer_tenure_days`, `avg_days_between_orders`, `lifecycle_stage`, `rfm_segment`, `avg_order_value`, `avg_review_score`, `last_review_score`, `late_delivery_rate`, `avg_delivery_days`, `cancel_rate`, `category_diversity`, `preferred_payment_type` | Trả lời câu hỏi báo cáo kinh điển trên Agent M4 (*RFM, tỷ lệ quay lại 24h, ngưỡng churn `>180d`, thời gian giao Bắc–Nam*) và tái sử dụng khi áp sang sàn có tỷ lệ mua lại cao hơn. |
| **2. Tín hiệu CRM / Hành vi đơn đầu & Khoảng cách** *(13)* | `replenishability_proxy`, `buyer_type_proxy`, `pg1_price_tier_in_category`, `review_response_speed_tier`, `voc_engagement_tier`, `voc_repeat_intent_flag`, `repeat_approach_tier_delivery`, `repeat_approach_tier_post_review`, `canceled_first_order_recovery_flag`, `seller_customer_km_tier`, `pg1_sku_rolling90d_hot`, `pg1_seller_cat_breadth_tier`, `silent_friction_risk_tier` | Thử nghiệm A/B CRM có đối chứng, quy tắc từ chối pháp nhân B2B / thu nhập cá nhân cho Agent M4, và ứng viên nâng cấp khoảng cách km (`seller_customer_km_tier`, `ΔAUC = +0,0082`). |
| **3. Phân loại đánh giá VoC & Quy kết lỗi giao vận** *(6)* | `pg1_delivery_fault_owner`, `voc_complaint_root_cause`, `voc_praise_driver`, `was_surveyed_before_delivery`, `had_score_revision`, `comment_rate` | Điều phối vé CSKH đúng bộ phận (UX khảo sát sớm `25,18%`, SP `13,95%`, Shop `12,69%`, Vận chuyển `9,97%`), giám sát M3 DQ (`5.126` đơn khảo sát trước giao; `comment_rate` giảm `42,8% → 35,9%`). |
| **4. Bối cảnh mùa vụ, Rủi ro nguồn cung & Kinh tế đơn** *(10)* | `acq_cohort`, `truck_strike_flag`, `checkout_zombie_leakage`, `category_seller_hhi`, `good_small_seller`, `multi_item_freight_ratio`, `discount_elasticity`, `city_penetration_per_1k_hh`, `product_first_30d_orders`, `cat.bad_rev_pct` & `n_categories` | Loại trừ ngoại lai M3 (đình công `05/2018`), cảnh báo đơn treo (`544,2k BRL`), phân tích SPOF ngành hàng (`computers`, `office_furniture`) và mô phỏng chính sách phí ship/giảm giá trên Agent M4. |

---

## 4. Gom 15 Signal thành 4 Profiling & Cách ghép nối thực tế

### 4.1 Kiến trúc 4 bảng Profiling ở tầng Gold (`as_of_date = 2018-08-31`)

| Profiling | Bảng Gold | Số dòng tại `31/08/2018` | Signal thành phần | Ghép lại đọc ra được gì? |
|---|---|---:|---|---|
| **1. Khách hàng** | `gold.customer_signals` | **94.703** khách | `monetary_total`, `customer_sector`, `installment_preference`, `customer_status` | **Liên hệ lúc nào, mời món gì, ghi giá ra sao** (theo tháng hay trả thẳng) và tách nhóm cần CSKH khỏi nhóm mời lại. |
| **2. Đơn hàng** | `gold.order_signals` | **97.905** đơn | `basket_type *`, `region_late_risk *`, `days_to_promise_at_handover *` | **Đơn nào dễ trễ hoặc giao thiếu kiện** ngay từ lúc đặt và lúc bàn giao hãng vận chuyển để báo khách trước. |
| **3. Sản phẩm** | `gold.product_signals` | **32.578** sản phẩm | `product_recent_orders`, `product_growth *`, `category_growth`, `category_season *`, `product_early_bad_reviews *` | **Món nào nên đẩy quảng cáo, món nào nhập thận trọng, món nào phải dừng kiểm tra hàng** và ngành nào chuẩn bị trước dịp lễ. |
| **4. Người bán** | `gold.seller_signals` | **3.029** người bán | `seller_order_drop`, `seller_first_30d_orders`, `seller_prior_bad_rate *` | **Shop nào khởi đầu tốt cần ươm mầm, shop lớn nào đang tụt đơn cần Sales gọi hỏi, shop nào hay bị chê cần nhắc nhở.** |

### 4.2 Liên kết 4 Profiling qua Đơn hàng & 3 kịch bản hành động

```text
[4. Người bán]  +  [3. Sản phẩm]  ───►  [2. Đơn hàng]  ───►  [1. Khách hàng]
 (nguồn cung)       (danh mục)          (vận hành/giao)       (trạng thái & mời lại)
```

- **Marketing (ghép Hồ sơ Khách × Sản phẩm × Người bán):** Lọc `customer_status = 'ready_to_reoffer'` (`9.146` khách tại `31/08/2018`), lấy `customer_sector` + `installment_preference` (kèm `last_monthly_payment`), rồi ghép với rổ sản phẩm `product_recent_orders >= 5`, `product_early_bad_reviews < 3`, thuộc shop sạch `seller_prior_bad_rate < 0,20`.
  - *Kết quả thử ghép thực tế tại `31/08/2018`:* **8.188 / 9.146 khách (`89,53%`)** tìm được ít nhất 1 món cùng ngành, vừa khung ngân sách `0,5×–2,0×` từ `110` SP hot/steady (nâng lên **8.833 khách = `96,58%`** ở ngưỡng `>= 3` đơn/28d). Ví dụ: khách mua chăn ga `158 BRL`, góp `8` kỳ, nhận hàng `25` ngày trước không lỗi → mời món trang trí `100 BRL` đang bán đều, ghi *"khoảng 12,5 BRL/tháng"*.
- **CSKH & Vận hành (Hồ sơ Đơn hàng → Khách hàng):** Đơn `multi_seller` (`47,20%` bị `1–2★`) → nhắn hỏi *"bạn đã nhận đủ hai kiện chưa?"* trước khi khách chấm điểm. Đơn ghép đồng thời `days_to_promise_at_handover <= 3` và `region_late_risk = 'high_risk'` (ngoài `multi_seller`) có tỷ lệ trễ thực tế vọt lên **`82,73%`** (`62,14%` bị `1–2★`) → ưu tiên điều vận và chủ động báo khách trước.
- **Sales & Quản trị nguồn cung (Hồ sơ Người bán × Sản phẩm):** Nhóm shop lớn có `seller_order_drop >= 0,5` (`67–71` shop tại `31/08/2018`) → Sales gọi hỏi lý do trước khi mất nửa doanh thu trong 3 tháng tới; nhóm `seller_first_30d_orders >= 10` (`25` shop mới tốt) → hỗ trợ ảnh, tồn kho và ưu tiên hiển thị.

---

## 5. Giới hạn dữ liệu & Lưu ý chuyển giao sang M3 / M4

1. **Không có giá vốn (`COGS`), nhân khẩu học, mã thuế `CNPJ` hay log clickstream/email:** `monetary_total` là GMV (`SUM(price)`), không phải lợi nhuận; Agent M4 phải từ chối mọi câu hỏi về lợi nhuận, tuổi/giới tính, dự báo tương lai hay khẳng định pháp nhân B2B (xem đủ 16 quy tắc từ chối/làm rõ tại `plan_m2.md` §7 và NB03 §5.5).
2. **`orders_60d == 0` chỉ là proxy ngưng hoạt động gần đây:** Dữ liệu không có tồn kho hay lý do rời sàn, nên không khẳng định shop đã đóng cửa vĩnh viễn hay *"hết hàng"*.
3. **Tính mùa vụ mới có 1 chu kỳ cho các lễ cuối năm:** `category_season *` mới kiểm chứng được lặp 2 năm ở Valentine Brazil (`perfumery`); Ngày Thiếu nhi, Black Friday và Giáng sinh cần thêm dữ liệu năm thứ 2 để xác nhận.
4. **Dữ liệu quan sát — bắt buộc có nhóm đối chứng (`holdout`) khi chạy thật:** Mọi mức chênh lệch/Lift phản ánh tương quan lịch sử; khi triển khai chiến dịch mời lại hoặc gọi Sales, cần giữ nhóm đối chứng A/B để đo hiệu quả tăng thêm thực sự.
