# Playbook Chuyển đổi Lần 1 → Lần 2 (`~2%` Khách hàng Olist)

> **Mục tiêu tối ưu đã chốt:** Tối đa hoá **tỷ lệ chuyển đổi mua lần 2 (`Conversion Rate`)** bằng dữ liệu suy dẫn sạch hoàn toàn khỏi *target leakage*, kiểm chứng đa biến và ngoài thời gian (`2017 → 2018 H1`), vận hành được bằng **SQL thuần** mà không cần ML serving.
> **Bằng chứng số liệu:** [`notebooks/05_m2_first_to_second_purchase.ipynb`](../../notebooks/05_m2_first_to_second_purchase.ipynb) · [`results/m2_repeat_analysis_summary.json`](results/m2_repeat_analysis_summary.json) · [Đặc tả Signal Catalog](customer_profile_signals_proposal.md) · [Dashboard tương tác](figures/first_to_second_dashboard.html).

---

## 1. Tóm tắt Điều hành (Executive Summary)

Trên **93.040 khách hàng** có lần mua 1 giao hợp lệ (`01/2017 – 08/2018`, `as_of_date = 2018-08-31`; *đối chiếu NB06:* thêm `order_status = 'delivered'` cho `93.039` ở toàn kỳ và `73.081`/`72.812` ở 90d — chênh đúng 1 đơn `canceled` có ngày giao `2018-03-21`, `EDA-OLI-02-030`, không ảnh hưởng nhóm 180d `52.333`/`52.146`), chỉ có **1.981 khách (`2,13%`)** thực sự quay lại mua lần 2 (sau khi gộp đơn tách giỏ `<= 24 giờ`). Trên cửa sổ công bằng:
- **180 ngày (`giao <= 04/03/2018`):** `N = 52.333`, tỷ lệ nền **`1,79%`** (`939` khách). Nhánh sạch sau review: `N = 52.146`, nền **`1,69%`** (`879` khách).
- **90 ngày (`giao <= 02/06/2018`):** `N = 73.082`, tỷ lệ nền **`1,12%`** (`820` khách). Nhánh sạch sau review: `N = 72.813`, nền **`1,00%`** (`725` khách).
- **Khả dụng của mốc `t0_post_review`:** Trong `934` khách quay lại 180d có review, **`93,58%`** mua lần 2 **sau** khi trả lời đánh giá (chỉ **`6,42%`** mua trước review) — cho phép triển khai chiến lược CRM **2 giai đoạn nối tiếp** mà không mất tệp khách nóng.

### 3 Ngộ nhận bị Phá vỡ bởi Kiểm định Sạch

| Ngộ nhận cũ | Kết luận sai dễ mắc | Sự thật sau khi khử leakage & kiểm định đa biến |
|---|---|---|
| **#1: Khách mua đơn lần 1 giá cao dễ quay lại hơn** | Bản cũ của NB04 gom theo `monetary` tích luỹ mọi đơn → ảo tưởng `Credit Stretcher` quay lại `~4%` | Khi chỉ dùng **Lần mua 1 (`lan_mua == 1`)**, tứ phân vị GMV **phẳng hoàn toàn**: `Q1 = 1,80%`, `Q2 = 1,68%`, `Q3 = 1,83%`, `Q4 = 1,86%` (**OR đa biến của `gmv_q4_high` = `1,007`, `p = 0,929`**). Tín hiệu thật là **cấu trúc giỏ hàng** (`Multi_Seller_Or_Split_Cart` **`2,94%`**, `Same_SKU_Bulk_3Plus` **`2,90%`** vs `Single_Item` `1,73%`). |
| **#2: Gộp chung "khách B2B" thành 1 nhóm tiềm năng** | Gộp nội thất văn phòng, máy tính cùng khách mua sỉ tiêu hao | Hai nhóm **đối lập hoàn toàn**: **`B2B_Capex_Durable`** chỉ quay lại **`0,98%` (`0,54×` nền)**, trong khi **`Bulk_SameSKU_Replenisher`** (mua `>= 3` món cùng SKU ngoài nhóm B2B bền) quay lại **`3,08%` (`1,72×` nền)** — gấp **`3,16×`** nhau! |
| **#3: Giao trễ tự nó là nguyên nhân chính khiến khách bỏ đi** | Thấy nhóm đơn trễ có tỷ lệ quay lại thấp hơn khi xét đơn biến | Khi đưa **`voc_detractor`** (khách chấm 1–2★ **và viết chữ**) vào hồi quy đa biến, cờ giao trễ **`is_late_deliv` mất ý nghĩa (`OR = 0,925`, `p = 0,669`)**, trong khi `voc_detractor` gắn liền với xác suất quay lại thấp hơn (**`OR = 0,690`, `p = 0,0108`**). Giao trễ tương quan chủ yếu đi kèm với **cảm xúc bất mãn thực tế**! |

---

## 2. Bằng chứng Đa biến: Những Tín hiệu Độc lập Thật sự (Exact Wald Logistic Regression)

Mô hình 180 ngày (`t0_post_review`, `N = 52.146`, khử hoàn toàn trùng lặp biến và rò rỉ tương lai):

| Đặc trưng (so với nhóm tham chiếu) | Mốc khả dụng | Adjusted OR (180d) | 95% Wald CI | p-value | Ý nghĩa nghiệp vụ |
|---|---|---:|---:|---:|---|
| **`basket_bulk_3plus`** (mua `>= 3` món cùng SKU) | `t0_delivery` | **1,827** | [1,180 – 2,828] | `0,0068 **` | Mua bổ sung/dùng thường xuyên; tín hiệu mạnh nhất |
| **`basket_split_or_multiseller`** (tách giỏ `<=24h` / đa shop) | `t0_delivery` | **1,820** | [1,269 – 2,611] | `0,0011 **` | Sức mua đa nhu cầu ngay từ phiên đầu |
| **`sec_personal_care`** (sức khoẻ, làm đẹp, thực phẩm) | `t0_delivery` | **1,514** | [1,191 – 1,925] | `0,0007 ***` | Hàng tiêu hao có chu kỳ lặp tự nhiên |
| **`sec_home_living_diy`** (nhà cửa, nội thất, vườn, DIY) | `t0_delivery` | **1,437** | [1,175 – 1,758] | `0,0004 ***` | Hệ sinh thái mua nối tiếp (`Home-Nesting`) |
| **`rev_resp_12_72h`** *(mới phát hiện)* | `t0_post_review` | **1,430** | [1,218 – 1,678] | `< 0,0001 ***` | Proxy cực mạnh cho **mức độ mở/phản hồi kênh CRM** |
| **`geo_sp_capital`** (TP. São Paulo) | `t0_delivery` | **1,418** | [1,180 – 1,704] | `0,0002 ***` | Giao nhanh (`7 ngày`), mật độ nguồn cung lớn |
| **`geo_rj_capital`** (TP. Rio de Janeiro) | `t0_delivery` | **1,346** | [1,046 – 1,732] | `0,0209 *` | Cầu đô thị lớn dù giao trễ còn cao (`10,6%`) |
| **`sec_leisure_media`** (thể thao, sách, nhạc cụ) | `t0_delivery` | **1,343** | [1,071 – 1,684] | `0,0107 *` | Sở thích cá nhân ổn định |
| **`clock_late_night`** (T2–T6, 23–05h) | `t0_delivery` | **1,270** | [1,005 – 1,605] | `0,0455 *` | Khách mua online quen tay, ít phân tâm |
| **`pay_cc_6plus`** (trả góp thẻ `>= 6` kỳ) | `t0_delivery` | **1,210** | [1,012 – 1,446] | `0,0367 *` | Thoải mái cam kết chi trả dài hạn qua *parcela* |
| **`voc_detractor`** (1–2★ + viết bình luận) | `t0_post_review` | **0,690** | [0,518 – 0,918] | `0,0108 *` | Tương quan giảm ~31% odds mua lại → **tách luồng CSKH** |
| `gmv_q4_high` (top 25% GMV lần 1) | `t0_delivery` | 1,007 | [0,856 – 1,186] | `0,9294` | **Phẳng — KHÔNG dùng để chấm điểm CR** |
| `is_late_deliv` (giao trễ sau ngày hẹn) | `t0_delivery` | 0,925 | [0,647 – 1,323] | `0,6692` | Bị hấp thụ bởi `voc_detractor` |
| `voc_repeat_kw` (đã siết + `>= 4★`) | `t0_post_review` | 1,030 | [0,748 – 1,418] | `0,8565` | Trước siết: `OR = 1,080, p = 0,617` — không có ý nghĩa độc lập, chỉ dùng cá nhân hoá lời mời referral |

> **Cảnh báo về `t0_delivery` vs `t0_post_review`:** Mô hình `t0_delivery` đạt **`AUC OOT 90d = 0,5662`** (`Top 5% = 2,22%`, `2,07×` nền `2018 H1`); mô hình `t0_post_review` đạt **`AUC OOT 90d = 0,5665`** và **`AUC OOT 180d = 0,5716`** (tăng `+0,0147` so với `t0_delivery` `0,5569`!).

---

## 3. Ma trận 9 Ngành Khách hàng (Customer Sectors) & Kịch bản Gửi Nội dung

Phân tích toàn bộ **1.981 khách quay lại** cho thấy: trung vị `75,9 ngày` đến lần 2 (`PG1 = 89,0 BRL` vs `PG2 = 88,99 BRL`), **`49,9%` quay lại đúng Sector**, **`37,8%` đúng Category**, **`24,3%` đúng Shop (Same Seller)**, **`13,4%` mua lại đúng mã sản phẩm cũ (Same SKU)**.

| Customer Sector | Quy mô (180d) | CR 180d [95% CI] | CR 90d | Trung vị ngày lần 2 | Cùng Sector | Cùng Shop | Đúng SKU cũ | Chiến lược nội dung lần 2 |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| **`Personal_Care_Consumables`** | 6.326 | **2,06%** [1,73–2,43] | 1,20% | 76,8d | 53,0% | **30,1%** | **19,3%** | **Nhắc mua lại đúng SKU/Shop** (Replenishment) sau 30–60 ngày |
| **`Home_Living_DIY`** | 14.530 | **2,05%** [1,83–2,29] | **1,31%** | 76,1d | **59,9%** | 19,3% | 10,0% | **Bán chéo hệ sinh thái Home-Nesting** (`bed_bath_table ↔ furniture_decor ↔ housewares ↔ baby`) |
| **`Fashion_Accessories`** | 4.640 | 1,85% [1,50–2,28] | 1,16% | 70,1d | 49,5% | **28,7%** | 11,2% | Gợi ý **bộ sưu tập mới cùng Shop**, nhấn mạnh dịp lễ |
| **`Family_Baby_Pets`** | 4.755 | 1,79% [1,45–2,20] | 1,08% | 77,7d | 39,2% | 24,7% | 10,1% | Kênh hỗn hợp (bán chéo `baby → toys / bed_bath_table`; `pet_shop` nhắc định kỳ) |
| **`Leisure_Media_Sports`** | 8.966 | 1,77% [1,52–2,07] | 1,09% | 79,4d | 43,7% | 27,5% | **18,0%** | Nhắc phụ kiện/bổ sung **cùng Shop** (thể thao, sách/văn phòng phẩm) |
| **`Tech_Appliances_Durable`** | 9.127 | 1,44% [1,21–1,70] | 0,89% | 83,8d | 46,4% | 23,9% | 16,3% | Chỉ gửi low-touch phụ kiện (nhỏ gọn, *parcela* thấp) |
| **`Automotive`** | 1.761 | 1,31% [0,87–1,95] | 1,03% | 56,6d | 44,8% | **29,3%** | 8,6% | Hạn chế khuyến mãi đại trà; chỉ remarketing đúng Shop bảo dưỡng |
| **`Unknown`** | 969 | 1,24% [0,71–2,15] | 0,74% | 49,6d | 14,3% | 21,4% | 7,1% | Thiếu danh mục gốc (`is_category_missing`) → không cá nhân hoá theo ngành |
| **`B2B_Office_Industrial`** | 1.259 | **1,19%** [0,72–1,96] | 1,06% | 52,2d | 23,9% | 21,7% | 10,9% | **Giảm ưu tiên (suppress)** chi phí quảng cáo bán lẻ; chỉ giữ email danh mục bổ sung |

---

## 4. Playbook Tiếp cận 2 Giai đoạn + Luồng Cứu Đơn (SQL-Ready & Đã kiểm chứng OOT)

### Giai đoạn 1 — `t0_delivery` (Day 0–7 sau khi giao lần 1)
Dùng cột `repeat_approach_tier_delivery` để đón sớm sóng 2 tuần đầu tiên (đặc biệt hiệu quả khi kết hợp nhịp gửi **nửa đầu tháng 1–20** và nhắc thanh toán thẻ cho khách Boleto vì **`28,1%`** (NB04 Mục 8 / NB07) khách Boleto quay lại nâng cấp sang Thẻ):

| Tầng tiếp cận (`t0_delivery`) | % Khách (OOT 2018 H1) | CR 90d OOT [95% CI] | Lift OOT | Bắt được % khách quay lại | CR 180d Fair | Hành động CRM |
|---|---:|---:|---:|---:|---:|---|
| **`Tier_1_Hot_Priority`** (`score >= 3`) | **6,0%** (1.990) | **2,46%** [1,87–3,24] | **2,30×** | **13,7%** | **2,79%** (`1,56×`) | Ưu tiên số 1: Push/Email Day 3–7 cá nhân hoá đúng Shop/SKU (`Personal_Care`) hoặc Home-Nesting (`Home_Living_DIY`) |
| **`Tier_2_Warm_Nurture`** (`score = 2`) | **19,6%** (6.552) | **1,21%** [0,97–1,50] | **1,12×** | **22,1%** | **2,07%** (`1,16×`) | Nuôi dưỡng tự động Day 7 & Day 30 (email gợi ý chéo, nhấn mạnh *parcela*/tháng) |
| **`Tier_3_Standard_LowTouch`** (`0..1`) | 67,0% (22.378) | 0,93% [0,81–1,06] | 0,87× | 58,1% | 1,68% (`0,94×`) | Kênh chi phí gần 0 (email tự động theo đợt lễ / payday wave) |
| **`Tier_4_Suppress_Low_Yield`** (`< 0`) | 7,4% (2.469) | **0,89%** [0,59–1,35] | **0,83×** | 6,1% | **1,04%** (`0,58×`) | **Cắt ngân sách ưu đãi trả phí** (chủ yếu `B2B_Capex_Durable` & `Automotive` đơn 1 món) |

*(Chi-square kiểm chứng OOT 2018 H1: `p < 1e-12`; `Tier_1 + Tier_2` chỉ chiếm **`25,6%` khách** nhưng bắt **`35,8%`** tổng khách quay lại 90 ngày!)*

### Giai đoạn 2 — `t0_post_review` (Day 14+ sau khi khách trả lời khảo sát)
Chỉ áp dụng cho khách **chưa** mua lần 2 trước `pg1_review_ts` (giữ **`93,58%`** khách quay lại 180d). Bổ sung tín hiệu đột phá `review_response_speed_tier = 'Responsive_12-72h'` & `voc_engagement_tier`:

| Tầng tiếp cận (`t0_post_review`) | % Khách (OOT 2018 H1) | CR 90d OOT [95% CI] | Lift OOT | Bắt được % khách quay lại | CR 180d Fair | Hành động CRM / CSKH |
|---|---:|---:|---:|---:|---:|---|
| **`Tier_1_Hot_Priority`** (`score >= 4`) | **8,55%** (2.845) | **2,18%** [1,70–2,78] | **2,33×** | **19,9%** | **2,66%** (1,58×) | Đợt đẩy chính Day 14–30 + mời Referral (`Vocal_Promoter` trả lời nhanh) |
| **`Tier_2_Warm_Nurture`** (`score 2..3`) | 45,4% (15.097) | 0,92% [0,78–1,09] | 0,98× | 44,7% | 1,84% (1,09×) | Chuỗi email bán chéo chi phí thấp (nhắm nhóm `12–72h` còn mở kênh) |
| **`Tier_3_Standard_LowTouch`** (`score 0..1`) | 30,6% (10.164) | 0,77% [0,62–0,96] | 0,82× | 25,1% | 1,35% (0,80×) | Tần suất thấp (`Dormant_>7d` / `Slow_3-7d`) tránh gây phiền/unsubscribe |
| **`Tier_4A_Suppress_Low_Yield`** (`< 0`) | 3,5% (1.170) | **0,68%** [0,35–1,34] | **0,73×** | 2,6% | **0,81%** (0,48×) | **Không chi khuyến mãi** |
| **`Tier_4B_CSKH_Recovery`** (`Vocal_Detractor`) | **12,0%** (3.992) | **0,60%** [0,40–0,89] | **0,64×** | 7,7% | **1,21%** (0,72×) | **Tách hẳn khỏi luồng bán hàng** → gửi xin lỗi/xử lý lỗi thiếu hàng — `184,7 BRL` AOV (GMV price only, không gồm phí ship) |

*(Chi-square kiểm chứng OOT 2018 H1: `p < 1e-12`; riêng `Tier_1` chưa đến `9%` khách nhưng bắt gần **`20%`** khách quay lại 90d!)*

### Luồng Phụ trợ — Cứu Đơn Hủy Lần Đầu (`canceled_first_order_recovery_flag`)
- Khách có **nỗ lực đầu tiên bị `canceled`** (mẫu số tách riêng) có tỷ lệ quay lại mua thành công sau `> 24h` trong 180d là **`3,00%` (`11/367`, `1,54×` so với `delivered` `1,94%`)** — cao hơn gấp `4×` `unavailable` (`0,77%`) và `8×` `processing` (`0,37%`).
- **Hành động:** Tự động gợi ý **shop thay thế cùng danh mục** ngay khi hủy GĐ2 (kiểm tra loại trừ đợt bất thường T08/2018 voucher trước khi phát mã).

---

## 5. Thiết kế Thử nghiệm Nhân quả (A/B Test Power) & Giới hạn Trung thực

### Cỡ mẫu A/B Test (80% power, α = 0,05, 2 phía)
Tập trung chạy A/B test trên **`Stage1_Tier1_Hot_Priority`** giúp **giảm hơn một nửa (~55%) cỡ mẫu cần thiết** so với bắn đại trà toàn sàn:

| Nhóm thử nghiệm | CR 90d nền | Mục tiêu (+50% tương đối) | Cỡ mẫu mỗi nhánh | Tổng 2 nhánh |
|---|---:|---:|---:|---:|
| Toàn sàn (`All_Customers_90d`) | 1,12% | 1,68% | 6.896 | **13.792** |
| **`Stage1_Tier1_90d_OOT`** | **2,46%** | **3,69%** | **3.089** | **6.178** |

Ghi log thí nghiệm qua `gold.marketing_decisions` (`customer_unique_id`, `tier`, `action_type`, `holdout_flag`) và đo nhân quả qua `gold.decision_outcomes` (`converted_90d_flag`, `incremental_gmv_brl`, `payment_upgraded_flag`).

### Hạn chế Trung thực & Trần Dự báo
1. **Trần dự báo (`AUC OOT ~0,56–0,57`):** Bộ dữ liệu Olist **không** có log clickstream, lịch sử xem trang, lượt mở email, tần suất khuyến mãi hay giá cạnh tranh. Do đó mọi điểm số từ giao dịch lần 1 chỉ giúp **xếp hạng tương đối (Lift `~2,3×` ở `Tier_1`)** chứ **không** dự đoán chính xác từng cá nhân.
2. **Dịch chuyển cấu trúc `2017 → 2018`:** Tỷ trọng đơn São Paulo tăng từ `37,4%` (2017Q1) lên `47,0%` (2018Q3), kéo giảm giao trễ và tăng điểm đánh giá chung; đồng thời tỷ lệ viết bình luận giảm từ `42,8%` xuống `35,9%`. Vì vậy cần **giám sát drift hàng tháng ở M3** và hiệu chỉnh lại ngưỡng `review_response_speed_tier` / `voc_engagement_tier` mỗi quý.
3. **Không có nhân khẩu học & bằng chứng nhân quả:** Tài liệu này chỉ đo **tương quan quan sát**; tuyệt đối không cam kết tăng trưởng doanh thu khi chưa có kết quả holdout A/B test.
