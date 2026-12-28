# Báo cáo M2: Tổng hợp 12 Insight EDA trên tầng Silver & Đối soát Signal

> **Nguồn tài liệu:** `Trao đổi nhóm(3).docx` (*"EDA M2 – đề xuất và chọn câu hỏi khai thác"*, 24/12/2026) và kết quả chạy thực tế tại [`notebooks/03_m2_eda_silver.ipynb`](../../notebooks/03_m2_eda_silver.ipynb).
> **Đối chiếu catalog hiện hành:** [`plan_m2.md`](plan_m2.md) (20 signal lõi), [`customer_profile_signals_proposal.md`](customer_profile_signals_proposal.md) (17 Feature Card mở rộng từ NB04/05/07), [`review_intelligence_report.md`](review_intelligence_report.md) (NB06, 4 draft card chờ duyệt).

> [!IMPORTANT]
> **Lưu ý về phạm vi:** `Trao đổi nhóm(3).docx` là **tài liệu đề xuất, chấm điểm và hướng dẫn thực thi 12 insight EDA trên tầng Silver** (gộp từ 21 đề xuất của Quốc #1–9, Diệp #10–12, Ngọc #13–18, Long #19–21), **không phải** danh sách chính thức 20 signal (bản chốt 20 signal nằm ở [`plan_m2.md`](plan_m2.md)). Từ 12 insight này, mục `## Tổng hợp` của [`03_m2_eda_silver.ipynb`](../../notebooks/03_m2_eda_silver.ipynb) rút ra **10 signal** (4 signal đã có trong #1–20 + 6 ứng viên M4 mới). Báo cáo này bổ sung đầy đủ cả 12 insight lẫn bảng đối soát signal với các phân tích sâu hơn ở NB05–NB07.

---

## 1. Quy ước chung & Tiêu chí chọn đề xuất (`Trao đổi nhóm(3).docx`)

### 1.1. 5 tiêu chí chấm điểm (tổng tối đa 10 điểm; chọn điểm TB ≥ 6)
Mỗi thành viên chấm riêng 0 / 1 / 2 điểm cho từng tiêu chí, **không chấm đề xuất của chính mình**:
1. **Có người dùng và quyết định** — Marketing / DA / Sales / Vận hành sẽ làm gì khác đi?
2. **Dữ liệu trả lời được** — Tầng Silver đủ cột và đủ mẫu, không cần dữ liệu ngoài.
3. **Chưa biết câu trả lời** — M1 chưa trả lời hoặc mới mô tả bề mặt.
4. **Làm xong trong hôm nay** — Một người hoàn thành được trong vài giờ.
5. **Kiểm chứng được** — Tách được theo giai đoạn hoặc nhóm để tránh sai do lọc/định nghĩa.

### 1.2. Quy ước phân tích bắt buộc cho cả 12 insight
- **Khách hàng:** Đếm theo `customer_unique_id`, không dùng `customer_id`.
- **Doanh thu (GMV):** Tổng `price`, **không** gồm phí ship (và không phải lợi nhuận vì không có giá vốn).
- **Khung thời gian:** Đơn mua trong `01/2017 – 08/2018`, `as_of_date = 2018-08-31`.
- **Giao trễ:** Dùng `is_delivered_late`; bỏ đơn `has_timestamp_anomaly` khi đo thời gian giao.
- **Đánh giá:** Mỗi đơn lấy 1 đánh giá mới nhất (`is_latest_order_review`); bỏ 64 dòng `has_review_before_purchase`.
- **Cỡ mẫu & dòng loại:** Mỗi kết quả phải ghi kèm số đơn/khách và số dòng đã loại.

*(Lưu ý ghi nhận họp ngày 24/12 trong comment của file `.docx`: Quốc đề xuất gộp 21 ý thành 13 nhóm và nhấn mạnh ghép #12 với #14 thay vì #9; Ngọc gộp lại thành 12 nhóm cuối cùng, trong đó bỏ phần khung giờ/ngày trong tuần của #1 vì M1 đã vẽ; Diệp và Monstucture Xy đồng thuận.)*

---

## 2. Kết quả chấm điểm, phân công & đối soát 12 Insight

> **Khác biệt giữa `.docx` và notebook thực thi:** Trong bảng chấm điểm của `Trao đổi nhóm(3).docx`, cột Ngọc, Trung bình, Chọn để trống và chỉ ghi người làm `#1–4: Diệp`. Khi thực thi ở [`03_m2_eda_silver.ipynb`](../../notebooks/03_m2_eda_silver.ipynb), phân công thực tế là **Diệp (#1–4), Ngọc (#5–8), Quốc (#9–12)** (và Quốc thêm mục **#13** số liệu phụ cho slide 8, 9, 10, 16, 18).

| # | Insight (gộp từ đề xuất nào) | Điểm trong `.docx` (Quốc / Diệp / Long) | Người làm (NB03) | Kết quả chính từ `03_m2_eda_silver.ipynb` | Ai dùng & quyết định gì | Lưu ý / Sai số dễ nhầm |
|---|---|---:|---|---|---|---|
| **1** | **Chân dung khách mua lại & trải nghiệm đơn đầu** (`#2, #12, #14`) | 10 / 10 / 10 | Diệp | `N = 58.145` khách đủ 180 ngày theo dõi (`< 05/03/2018`), `1.137` quay lại (**`1,96%`**). Đơn đầu ≥ 3 món quay lại **`3,6%`** vs 1 món **`1,9%`** (giữ đúng ở cả 4 mức giá). Trên đơn đúng hẹn, `1–2★` quay lại `1,79%` vs `4–5★` `2,03%` (chênh ~0,2 điểm); giao trễ trái chiều theo vùng. | **Marketing, CSKH:** chăm sóc/xin lỗi khách đơn đầu xấu vì trải nghiệm, *không* kỳ vọng kéo tăng mạnh tỷ lệ quay lại. | Tính từ đơn đặt đầu tiên (gồm cả đơn huỷ). Nhóm đơn huỷ có mẫu nhỏ → chỉ nêu xu hướng. **Cập nhật NB05:** kiểm định đa biến cho thấy `voc_detractor` (1–2★ *kèm chữ*) giảm odds quay lại (`OR = 0,69`), còn `is_late_deliv` mất ý nghĩa (`OR = 0,93`). |
| **2** | **Chu kỳ quay lại & danh mục lần 1 → lần 2** (`#10, #13`) | 9 / 9 / 9 | Diệp | `1.981` khách quay lại (**`2,1%`**, gộp đơn `≤ 24h`); lần đầu 2017 = `1.295`. Hai tuần đầu đông nhất. **`48%`** mua lại cùng nhóm danh mục (**`68%`** nếu quay lại trong 7 ngày, giảm còn **`28%`** sau 180 ngày). Nhà cửa, nội thất: `58%` cùng nhóm (so với nền `29%`). | **Marketing, Sales:** nhắc mua lần đầu quanh ngày 7 với sản phẩm cùng nhóm; nhắc muộn thì mở rộng bán chéo. | Chỉ xem riêng cohort 2017 khi đo chu kỳ ngày để tránh lệch quan sát ngắn ở 2018. |
| **3** | **Khách chi nhiều nhất (Top 10%)** (`#11`) | 9 / – / 10 | Diệp | `93.040` khách có đơn giao. Ngưỡng top 10% là **`280 BRL`** (2017–2018 ổn định `276–280 BRL`). **Top 10% tạo `41%` GMV** (top 1% tạo `11%`), nhưng **`93%` chỉ mua 1 lần** (`95%` khi tách từng năm). Điện gia dụng có `23%` khách vào top 10%. | **Marketing, Sales, DA:** định nghĩa khách VIP và ưu đãi theo danh mục giá cao. | **Chi nhiều ≠ mua thường xuyên.** Ngưỡng VIP phải tính lại theo từng `as_of_date`, không gán cứng `280 BRL`. |
| **4** | **Người bán & nút thắt giao trễ** (`#4, #18, #20`) | 9 / 8 / 9 | Diệp | `94.652` đơn 1 người bán hợp lệ, tỷ lệ trễ `6,8%`. Đơn trễ chậm hơn **`22,8` ngày**: **87% ở chặng 2 (vận chuyển)**, 13% ở chặng 1 (chuẩn bị). Tuy nhiên bàn giao sau `shipping_limit_date` chiếm `9,0%` số đơn nhưng góp **`27,8%` số đơn trễ** (trễ `21%` vs `5%`; `1–2★` `24%` vs `11%`). Tập trung cao ở Thời trang (top 3 = `36%`), Sách/VPP (`33%`), Thực phẩm (`31%`), Điện gia dụng (`28%`). | **Vận hành, Sales, CSKH:** làm việc với **`89`** người bán (`n ≥ 30`) bàn giao muộn ≥ 20% và nhóm shop lớn ở ngành tập trung; dùng mốc quá `shipping_limit_date` làm cảnh báo sớm. | Chỉ xét đơn 1 người bán để tránh mơ hồ trách nhiệm; **không** dùng `order_approved_at`. Bỏ `250` đơn sai thứ tự & `4` dòng hạn giao 2020. |
| **5** | **Tuyến giao hàng nội bang, xuyên bang** (`#5, #15`) | 9 / 7 / 9 | Ngọc | **`64,2%`** đơn là xuyên bang (đơn có người bán SP: `71,2%` trong NB03; người bán SP: `59,7%`). Giao xuyên bang lâu gần gấp đôi. Trung vị giao sớm hơn hẹn `12` ngày (`64%` sớm ≥ 10 ngày), nhưng nếu rút ngày hẹn đi 5 ngày thì tỷ lệ trễ tăng từ **`6,7%` lên `15%`**. *(Mục 13.4 NB03: `> 2.000 km` trễ gấp `2,7×` `< 100 km`, `12,0%` vs `4,5%`, nhưng khi đúng hẹn thì `1–2★` ngang nhau `8–9%`.)* | **Vận hành, Marketing:** xử lý tuyến RJ và Đông Bắc trước khi rút ngắn ngày hẹn; chọn vùng trợ giá ship. | Bỏ đơn nhiều người bán khác bang. Chênh lệch xuyên bang có đỉnh bất thường T02–T03/2018 (lưu ý `AGENTS.md`: bỏ 2 tháng đó tỷ lệ giảm mạnh). |
| **6** | **Tỷ lệ phí ship & đơn nhiều món/nhiều seller** (`#16, #19`) | 8 / 10 / 8 | Ngọc | **Chỉ xét đơn đúng hẹn:** trên **đơn 1 món**, chênh lệch `1–2★` theo bậc phí ship gần như **biến mất** (đơn ≥ 250 BRL quanh `8–9%`). Điểm thấp thực chất đi cùng **đơn ≥ 2 món cùng seller (`18–22%`)** và **đa seller (`45%`)** (xem mục 12). | **DA, Marketing:** **không** dùng `freight_to_price_ratio` để đoán khách bất mãn; cân nhắc trải nghiệm tách kiện trước khi đẩy combo. | Phải so trong cùng mức giá vì hàng rẻ luôn có tỷ lệ ship/giá cao. |
| **7** | **Phí ship theo khoảng cách, cân nặng** (`#6`) | – / 6 / 5 | Ngọc | `108.569/109.511` dòng hàng (`99,1%`). Cả hai đều quyết định phí ship: theo **BRL** cân nặng mạnh hơn (`38%` vs `16%`), theo **tỷ lệ** khoảng cách nhỉnh hơn (`29%` vs `26%`). `< 300g, < 100km` ~`8 BRL` vs `> 10kg, > 2.000km` ~`82 BRL` (**> 10×**). | **Vận hành, Marketing:** thiết kế freeship có trần cân nặng (ví dụ `< 3 kg`) hoặc giới hạn vùng. | Khoảng cách đường chim bay (không phải đường bộ). Đã bỏ `has_invalid_weight`, ZIP thiếu toạ độ, `is_free_shipping`. |
| **8** | **Trả góp thẻ tín dụng & giá trị đơn** (`#7, #17a`) | 8 / 7 / 8 | Ngọc | `73.838` đơn thẻ tín dụng (bỏ 0 kỳ). Trung vị **`56 BRL`** (1 kỳ) vs **`160 BRL`** (6–10 kỳ). **Nhóm `6–10` kỳ chiếm `20%` đơn thẻ nhưng mang `39%` doanh thu thẻ.** Tỷ lệ trả góp ≥ 6 kỳ tăng từ `3%` (`< 50 BRL`) lên `58%` (`> 500 BRL`), dẫn đầu bởi `watches_gifts` (`12%`), `health_beauty` (`10%`), `bed_bath_table` (`8%`). | **Marketing, Sales:** truyền thông trả góp ở danh mục giá cao; đo nhân quả bằng A/B test. | **Tương quan, không nhân quả** (đơn đắt vốn hay trả góp). Dùng `items_price_total`, không dùng `payment_value` (có thể gồm lãi). |
| **9** | **Đơn huỷ & rủi ro thanh toán** (`#9, #17b, #21`) | 6 / 8 / 9 | Quốc | `unavailable` giảm từ `~1%` (2017) xuống `< 0,3%` (từ T3/2018). `voucher` có tỷ lệ huỷ `3,6%` nhưng **`51/57` đơn rơi vào T08/2018** (và đều `0` món); bỏ T08/2018 chỉ còn **`0,4%`**, ngang boleto (`0,47%`) và thẻ (`0,55%`). **Boleto chờ duyệt ~1 ngày (cuối tuần ~2 ngày)** vs thẻ `~15` phút. `732` đơn không có món nhưng có ghi nhận thanh toán (`~155k BRL`). | **Vận hành, Tài chính, Marketing:** bật nhắc thanh toán boleto; kiểm tra nguồn dữ liệu đột biến voucher T08/2018; chốt đối chiếu GMV vs Payment. | **Không** dùng voucher làm tín hiệu rủi ro huỷ. Không có ngày huỷ, lý do huỷ và log hoàn tiền. |
| **10** | **Danh mục kéo doanh thu** (`#3`) | – / 10 / 9 | Quốc | `97.905` đơn bán được. **`18/74` danh mục tạo `80%` doanh thu** (Pareto; lớn nhất `health_beauty` `9%`); **`20%` sản phẩm tạo `75%` doanh thu**. **Lên:** `watches_gifts` (`3,4×`, mỗi SP bán `1,75×`), `health_beauty` (`2,7×`, do thêm SP), `construction_tools_construction`. **Xuống:** `cool_stuff` (`6,9% → 3,1%`, shop lớn nhất giảm `401 → 72` đơn). | **Marketing:** ưu tiên ngân sách cho danh mục tăng cả chiều sâu (`watches_gifts`) lẫn nguồn cung mới. | So **tỷ trọng** cùng kỳ 1–8/2017 vs 1–8/2018 (không so số tuyệt đối vì toàn sàn tăng). Giữ **`'unknown'`** (~1,3% GMV), không xoá. |
| **11** | **Tăng trưởng 2018 so với 2017** (`#1`) | – / 9 / 10 | Quốc | Doanh thu T1–T8 tăng **`2,4×`**, **gần như hoàn toàn do khách mới** (`97%` đơn là lần đầu; AOV đi ngang `137 BRL`). **Tăng trưởng chậm lại:** đơn gấp `3,9×` (T2/2018 vs T2/2017; `3,8×` nếu tính cả đơn huỷ ở mục 13.1) còn **`1,5×`** (T8/2018). Số seller hoạt động tăng `1.212 → 2.354`. Black Friday `24–27/11/2017`: đơn/ngày gấp **`3,7×`**, nhưng giao trễ **`18,3%`** vs `7,7%`. | **DA, Marketing:** cân nhắc dịch chuyển dần ngân sách từ thu hút khách mới sang giữ khách cũ; chuẩn bị công suất giao vận trước dịp lễ. | Không so cả năm (2018 dừng ở T8). Tháng 1/2017 quá nhỏ (`787–800` đơn) không làm mốc. Chỉ có 1 kỳ Black Friday. |
| **12** | **Nguyên nhân điểm đánh giá thấp** (`#8`) | – / 7 / 5 | Quốc | `94.619` đơn giao có review. **2/3 số đánh giá `1–2★` nằm ở đơn giao đúng hẹn.** Trên đơn đúng hẹn: đơn **1 món** `7,5%` `1–2★`, **≥ 2 món cùng shop `20%`**, **≥ 2 seller `45%`** (`10%` số đơn nhưng chiếm `27%` `1–2★`). **`72%`** bình luận xấu của đơn đa seller nói thiếu/chưa nhận đủ hàng (vs `17%` ở đơn 1 món). | **CSKH, Vận hành:** chủ động hỏi thăm & báo rõ đơn tách nhiều kiện; theo dõi **`53`** seller lớn (`n ≥ 30`, chiếm `9%` đơn nhưng `14%` `1–2★`, mục 13.5). | Bình luận tiếng Bồ Đào Nha; chỉ ~41–43% có chữ (`silence bias`, xem [`review_intelligence_report.md`](review_intelligence_report.md)). |

*(Lưu ý số liệu chéo: NB03 ghi tỷ trọng đơn có người bán SP là **`71,2%`**, trong khi `AGENTS.md` / tài liệu PR #19 ghi **`70,7%`** do khác nhẹ điều kiện lọc đơn. Khi đưa vào báo cáo cuối M5 nên dùng thống nhất một truy vấn gốc `gold` / `_pg1_base`.)*

---

## 3. Đối soát 10 Signal đề xuất từ NB03 với Catalog hiện hành

Bảng dưới đối chiếu **10 signal trong `## Tổng hợp` của [`03_m2_eda_silver.ipynb`](../../notebooks/03_m2_eda_silver.ipynb)** với catalog chính thức ([`plan_m2.md`](plan_m2.md)), bộ 17 Feature Card ([`customer_profile_signals_proposal.md`](customer_profile_signals_proposal.md)), báo cáo review ([`review_intelligence_report.md`](review_intelligence_report.md)) và kết quả kiểm định OOT `2017 → 2018 H1` ở NB05–NB07:

| Signal từ NB03 | Căn cứ (Insight #) | Trạng thái trong `plan_m2.md` | Ánh xạ / Kiểm chứng ở NB05–NB07 | Khuyến nghị dùng |
|---|---|---|---|---|
| `recency_days` | #2 | **Đã có (`#1`)** | Nền tảng lifecycle / RFM | **Giữ nguyên** (Đợt 1) |
| `frequency_orders` | #1, #3, #11 | **Đã có (`#2`)** | Gộp đơn `≤ 24h` (`purchase_group_id`) | **Giữ nguyên** (Đợt 1) |
| `last_review_score` | #12 | **Đã có (`#13`)** | Bổ sung bởi `voc_engagement_tier` (Card 8) | **Giữ nguyên** (Đợt 2) |
| `avg_installments` | #8 | **Đã có (`#20`)** | `monthly_parcela_tier` bị *hold* do drift 2017→2018 (`OOT ΔAUC = -0,0074`) | **Giữ cho phân tích thanh toán**; không dùng chấm điểm CR |
| `value_tier` (top 10% / 10–50% / còn lại) | #3 | Mới *(dựa trên `#8 monetary_total`)* | `gmv_q4_high` **phẳng** về mua lại (`OR = 1,007, p = 0,929`); ổn định cho báo cáo VIP (`276–280 BRL`) | **Ứng viên M4 cho báo cáo VIP/chi tiêu**; *không* dùng chấm điểm CR; tính ngưỡng động theo `as_of_date` |
| `main_category_group` (12 nhóm) | #2 | Mới *(gần `#17 favorite_category`)* | Chuẩn hoá thành **`customer_sector` (9 nhóm loại trừ lẫn nhau, Card 1)** | **Dùng Card 1 (`customer_sector`)** để tránh song song 2 hệ phân nhóm (12 vs 9) |
| `first_order_item_count` | #1 | Mới | Nâng cấp thành **`pg1_basket_archetype` (Card 4, `OR = 1,82–1,83`)** và **`buyer_type_proxy` (`Bulk_SameSKU_Replenisher`, Card 3)** | **Dùng Card 3 & Card 4** (tách rõ bulk cùng SKU vs đa SKU vs đa seller) |
| `last_order_late_handover` | #4 | Mới | Kiểm chứng mạnh ở NB06 **`pg1_delivery_fault_owner` (Draft Card A, `OR = 0,718, p = 0,0231`)** và NB07 **`silent_friction_risk_tier` (Card 17, `OR = 0,65`)** | **Dùng Draft Card A / Card 17** (`t0_delivery` / `t0_post_review`) |
| `multi_seller_order_rate` | #12 | Mới | Khắc phục điểm mù của `#14 late_delivery_rate`; liên kết **`pg1_basket_archetype` (`Multi_Seller_Or_Split_Cart`, Card 4)** | **Giữ làm ứng viên M4** (bổ trợ cảnh báo CSKH tách kiện) |
| `cross_state_order_rate` | #5 | Mới *(NB03 ghi "cần cân nhắc")* | Nâng cấp vượt trội bởi **`seller_customer_km_tier` (Card 13, OOT `ΔAUC = +0,0082`, chênh `2,08×`)** vì nội bang SP có thể `> 500 km` trong khi giáp ranh khác bang chỉ `~20 km` | **Ưu tiên Card 13 (`seller_customer_km_tier`)** thay cho cờ xuyên bang thô |

### Cảnh báo loại trừ từ NB03 (đồng nhất với NB05–NB07)
1. **Không dùng `freight_to_price_ratio` (`#11`) để đoán đánh giá thấp** — hiệu ứng biến mất trên đơn 1 món (NB03 #6) và `freight_burden_1item` fail OOT (`ΔAUC = -0,0125`, NB07).
2. **Không dùng "thanh toán bằng voucher" làm cờ rủi ro huỷ** — chỉ là đột biến `51/57` đơn rỗng trong T08/2018 (NB03 #9).
3. **`#14 late_delivery_rate` bỏ sót khiếu nại giao thiếu hàng ở đơn "đúng hẹn" đa seller** — luôn kết hợp với `multi_seller_order_rate` / `pg1_basket_archetype` và `pg1_delivery_fault_owner`.
4. **Mọi kết quả chỉ là tương quan quan sát** — agent M4 phải từ chối câu hỏi nhân quả, lợi nhuận (không có COGS) và tên hãng vận chuyển (không có trong dữ liệu).
