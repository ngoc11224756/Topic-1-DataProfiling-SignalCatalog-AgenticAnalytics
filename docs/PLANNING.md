# Kế hoạch & Đầu mục Công việc — Chủ đề 1
**Tên đề tài:** Data Profiling → Signal Catalog → Agentic Analytics  
**Sáng kiến liên quan:** #3 MarTech / V-Growth (*Customer Signal Catalog, Decision & Outcome Schema*) · #7 CIP Marketing Agents (*Self-service Customer Intelligence*)  
**Dataset:** Olist Brazilian E-Commerce (9 bảng, 09/2016–10/2018, có cài sẵn $N$ lỗi chưa biết trước)  
**Vai trò:** BA / PM (làm chung Data trong 3 tuần đầu; phụ trách chính phần nghiệp vụ, ưu tiên hóa, tài liệu, thiết kế hành vi Agent & báo cáo)  
**Sơ đồ trực quan:** Xem tại [PLANNING_DIAGRAM.md](PLANNING_DIAGRAM.md)

---

## 0. Quy chuẩn Tổ chức Repo (Bắt buộc khi nộp GitHub)

Toàn bộ bài làm, tài liệu phân tích và code tuân thủ đúng cấu trúc chuẩn của repo:

```text
PhamThiHongNgoc-Topic-1/
├── docs/                  # Lưu trữ toàn bộ tài liệu (Planning, Issue Log, Signal Catalog, Data Dictionary, Báo cáo)
├── notebooks/             # Lưu trữ các notebook EDA & Data Profiling
├── src/                   # Lưu trữ code core (signals, DQ suite, retrieval & agent)
├── sample_data/           # Lưu trữ dữ liệu ví dụ (nhỏ gọn, commit lên GitHub để minh họa/chạy thử)
├── data/                  # (Gitignored) Dữ liệu raw đầy đủ (9 file CSV Olist) & dữ liệu xử lý cục bộ
├── pyproject.toml         # Khai báo metadata dự án & toàn bộ Python dependencies
└── README.md              # Mô tả tổng quan repo, hướng dẫn cài đặt & chạy
```

> **Lưu ý Git:** Không commit toàn bộ file CSV raw dung lượng lớn lên GitHub (đã cấu hình trong `.gitignore`). Chỉ đưa bản trích mẫu nhỏ vào `sample_data/` nếu cần minh họa schema hoặc test nhanh.

---

## 1. Phân tích & Làm rõ Yêu cầu Đề bài

### 1.1. Bản chất bài toán
Đây **không chỉ là bài toán kỹ thuật viết code/SQL**, mà là bài toán xây dựng **nền tảng dữ liệu tin cậy cho Marketing & Sales tự khai thác**:
1. **Hiểu và khoanh vùng rủi ro dữ liệu bẩn (M1 & M3):** Tìm đúng $N$ lỗi cài sẵn (giảm thiểu báo động giả), đánh giá tác động nghiệp vụ để ưu tiên xử lý, và đóng gói thành bộ kiểm tra tự động.
2. **Chuẩn hóa ngôn ngữ chung giữa Data & Business (M2):** Biến dữ liệu thô thành **Signal Catalog** tái sử dụng được (ví dụ RFM, hành vi mua, độ hài lòng) — mỗi signal phải rõ grain, công thức, nguồn, không leak tương lai và dùng được cho khách mới.
3. **Trải nghiệm Self-service an toàn (M4):** Cho Marketing/Sales hỏi bằng ngôn ngữ tự nhiên nhưng **tuyệt đối không bịa số liệu** — phân biệt rõ 3 hành vi:
   - **Trả lời được** → sinh SQL đúng, trả lời kèm kiểm chứng.
   - **Không trả lời được** (ngoài phạm vi, dự báo tương lai, dữ liệu bị lỗi/thiếu) → **Từ chối (Refusal)** rõ lý do.
   - **Mơ hồ** (ví dụ: *"khách hàng tốt"*, *"bán chạy"*) → **Hỏi lại để làm rõ (Clarification)** tiêu chí nghiệp vụ trước khi truy vấn.
4. **Đề xuất kết nối đầu-cuối (M5):** Đề xuất **Decision & Outcome Schema** (Signal → Quyết định Marketing → Hành động → Kết quả đo lường) + nêu rõ hạn chế & rủi ro còn mở.

### 1.2. Các Red Flags bắt buộc phải tránh
- Chỉ tìm ra 2–3 lỗi hiển nhiên hoặc báo "không có vấn đề gì".
- Liệt kê mọi vấn đề ngang hàng nhau, **không có thứ tự ưu tiên**.
- Hardcode check hoặc đáp án riêng cho bộ dữ liệu hiện tại.
- Xóa mù quáng dữ liệu bất thường khiến Agent mất ngữ cảnh giải thích.
- Không đánh giá lớp Retrieval bằng `recall@k` (chỉ nói "nó chạy được").
- Agent tự tin bịa câu trả lời thay vì từ chối, hoặc đoán bừa thay vì hỏi lại câu mơ hồ.
- Không giải thích được *vì sao* một câu hỏi trong tập test bị trả lời sai.

---

## 2. Điều chỉnh từ Bản kế hoạch nháp → Lộ trình Chuẩn (Khớp M1–M5)

Bản kế hoạch nháp có tư duy luồng dữ liệu rất tốt (đặc biệt là ý tưởng **không xóa mù quáng mà gắn cờ `is_valid` / `data_caveat`** để phục vụ Agent). Tuy nhiên cần **5 điều chỉnh quan trọng** để khớp 100% tiêu chí nghiệm thu:

| Điểm trong bản nháp | Vấn đề nếu giữ nguyên | Điều chỉnh mới |
|---|---|---|
| Tuần 2 săn lỗi & chốt rule, Tuần 3 mới làm Signal Catalog | Lệch tiến độ M2 (Tuần 2) và **thiếu M3 (DQ Suite chạy tự động pass/fail)** | **Tuần 1:** Profiling + săn lỗi + Issue Log (M1). **Tuần 2:** Chốt Data Handling Policy đầu tuần + xây **Signal Catalog (M2)**. **Tuần 3:** Đóng gói Clean Layer + **DQ Suite tự động dùng z-score/IQR (M3)** |
| Nhắc "giai đoạn đầu thưa thớt" | Chưa đủ để bắt điểm cộng **Data Drift giữa 2 giai đoạn** và **cột null ~99%** | Bổ sung task kiểm tra chuyên sâu **Time-based Drift** (so sánh phân phối, tỷ lệ null, category, giá trị đơn theo từng giai đoạn) & kiểm tra cột null cực cao ở Tuần 1 |
| Tuần 4–5 chỉ ghi prompt/workflow NL→SQL | Thiếu **Data Dictionary** & **đo lường Retrieval (`recall@k`)** (red flag) | Tách rõ 2 lớp ở M4: (1) Retrieval từ Data Dictionary/Catalog đo bằng `recall@k`, (2) NL→SQL + Refusal/Clarification |
| Tuần 6 gộp câu "mơ hồ" chung với câu "không trả lời được" vào Refusal | Đề bài tách riêng: *Không trả lời được* = **Từ chối**, *Mơ hồ* = **Hỏi lại làm rõ** | Thiết kế **3-way Intent Policy** (Answer / Refuse / Clarify) và đo riêng từng nhóm trong Golden Set |
| Tuần 6 chỉ có Evaluation/UAT | Thiếu **Báo cáo 2 trang** (có Decision & Outcome Schema + Hạn chế) & **Demo live 10 phút** | Dành nửa sau Tuần 6 hoàn thiện Báo cáo 2 trang, Decision & Outcome Schema và diễn tập Demo live |

---

## 3. Phân nhóm công việc trong 3 Tuần đầu

Trong 3 tuần đầu cả team làm chung trên nền dữ liệu Olist, chia rõ 2 nhóm việc để dễ bám sát:
- **Làm chung với team:** Chạy notebook profiling, kiểm tra schema/grain/null/FK, rà soát $N$ lỗi cài sẵn, thống nhất Clean Layer.
- **Tự chủ trì (BA/PM):**
  1. **Business Flow & Grain Map:** Chuẩn hóa sơ đồ luồng nghiệp vụ đơn hàng Olist để cả team không join nhầm grain (nguyên nhân #1 gây sai số doanh thu).
  2. **Issue Log có Ma trận Ưu tiên (Severity × Business Impact):** Phân loại lỗi nào P0 (làm sai KPI/doanh thu), P1 (ảnh hưởng phân khúc/tìm kiếm), P2 (nhiễu hiển thị) + quyết định hành động (*Drop / Impute / Flag & Caveat*).
  3. **Signal Catalog chuẩn Feature Card:** Định nghĩa signal xuất phát từ câu hỏi thực tế của Marketing & Sales (CIP ↔ V-Growth), kiểm soát chặt *Data Leakage* & *Cold-start (khách mới)*.
  4. **Data Dictionary & Bộ 20 Câu hỏi Nghiệp vụ sớm:** Viết tài liệu cho người không biết SQL hiểu và dùng ngay được ở Tuần 4.

---

## 4. Đầu mục Công việc Chi tiết — 3 Tuần đầu (Làm gì trước, Làm gì sau)

> **Quy ước ưu tiên:** `[P0]` Làm trước / bắt buộc để mở khóa bước sau · `[P1]` Quan trọng · `[P2]` Hoàn thiện thêm.  
> **Phân công:** `[Chung]` Làm cùng team · `[BA/PM]` Chủ trì.

### TUẦN 1 — M1: Hiểu dữ liệu, Săn $N$ lỗi & Issue Log ưu tiên

**Mục tiêu chốt tuần 1:** Có Notebook profiling chạy end-to-end trên raw CSV + Issue Log đầy đủ, có xếp hạng ưu tiên và phân tích tác động nghiệp vụ.

#### Bước 1.1 — Khởi tạo & Khung nghiệp vụ (Ngày 1)
- [ ] `[P0] [Chung]` Tiếp nhận 9 file raw CSV Olist (bản có cài sẵn $N$ lỗi), kiểm tra tên file, dung lượng, số dòng, lưu nguyên bản vào `data/raw/` (cục bộ, không push lên Git) và trích vài dòng mẫu vào `sample_data/` để minh họa schema.
- [ ] `[P0] [BA/PM]` **Vẽ ERD & Luồng nghiệp vụ đơn hàng (Order Lifecycle):** `customers` → `orders` (`created` → `approved` → `shipped` → `delivered` / `canceled`) → `order_items` (gắn `products`, `sellers`) → `order_payments` → `order_reviews` → `geolocation` & `category_translation`.
- [ ] `[P0] [BA/PM]` **Lập bảng Schema & Grain Contract cho 9 bảng:**
  - Ghi rõ *1 dòng đại diện cho cái gì?* (đặc biệt phân biệt `customer_id` vs `customer_unique_id`, `orders` vs `order_items` vs `order_payments`).
  - Liệt kê sẵn các **bẫy join (fan-out trap)** dễ gây nhân đôi doanh thu nếu join sai grain.

#### Bước 1.2 — Profiling tự động toàn diện (Ngày 2–3)
- [ ] `[P0] [Chung]` Chạy notebook `notebooks/01_data_profiling.ipynb` trên toàn bộ 9 bảng raw:
  - Kiểu dữ liệu thực tế vs kỳ vọng, kiểm tra duplicate primary keys / composite keys.
  - **Null profiling:** tính `% null` cho *mọi cột* của *mọi bảng*. **Chú ý đặc biệt:** đánh dấu ngay các cột có tỷ lệ null bất thường (nhất là cột quan trọng bị null ~99% hoặc null tăng đột biến).
  - **Phân phối số (Numerical):** min, max, mean, median, P95/P99, histogram/boxplot (`price`, `freight_value`, `payment_value`, `review_score`, kích thước/trọng lượng sản phẩm...).
  - **Phân phối phân loại (Categorical):** `value_counts` cho `order_status`, `payment_type`, `customer_state`, `product_category_name` (tìm category lạ, sai chính tả, thiếu bản dịch tiếng Anh).

#### Bước 1.3 — Săn bất thường sâu, Toàn vẹn khóa ngoại & Data Drift (Ngày 3–4)
- [ ] `[P0] [Chung]` **Kiểm tra toàn vẹn tham chiếu (FK Integrity):**
  - Đơn hàng trong `orders` nhưng `customer_id` không có trong `customers` (và ngược lại).
  - `order_items` trỏ tới `order_id`, `product_id`, `seller_id` bị gãy.
  - `order_payments` / `order_reviews` mồ côi (`order_id` không tồn tại) hoặc `orders` thiếu payment/items.
  - `product_category_name` không khớp với bảng `product_category_name_translation`.
- [ ] `[P0] [Chung]` **Kiểm tra logic nghiệp vụ & giá trị phi lý (Business Sanity Checks):**
  - Giá trị âm hoặc bằng 0 bất thường (`price <= 0`, `freight_value < 0`, `payment_value <= 0`, `payment_installments <= 0`).
  - Mốc thời gian phi lý: ngày trong tương lai, `delivered_date < purchase_date`, `approved_at < purchase_date`, `review_creation_date < purchase_date`.
  - Lệch đối soát tài chính: `SUM(payment_value)` trong `order_payments` lệch so với `SUM(price + freight_value)` trong `order_items`.
- [ ] `[P1] [Chung + BA/PM]` **Phân tích Time-based Data Drift (Điểm phân biệt lớn):**
  - Vẽ biểu đồ theo tháng/quý (09/2016 → 10/2018): số lượng đơn, AOV, tỷ lệ null từng cột, tỷ lệ các `order_status`, cơ cấu `payment_type`, cơ cấu `product_category`.
  - So sánh **giai đoạn đầu vs giai đoạn sau** (ví dụ: 2016–2017 vs 2018, hoặc kiểm tra từng tháng để phát hiện điểm gãy đột ngột — change-point) xem có hiện tượng drift về định nghĩa, đơn vị tiền tệ, tỷ lệ thiếu dữ liệu hay phân phối danh mục không.

#### Bước 1.4 — Chốt Issue Log & Ưu tiên hóa (Ngày 5)
- [ ] `[P0] [BA/PM]` **Tổng hợp `docs/m1_issues_log.md`** theo mẫu chuẩn:
  - `Issue ID` | `Bảng & Cột` | `Mô tả & Bằng chứng (số dòng, %)` | `Phân loại (Null/FK/Outlier/Drift/Logic)` | `Severity (P0/P1/P2)` | `Tác động nghiệp vụ (ảnh hưởng KPI/Signal nào?)` | `Phân biệt lỗi thật vs đặc thù tự nhiên của Olist (giảm false positive)`.
- [ ] `[P1] [BA/PM]` Trả lời đầy đủ 3 câu hỏi tự kiểm tra M1 và review chéo trong team để loại bỏ báo động giả.

**Đầu ra Tuần 1 (M1):**
1. `notebooks/01_data_profiling.ipynb` (chạy được từ đầu đến cuối trên raw CSV).
2. `docs/m1_issues_log.md` (có ERD, Grain Contract, phân tích Drift, bảng Issue Log đã ưu tiên hóa).

---

### TUẦN 2 — Chốt Data Handling Policy & M2: Signal Catalog

**Mục tiêu chốt tuần 2:** Chốt xong quy tắc xử lý cho từng lỗi ở Tuần 1 + hoàn thiện **Signal Catalog** ($\ge 5$ signals, khuyến nghị 8–10 signals phủ tốt nhu cầu Marketing & Sales) đã kiểm chứng không leak & dùng được cho khách mới.

#### Bước 2.1 — Chốt Quy tắc xử lý Dữ liệu (Data Governance / Handling Rules) (Ngày 1–2)
- [ ] `[P0] [BA/PM]` Họp team chốt cột **Hướng xử lý (Action)** cho từng dòng trong Issue Log theo 3 nhóm:
  1. **Exclude / Drop:** bản ghi rác hoàn toàn hoặc trùng lặp tuyệt đối (ghi rõ lý do & % dữ liệu mất đi).
  2. **Clean / Standardize / Impute:** chuẩn hóa category, ép kiểu, sửa lỗi định dạng nhất quán.
  3. **Keep + Flag (`is_valid`, `data_caveat`):** giữ nguyên bản ghi nhưng gắn cờ (ví dụ đơn bị hủy, vùng dữ liệu drift, cột null ~99%) để **Agent biết cảnh báo hoặc từ chối** thay vì trả lời sai.
- [ ] `[P1] [BA/PM]` Ghi lại **Trade-off Log**: vì sao chọn giữ + gắn cờ thay vì xóa cho từng nhóm lỗi quan trọng.

#### Bước 2.2 — Thiết kế Signal Catalog từ Nhu cầu Marketing & Sales (Ngày 2–4)
- [ ] `[P0] [BA/PM]` Xác định các nhóm bài toán CIP / V-Growth cần phục vụ (Giữ chân khách hàng, Phân khúc giá trị, Trải nghiệm giao hàng, Rủi ro rời bỏ).
- [ ] `[P0] [BA/PM + Chung]` Thiết kế **8–10 Signals** (vượt mức tối thiểu $\ge 5$ của đề) theo đúng format **Feature Card**:
  - **4 thuộc tính bắt buộc:** `Tên signal` · `Định nghĩa nghiệp vụ` · `Granularity (customer_unique_id / order_id / daily)` · `Nguồn (bảng, cột, công thức SQL chuẩn)`.
  - **Thuộc tính mở rộng:** `Use case Marketing/Sales` · `Điều kiện biên / Khi nào KHÔNG được dùng` · `Giá trị mặc định cho khách mới (Cold-start)` · `Kiểm chứng No Future Leakage`.
  - *Gợi ý bộ Signal cốt lõi (cấp `customer_unique_id` tại thời điểm tham chiếu `as_of_date`):*
    1. `recency_days` — Số ngày kể từ đơn hợp lệ gần nhất.
    2. `frequency_orders` — Tổng số đơn hàng hợp lệ đã đặt.
    3. `monetary_total` — Tổng chi tiêu hợp lệ (phân biệt rõ tổng tiền hàng vs gồm phí ship).
    4. `avg_order_value` (AOV) — Giá trị đơn hàng trung bình.
    5. `avg_review_score` — Điểm đánh giá trung bình của khách.
    6. `late_delivery_rate` — Tỷ lệ đơn bị giao trễ so với ngày dự kiến (`delivered > estimated`).
    7. `favorite_category` — Danh mục mua nhiều nhất (đã chuẩn hóa tiếng Anh).
    8. `cancel_rate` — Tỷ lệ đơn hủy / không hoàn tất.
    9. `customer_tenure_days` — Số ngày kể từ đơn đầu tiên.
    10. `rfm_segment` — Phân khúc khách hàng dựa trên R-F-M (nêu rõ quy tắc phân nhóm minh bạch).

#### Bước 2.3 — Kiểm chứng Tính đúng của Signals (Ngày 4–5)
- [ ] `[P0] [Chung]` Viết code/SQL tính thử toàn bộ signal trong `src/signals/`, kiểm tra các trường hợp biên:
  - **No Future Leakage:** Signal tính tại mốc `T` có vô tình dùng `delivered_date` hoặc `review_score` xảy ra sau `T` không?
  - **Cold-start (Khách mới / Khách chưa có đơn hoàn tất):** Giá trị trả về là `0`, `NULL`, hay `"Unknown"`? Có làm méo `AVG` không?
  - **Join Grain Check:** Tổng `monetary_total` toàn bộ khách có khớp với tổng doanh thu cấp đơn hàng không?

**Đầu ra Tuần 2 (M2):**
1. `docs/m2_signal_catalog.md` (bảng Signal Catalog đầy đủ dạng Feature Card + Data Handling Policy).
2. `src/signals/` — Code/SQL kiểm chứng logic tính signal (chưa leak, xử lý xong edge cases).

---

### TUẦN 3 — Đóng gói Clean Layer & M3: Data Quality Suite (+ Chuẩn bị sớm cho M4)

**Mục tiêu chốt tuần 3:** Có nguồn dữ liệu sạch/gắn cờ thống nhất (Clean Layer + Signal Table) để cả team dùng cho Tuần 4–6 + **Bộ DQ Suite chạy tự động** ra báo cáo pass/fail rõ ràng.

#### Bước 3.1 — Đóng gói Clean Layer & Signal Layer (Ngày 1–2)
- [ ] `[P0] [Chung]` Xây pipeline tạo **Clean Layer** (lưu dạng DuckDB / SQLite / Parquet cục bộ trong `data/processed/`, kèm bản mẫu nhỏ trong `sample_data/`) áp dụng đúng Data Handling Policy ở Tuần 2 (giữ các cột cờ `is_valid`, `data_caveat`).
- [ ] `[P0] [Chung]` Materialize bảng **Customer Signal Table** từ Clean Layer để làm nguồn dữ liệu duy nhất (Single Source of Truth) cho Agent ở Tuần 4–5.

#### Bước 3.2 — Thiết kế & Xây dựng Bộ DQ Suite tự động (M3) (Ngày 2–4)
- [ ] `[P0] [BA/PM]` Định nghĩa **DQ Spec (Quy tắc kiểm tra & Lý do chọn ngưỡng):**
  - **Rule-based checks:** Null rate threshold, uniqueness (primary key), referential integrity (FK), valid domain/range (giá không âm, `review_score` trong `[1, 5]`, mốc thời gian hợp lệ).
  - **Statistical anomaly checks (Bắt buộc theo đề):** dùng **z-score** và **IQR** cho các chỉ số số lượng/tiền tệ/signal (ví dụ `monetary_total`, `avg_order_value`, số đơn theo ngày) + **Drift check** so sánh phân phối giữa các giai đoạn thời gian.
  - **Giải thích ngưỡng:** Ghi rõ *vì sao* chọn ngưỡng `|z| > 3` hay `1.5 × IQR` hay `3 × IQR` (tránh chọn cảm tính hoặc hardcode theo dataset này).
- [ ] `[P0] [Chung]` Đóng gói thành **DQ Suite chạy được 1 lệnh** trong `src/dq/` (ví dụ `python -m src.dq.run_suite`), chạy trên cả raw data và signal layer, xuất báo cáo rõ từng check: `PASS / FAIL`, giá trị đo được, ngưỡng kỳ vọng, mức độ nghiêm trọng.

#### Bước 3.3 — Chuẩn bị sớm cho Tuần 4 (Ngày 5)
- [ ] `[P1] [BA/PM]` Soạn nháp **`docs/m4_data_dictionary.md`** từ Signal Catalog + Clean Layer (viết bằng ngôn ngữ tự nhiên cho Marketing/Sales không biết SQL, ghi rõ đồng nghĩa/từ khóa thường dùng như "doanh thu", "chi tiêu", "khách quay lại").
- [ ] `[P1] [BA/PM]` Khởi thảo **20 câu hỏi nghiệp vụ mẫu** đầu tiên (chia sẵn theo 3 loại: Trả lời được / Không trả lời được / Mơ hồ) để team thống nhất trước khi bước sang Tuần 4.

**Đầu ra Tuần 3 (M3):**
1. `src/dq/` — Bộ DQ Suite chạy tự động, xuất bảng `PASS/FAIL` rõ ràng + `docs/m3_dq_spec.md` giải thích ngưỡng thống kê.
2. Clean Layer + Signal Table cục bộ (`data/processed/`) & mẫu minh họa (`sample_data/`).
3. Bản nháp `docs/m4_data_dictionary.md` & danh sách câu hỏi nghiệp vụ cho Tuần 4.

---

## 5. Khung Kế hoạch Tuần 4–6 (M4 & M5 — Tầm nhìn xuyên suốt)

### TUẦN 4–5 — M4: Retrieval, Agent NL→SQL & Cơ chế Refusal/Clarification
- **BA/PM chủ trì:**
  - Hoàn thiện `docs/m4_data_dictionary.md` (bao phủ 100% signals & bảng sạch).
  - Hoàn thiện **20 câu hỏi mẫu + SQL ground truth** (phủ đủ `SUM/AVG`, `WHERE`, so sánh, xếp hạng).
  - Thiết kế **3-way Intent & Refusal Policy Matrix**:
    - *Answerable* → sinh SQL, kiểm tra chạm vùng `data_caveat` (nếu có thì kèm cảnh báo), trả kết quả.
    - *Unanswerable* (dự báo tương lai, cột không có trong data, dữ liệu bị null ~99% / hỏng) → **Từ chối rõ ràng**, giải thích vì sao không trả lời được.
    - *Ambiguous* ("khách hàng tốt", "sản phẩm hiệu quả", "gần đây") → **Hỏi lại làm rõ** (đưa ra 2–3 lựa chọn tiêu chí cụ thể dựa trên Signal Catalog).
- **Cùng team thực hiện (`src/agent/`):**
  - Xây lớp **Retrieval** (từ câu hỏi → tìm đúng signal/tài liệu trong Data Dictionary) và **đo lường bằng `recall@k`** (`k = 1, 3, 5`).
  - Xây Agent NL→SQL + tích hợp Policy Matrix.

### TUẦN 6 — M5: Evaluation / UAT, Báo cáo 2 trang & Demo 10 phút
- **Evaluation / UAT (Đầu tuần):**
  - Chạy đánh giá trên tập **Golden Set / Held-out** gồm đủ 3 loại câu hỏi: đo **Answer Accuracy ($\ge 80\%$)**, **Refusal Precision/Recall**, và **Clarification Quality**.
  - Thực hiện **Error Analysis**: với *mọi câu trả lời sai*, phân tích nguyên nhân gốc (lỗi Retrieval, lỗi sinh SQL, sai grain, hay thiếu ngữ cảnh nghiệp vụ).
- **Báo cáo 2 trang (`docs/m5_final_report.md`, Giữa tuần):**
  - Tóm tắt các vấn đề dữ liệu cốt lõi & thứ tự ưu tiên sửa chữa.
  - Đề xuất **Decision & Outcome Schema** (kết nối Signal Catalog → Decision Rule → Marketing Action → Outcome Metric cho sáng kiến #3 MarTech / V-Growth).
  - **Hạn chế & Rủi ro còn mở (Limitations):** nêu thẳng những gì *chưa* kiểm chứng được (ví dụ thiếu dữ liệu chi phí marketing/margin, thiếu dữ liệu sau 10/2018, giả định về định danh khách hàng).
- **Demo live 10 phút (Cuối tuần):**
  - Chạy live hoàn toàn (không dùng slide thay code): (1) Profiling & phát hiện lỗi/drift + DQ Suite PASS/FAIL → (2) Hỏi trực tiếp Agent 3 tình huống: *Trả lời đúng* → *Câu mơ hồ (Agent hỏi lại)* → *Câu không trả lời được (Agent từ chối)*.

---

## 6. Việc cần làm NGAY HÔM NAY (Next Actions)
1. **Xác nhận dữ liệu:** Copy 9 file CSV Olist (bản có cài lỗi) vào thư mục `data/raw/` (cục bộ, không push lên Git).
2. **Việc đầu tiên ngay khi có data:** Đọc tên cột của 9 file để vẽ **ERD & Grain Contract** (Bước 1.1) song song với việc chạy **Notebook Profiling tự động** trong `notebooks/01_data_profiling.ipynb` (Bước 1.2).
3. **Thống nhất với team:** Chốt lịch review cuối Tuần 1 (chốt Issue Log), cuối Tuần 2 (chốt Signal Catalog), cuối Tuần 3 (chốt Clean Layer & DQ Suite).
