# `notebooks/team/` — Kho Lưu Trữ Notebook EDA M2 Theo Thành Viên

Thư mục này lưu trữ toàn bộ **13 notebook EDA M2** được phân chia theo từng thành viên (`Diep/`, `Long/`, `Ngoc/`, `Quoc/`) và bản tổng hợp chung của nhóm (`shared/`). Các notebook đều giữ nguyên output để làm tài liệu tham khảo, đối chiếu cho **M3 Data Quality (DQ)** và **M4 Agentic Analytics** (ví dụ: câu hỏi ngoài phạm vi catalog, phân tích chuyên sâu theo thực thể, hoặc các tín hiệu chưa đưa vào bảng Gold hiện tại).

> **Notebook EDA hợp nhất đang dùng chính thức (active):** [`notebooks/03_m2_eda_signals_consolidated.ipynb`](../03_m2_eda_signals_consolidated.ipynb).

---

## Cấu Trúc Thư Mục

```text
notebooks/team/
├── Diep/
│   └── 03_m2_eda_insight_1_4.ipynb                   # PR #18 — Diệp (Insight 1–4)
├── Long/
│   ├── 04_m2_eda_customer_profile.ipynb              # PR #21 — Long (Đợt 2 Customer Profile)
│   ├── 05_m2_first_to_second_purchase.ipynb          # PR #21 — Long (PG1 → PG2)
│   ├── 06_m2_review_intelligence.ipynb               # PR #21 — Long (Review NLP 4 chiều)
│   └── 07_m2_deeper_customer_signals.ipynb           # PR #21 — Long (Sàng lọc OOT mở rộng)
├── Ngoc/
│   ├── 03_eda_silver_ngoc_5_8.ipynb                  # PR #19 — Ngọc (Insight 5–8)
│   └── 05_m2_entity_profiling_and_signal_map.ipynb   # Nhánh chưa PR — Ngọc (Profiling 3 thực thể & bản đồ 23 signal)
├── Quoc/
│   ├── 03_m2_eda_insight_9_12.ipynb                  # PR #16 — Quốc (Insight 9–12)
│   ├── 08_m2_insight_quyet_dinh.ipynb                # PR #22 — Quốc (6 quyết định vận hành)
│   ├── 09_m2_don_dau_tien.ipynb                      # PR #22 — Quốc (Đơn đầu & thu nhập ngoài)
│   ├── 10_m2_ho_so_khach.ipynb                       # PR #22 — Quốc (6 hồ sơ thói quen thanh toán)
│   └── 11_m2_nguoi_ban_san_pham.ipynb                # PR #22 — Quốc (Người bán, sản phẩm & mùa vụ)
├── shared/
│   └── 03_m2_eda_silver.ipynb                        # PR #20 — Hợp nhất PR #16 + #18 + #19 + Mục 13
└── README.md
```

---

## Danh Sách 13 Notebook Đã Lưu Trữ

| Thư mục / File | Nguồn (PR / Branch / Tác giả) | Ghi chú | Kích thước | Insight & Phân tích lưu giữ cho M4 Agent / M3 DQ |
|---|---|---|---|---|
| [`Diep/03_m2_eda_insight_1_4.ipynb`](Diep/03_m2_eda_insight_1_4.ipynb) | PR #18 (`origin/eda_insight_diep`) — Diệp | Bản gốc cá nhân (đã gộp vào `shared/03_m2_eda_silver.ipynb`) | 289.9 KB (0.28 MB) | Insight 1–4 gốc: khách mua lại, chu kỳ quay lại, top 10% chi tiêu, người bán bàn giao muộn & bảng gom 12 nhóm danh mục `GROUPS`. |
| [`Long/04_m2_eda_customer_profile.ipynb`](Long/04_m2_eda_customer_profile.ipynb) | PR #21 (`origin/eda/m2-customer-profile-deep-dive`) — Long | Đợt 2 — Customer Profile Deep Dive | 834.5 KB (0.81 MB) | 6 chân dung hành vi (`behavioral_personas`), phát hiện rò rỉ checkout/zombie (`544.2k BRL`), và rủi ro điểm nghẽn đơn lẻ theo danh mục (`category_seller_hhi` / SPOF). |
| [`Long/05_m2_first_to_second_purchase.ipynb`](Long/05_m2_first_to_second_purchase.ipynb) | PR #21 (`origin/eda/m2-customer-profile-deep-dive`) — Long | Đợt 3 — Chuyển đổi Lần 1 → Lần 2 | 836.1 KB (0.82 MB) | Kiến trúc scoring 2 giai đoạn `PG1 → PG2`, tách biệt nhóm B2B (`B2B_Capex_Durable` `0.98%` vs `Bulk_SameSKU_Replenisher` `3.08%`), kiểm soát chống leakage theo 2 mốc `t0`. |
| [`Long/06_m2_review_intelligence.ipynb`](Long/06_m2_review_intelligence.ipynb) | PR #21 (`origin/eda/m2-customer-profile-deep-dive`) — Long | Review Intelligence (NLP tiếng Bồ) | 488.0 KB (0.48 MB) | Bộ phân loại NLP tiếng Bồ Đào Nha (TF-IDF + NMF + regex có phủ định, SQL-portable), phân bổ 4 chiều, và bẫy khảo sát sớm (`premature_survey`). |
| [`Long/07_m2_deeper_customer_signals.ipynb`](Long/07_m2_deeper_customer_signals.ipynb) | PR #21 (`origin/eda/m2-customer-profile-deep-dive`) — Long | NB07 — Deeper Signals & Trajectory | 545.8 KB (0.53 MB) | Sàng lọc tín hiệu OOT (`seller_customer_km_tier`, `pg1_product_photos_tier`, `pg1_seller_cat_breadth_tier`, `silent_friction_risk_tier`), cơ chế fallback người bán thay thế 2 tầng. |
| [`Ngoc/03_eda_silver_ngoc_5_8.ipynb`](Ngoc/03_eda_silver_ngoc_5_8.ipynb) | PR #19 (`origin/eda/ngoc-silver-5-8`) — Ngọc | Bản gốc cá nhân (đã gộp vào `shared/03_m2_eda_silver.ipynb`) | 808.7 KB (0.79 MB) | Insight 5–8 gốc: tuyến giao nội/xuyên bang, tỷ lệ phí ship & đơn nhiều món, động lực phí ship theo khoảng cách/cân nặng, trả góp thẻ tín dụng. |
| [`Ngoc/05_m2_entity_profiling_and_signal_map.ipynb`](Ngoc/05_m2_entity_profiling_and_signal_map.ipynb) | `origin/eda/ngoc-entity-profiling-signals` — Ngọc | Nhánh chưa mở PR (khôi phục tên gốc dưới `Ngoc/`) | 1,033.9 KB (1.01 MB) | Profiling 3 thực thể (Khách hàng · Người bán · Danh mục) và bản đồ tương quan 23 signal cho mô hình (`feature_readiness`). |
| [`Quoc/03_m2_eda_insight_9_12.ipynb`](Quoc/03_m2_eda_insight_9_12.ipynb) | PR #16 (`origin/eda_insight_quoc`) — Quốc | Bản gốc cá nhân (đã gộp vào `shared/03_m2_eda_silver.ipynb`) | 350.9 KB (0.34 MB) | Insight 9–12 gốc: đơn huỷ & đột biến voucher `08/2018`, danh mục kéo doanh thu, tăng trưởng 2018 vs 2017 & Black Friday, yếu tố đi cùng điểm `1–2★`. |
| [`Quoc/08_m2_insight_quyet_dinh.ipynb`](Quoc/08_m2_insight_quyet_dinh.ipynb) | PR #22 (`origin/eda/m2-quoc-08-11`) — Quốc | 6 insight gắn với quyết định của sàn | 169.6 KB (0.17 MB) | Phí vận chuyển đơn nhiều món (`multi_item_freight_ratio`), độ co giãn giảm giá (`discount_elasticity`), và nhóm người bán nhỏ chất lượng cao (`good_small_seller`). |
| [`Quoc/09_m2_don_dau_tien.ipynb`](Quoc/09_m2_don_dau_tien.ipynb) | PR #22 (`origin/eda/m2-quoc-08-11`) — Quốc | Đơn đầu tiên & dữ liệu thu nhập ngoài | 82.4 KB (0.08 MB) | Đối chiếu thu nhập điều tra dân số ngoài (external census income) và nhịp lặp lại theo danh mục (`category_repeat_cadences`). |
| [`Quoc/10_m2_ho_so_khach.ipynb`](Quoc/10_m2_ho_so_khach.ipynb) | PR #22 (`origin/eda/m2-quoc-08-11`) — Quốc | Hồ sơ khách hàng & thói quen thanh toán | 82.6 KB (0.08 MB) | Ma trận tương quan giữa các signal và phân nhóm 6 hồ sơ thói quen thanh toán (`payment_habit_profiles`). |
| [`Quoc/11_m2_nguoi_ban_san_pham.ipynb`](Quoc/11_m2_nguoi_ban_san_pham.ipynb) | PR #22 (`origin/eda/m2-quoc-08-11`) — Quốc | Người bán, sản phẩm và mùa vụ | 177.9 KB (0.17 MB) | Cú sốc đình công xe tải tháng 5/2018 (`truck_strike_flag`) và phân tích hiệu quả giảm giá dịp Black Friday 2017. |
| [`shared/03_m2_eda_silver.ipynb`](shared/03_m2_eda_silver.ipynb) | PR #20 (`origin/eda/m2-tong-hop`) — Nhóm | Hợp nhất PR #16 (Quốc 9–12), PR #18 (Diệp 1–4), PR #19 (Ngọc 5–8) + Mục 13 | 917.8 KB (0.90 MB) | 12+1 insight nền tảng trên tầng Silver sau khi xử lý các góp ý review (regex `\b`, `~has_timestamp_anomaly`, Pareto `18/74`, đột biến voucher `08/2018`). |

*(10 notebook không trùng lặp + 3 bản gốc cá nhân PR `#16`, `#18`, `#19` để tiện tra cứu theo từng thành viên.)*

---

## Kết Quả Kiểm Tra Kỹ Thuật (Audit)

- **Định dạng & Output:** Toàn bộ 13 tệp đều là JSON `nbformat 4.5` hợp lệ và **giữ nguyên output** phục vụ tra cứu.
- **Đường dẫn cá nhân & gói ngoài:** Quét toàn bộ cell nguồn và text output (bỏ qua ảnh base64) **không phát hiện** đường dẫn cá nhân (`/Users/...`, `/home/...`, `C:\Users\...`) hay import `duckdb`.
