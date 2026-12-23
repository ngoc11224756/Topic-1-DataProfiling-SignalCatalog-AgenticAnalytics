# Nhật ký review M1

Ghi nhận góp ý review PR #6 và cách đã xử lý. Tách khỏi [báo cáo tổng hợp M1](m1_tonghop_report.md) để báo cáo chỉ giữ kết quả.

## Góp ý PR #6

| Người góp ý | Nhận xét | Đã xử lý |
|---|---|---|
| Long | Hỗ trợ `_corrupt_record`; báo nhầm "không có khoá" ở `order_items`; bảng 2017/2018 nhân dòng | Long sửa trong `32e21b1` |
| Long | Ghi `by_priority_final` vào `manifest.json`; bỏ đường dẫn cá nhân trong `setup_wsl.sh` | Long sửa trong `29736b6` |
| Ngọc, Diệp | P0 lẫn đặc thù tự nhiên | Đặc thù tự nhiên tối đa P1 (đã chốt) |
| Ngọc, Diệp | Sổ chưa cập nhật theo notebook 02 | Notebook 02 ghi `verdict_final`, `priority_final`, `n2_conclusion`; `cleaning_rules.csv` có `issue_id` |
| Ngọc, Diệp | 473 + 12 đơn hẹn giao trước ngày giao vận chuyển/lúc duyệt bị xếp là lỗi | Thứ tự ngày chỉ kiểm theo quy trình khai báo (`TIME_FLOW`) |
| Diệp | Giao trễ tính hai cách; tiền chưa làm tròn | `datediff(delivered, estimated) > 0` ở mọi chỗ; làm tròn xu: 380 → 303 |
| Ngọc, Diệp | Đánh giá trước lúc mua phải so theo ngày | 74 → 64 |
| Ngọc | Cột `action` trống; thiếu báo cáo văn bản; GMV | Mọi phát hiện có cách xử lý; báo cáo này; GMV chỉ `price` |
| Diệp | Thêm `m1_issues.md` theo khung, có cột ảnh hưởng | Cột `impact` trong `issues.csv`; `m1_issues.md` sinh bằng `scripts/build_m1_issues.py`: chỉ ghi vấn đề P0/P1 và vấn đề đã xác nhận (25), phần còn lại ở `issues.csv` |
| Diệp | Sắp notebook 01 theo bước 1.1–1.6, mỗi mục có "Nhận xét", thêm mục 8 | Đổi tên mục theo bước; "Nhận xét" in từ code; thêm mục 08. Không đổi chỗ ô (đổi chỗ ô dễ làm hỏng biến dùng chung; tên mục đã ghi số bước) |
| Long #1 | 80 đơn không có `payment_sequential = 1` | EDA-OLI-07: lấy lượt đầu bằng `ROW_NUMBER()` |
| Long #2 | Không có sản phẩm/người bán chưa bán | EDA-REL-02 `catalog_only_sold`: căn cứ cho M4 từ chối, hạn chế M5 |
| Long #3 | Lỗi chính tả tên cột, danh mục | EDA-OLI-08 (lỗi thật, P1): đổi tên ở Silver. Không có `home_confort_2` trong dữ liệu |
| Long #4 | Đánh giá trước khi nhận hàng | EDA-OLI-03 so theo ngày: 5.126 (8.319 nếu so timestamp); cờ `is_reviewed_before_delivery` |
| Long #6 | ZIP mất số 0 đầu | EDA-TYP-01 `leading_zero_code` (tổng quát, mọi cột mã): giữ chuỗi 5 ký tự |
| Long #5 | `avg_review_score` tính trên đơn nào | Ghi nhận 2.863 đánh giá của đơn chưa giao (EDA-OLI-03); **chốt ở M2** |
| Long #7 | Tỷ lệ phí ship/giá, tương quan với cân nặng | **Chuyển M2** (đặc trưng), M3 (ngưỡng ngoại lai) |
| Quốc (họp 22/12) | Xác nhận 8 vấn đề P1 còn "chưa" | Xác nhận cả 8; "một đơn nhiều đánh giá" đổi từ lỗi thật sang đặc thù tự nhiên (P1); gộp "tháng thưa" với "tháng cuối chưa giao" |
