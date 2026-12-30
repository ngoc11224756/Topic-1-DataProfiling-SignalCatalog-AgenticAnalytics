# So snapshot theo tháng

Mỗi lần chạy Gold, 12 số được so với các tháng trước. Lệch quá ngưỡng thì ghi `passed = false`, mức P1: chỉ cảnh báo, không dừng pipeline, vì tháng khác thường có thể là thật (ví dụ Black Friday).

## Cách so
- **Mức lệch:** so với trung vị 3 tháng liền trước.
- **Ngưỡng:** mức lệch lớn nhất của 6 tháng bình thường gần nhất, tự tính lại mỗi tháng. Không tính 11/2017 vì có Black Friday.
- **Chưa đủ lịch sử** thì ghi `Not compared`. Cần ít nhất 6 tháng trước đó.

## Ngưỡng ở mốc 31/08/2018
| Số theo dõi | Ngưỡng | Tháng 8 lệch |
|---|---:|---:|
| `days_to_promise_at_handover` (trung bình, đơn 30 ngày gần nhất) | 30,4% | **34,3%** |
| `basket_type` (tỷ lệ từng loại, đơn 30 ngày gần nhất) | 1,4 điểm | **1,5 điểm** |
| `customer_sector` (tỷ lệ từng ngành) | 1,3 điểm | 0,5 điểm |
| `installment_preference` (tỷ lệ từng loại) | 1,4 điểm | 0,3 điểm |
| `product_recent_orders` (tổng) | 8,8% | 5,1% |
| `product_early_bad_reviews` (trung bình, chia 10) | 0,5 điểm | 0,1 điểm |
| `seller_first_30d_orders` (trung bình của người bán vừa xong 30 ngày đầu) | 19,7% | 9,1% |
| `seller_prior_bad_rate` (trung bình) | 1,8 điểm | 0,8 điểm |
| Số đơn toàn sàn, 30 ngày | 10,9% | 0,5% |
| Doanh thu toàn sàn, 30 ngày | 11,1% | 6,4% |
| Người bán có đơn, 30 ngày | 15,8% | 6,1% |
| Món bán được, 30 ngày | 6,8% | 3,8% |

`days_to_promise_at_handover` giảm là thật: ngày hẹn giao rút từ 20,4 ngày sau khi đặt (tháng 7) còn 15,8 ngày (tháng 8).

Bảy signal còn lại, tỷ lệ giao trễ và tỷ lệ bị chê toàn sàn chỉ lưu vào `dq.snapshot_metrics` để xem. Lý do: số giảm một nửa hoặc gấp đôi vẫn dễ lọt ngưỡng, hoặc nhãn chia theo thứ hạng (`product_growth`, `category_growth`), hoặc tự đổi sau mỗi dịp lễ (`category_season`).

## Vì sao chọn 3 tháng và 6 tháng
Thử trên 14 tháng, 07/2017 đến 08/2018, mỗi tháng chỉ dùng dữ liệu trước đó.

| So với | Sai lệch trung bình của 4 số toàn sàn |
|---|---:|
| 1 tháng | 11,8% |
| 2 tháng | 11,5% |
| **3 tháng** | 14,0% |
| 4 tháng | 17,7% |
| 6 tháng | 26,3% |

Một, hai tháng sát hơn một chút, nhưng nếu một tháng cũ bị lỗi thì tháng sau dễ bị báo nhầm. Trung vị của 3 tháng thường loại được tháng lỗi đó.

| Ngưỡng là mức lệch lớn nhất của | Số lần báo / 135 (10 số) | Bắt được khi giảm 30% |
|---|---:|---:|
| 3 tháng | 38 | 70% |
| **6 tháng** | 19 | 61% |
| Toàn bộ lịch sử | 15 | 46% |

Với đủ 12 số, 14 tháng có 24 lần báo.

## Giới hạn
- Chỉ có 14 tháng để thử, và cách so được chọn trên chính dữ liệu này.
- Giảm 30% chỉ bắt được 61%. Lỗi kỹ thuật do các kiểm tra trong [step_trace.md](../pipeline/step_trace.md) bắt.
- Khác với [bộ 3.1](dq_signal_suite.md): bộ đó so phân bố chi tiết với một tháng trước bằng PSI, phần này so số tổng hợp với nhiều tháng.

## Chạy
```bash
# Lần đầu: tính số của 19 tháng cũ (không lưu bảng signal), rồi chạy mốc chính
python -m src.pipeline.gold_signals --dataset-version kaggle_v1 --as-of-date 2018-08-31 --backfill-months 19

# Muốn lưu cả bảng signal của 3 tháng cũ
python -m src.pipeline.gold_signals --dataset-version kaggle_v1 --as-of-date 2018-08-31 --backfill-months 3 --backfill-full
```
Khách hàng, sản phẩm và người bán giữ lịch sử theo `as_of_date`. `gold.order_signals` chỉ giữ mốc mới nhất, vì sau 30 ngày dưới 1% đơn đổi giá trị.
