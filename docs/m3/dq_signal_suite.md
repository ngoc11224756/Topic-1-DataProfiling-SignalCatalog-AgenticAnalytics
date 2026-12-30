# Bộ kiểm tra chất lượng cho signal và Silver (việc 3.1)

Bộ kiểm tra trả lời hai câu hỏi trước khi dùng số liệu: dữ liệu đã làm sạch có còn lỗi nặng không, và từng signal có đáng tin không. Mỗi kiểm tra cho kết quả đạt hoặc không đạt, kèm số dòng lỗi.

## Cách chạy
```bash
# Bản chính, tự so với cuối tháng trước
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint python pyspark-etl -m src.dq.suite --dataset-version kaggle_v1 --as-of-date 2018-08-31

# Bản dữ liệu khác, tự so với kaggle_v1 cùng ngày
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint python pyspark-etl -m src.dq.suite --dataset-version eval_injected_v1
```
Thêm `--output <file>.csv` để lưu kết quả. Lệnh chỉ đọc dữ liệu, không ghi vào MinIO hay PostgreSQL. Mã thoát là `1` khi có lỗi P0, `0` khi không có.

- **P0:** lỗi chắc chắn làm sai số liệu, cần dừng lại sửa.
- **P1:** dấu hiệu bất thường, cần người xem.

## Kiểm tra từng signal (15 signal × 3)
| Loại | Câu hỏi | Không đạt khi |
|---|---|---|
| `missing` | Có thiếu dữ liệu không? | Signal bắt buộc: có dòng trống (P0). Signal được phép trống: tỷ lệ có giá trị giảm quá mức cho phép so với tham chiếu (P1) |
| `range` | Có giá trị vô lý không? | Có ít nhất một dòng sai (P0) |
| `distribution` | Phân bố có thay đổi lạ không? | Chỉ số PSI vượt ngưỡng (P1) |

**PSI** đo mức khác nhau giữa hai phân bố: 0 là giống hệt, càng lớn càng khác. Cột số được chia thành 10 khoảng. PSI chỉ tính trên các dòng có giá trị. Khi mẫu nhỏ, ngưỡng tự nới thêm `(số nhóm − 1) × (1/n + 1/m)`, vì mẫu nhỏ tự dao động nhiều hơn.

| Signal | Giảm tối đa của tỷ lệ có giá trị | Giá trị vô lý | Ngưỡng PSI |
|---|---:|---|---:|
| `monetary_total` | Không được trống | Số âm | 0,10 |
| `customer_sector` | 2% (`unknown` tính là trống) | Ngoài danh sách ngành | 0,10 |
| `installment_preference` | Không được trống | Ngoài danh sách; tiền góp âm; số kỳ dưới 1 | 0,10 |
| `customer_status` | Không được trống | Ngoài danh sách; trạng thái không khớp số ngày từ khi nhận hàng | 0,10 |
| `basket_type` | Không được trống | Không khớp số món, số người bán của đơn | 0,10 |
| `region_late_risk` | 2% | Ngoài danh sách; tỷ lệ trễ ngoài 0–1; có nhãn mà thiếu tỷ lệ | 0,10 |
| `days_to_promise_at_handover` | 2% | Ngày bàn giao trước lúc mua hoặc sau mốc tính | 0,10 |
| `product_recent_orders` | Không được trống | Âm, hoặc lớn hơn tổng đơn của sàn trong 28 ngày | 0,10 |
| `product_growth` | 50% | Ngoài danh sách; có nhãn mà không có đơn gần đây | 0,10 |
| `category_growth` | 10% | Ngoài danh sách; một ngành có nhiều nhãn | 0,25 |
| `category_season` | 15% | Dịp lễ lạ; một ngành có nhiều nhãn | 0,10 |
| `product_early_bad_reviews` | 10% | Ngoài 0–10 | 0,10 |
| `seller_order_drop` | 30% | Lớn hơn 1; bằng 1 mà vẫn có đơn trong 30 ngày | 0,10 |
| `seller_first_30d_orders` | Không được trống | Dưới 1, hoặc lớn hơn tổng đơn của người bán | 0,10 |
| `seller_prior_bad_rate` | 10% | Ngoài 0–1 | 0,10 |

## Vì sao chọn các ngưỡng này
Nhóm tính lại 15 signal ở cuối mỗi tháng từ 11/2017 đến 08/2018 rồi so từng cặp tháng liền nhau, để biết số liệu tự thay đổi bao nhiêu khi không có lỗi.

- **12 signal có PSI cao nhất khoảng 0,03**, nên 0,10 cách xa mức dao động bình thường.
- **`seller_order_drop` tới 0,095** vì chỉ có khoảng 300 người bán. Phần nới theo mẫu nhỏ đưa ngưỡng lên 0,16.
- **`category_growth` tới 0,16** vì nhãn tính theo ngành, một ngành đổi nhãn kéo theo hàng trăm sản phẩm. Ngưỡng là 0,25.
- **`category_season` thay đổi sau mỗi dịp lễ.** Bộ kiểm tra bỏ qua dịp lễ vừa diễn ra và 42 ngày sau đó. Các dịp còn lại không đổi.
- **Mức giảm của tỷ lệ có giá trị** đặt cao hơn mức giảm lớn nhất từng thấy. `product_growth` có mức cao nhất vì chỉ gắn cho khoảng 200 sản phẩm.

Tháng 12/2017 dao động mạnh hơn do lịch sử còn ngắn, nên không dùng để đặt ngưỡng. So với tháng trước chỉ nên dùng cho mốc từ 02/2018.

## Kiểm tra Silver
- **Khoá chính (P0):** 8 bảng không trùng, không thiếu khoá.
- **Tiền hàng của đơn khớp tổng các món (P0):** bắt lỗi nối bảng làm nhân tiền (`EDA-OLI-01-003`).
- **Lỗi nặng M1 (P1):** sai thứ tự thời gian, đơn đã giao thiếu ngày, đánh giá trước khi mua, hạn gửi hàng bất hợp lý, tên thành phố chưa chuẩn hoá, ngành chưa dịch, cân nặng không dương, toạ độ ngoài Brazil.
- **Lỗi cơ bản khác (P1):** cột bắt buộc bị trống, sai kiểu, sai khoá ngoại, trạng thái lạ, giá không dương, điểm ngoài 1–5.

Kiểm tra P1 không đạt khi số dòng lỗi **chưa gắn cờ** vượt 0,1%, hoặc tổng số dòng lỗi tăng hơn 0,1% số dòng của bảng so với bản tham chiếu. Lỗi rất nhỏ vẫn được đếm nhưng không báo động.

## Kết quả
| Phép thử | Kết quả |
|---|---|
| `kaggle_v1`, mốc 31/08/2018 | 74/74 đạt |
| Chạy lùi 7 mốc cuối tháng, 02–08/2018 | 0 lần báo nhầm trên 45 kiểm tra signal mỗi mốc |
| Lần lượt xoá 60% giá trị, đưa 0,5% giá trị sai, làm lệch 30% ở từng signal | Bắt được 45/45 |

## Giới hạn
- Ngưỡng được đặt trên chính các tháng dùng để chạy lùi, nên kết quả "0 lần báo nhầm" chưa phải bằng chứng độc lập.
- Khi so một bản với chính nó ở tháng trước, lỗi có sẵn ở cả hai tháng sẽ không lộ ra ở phần phân bố. Bản nghi có lỗi cần so với `kaggle_v1`.
- Giá trị lạ nhưng vẫn trong khoảng (ví dụ giá cao bất thường) thuộc việc 3.2, dùng z-score và IQR.
- Kết quả chưa ghi vào PostgreSQL. Định dạng đã khớp bảng `dq.dq_check_results` để nối vào pipeline ở việc 3.4.
