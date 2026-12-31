# Trace từng bước và cách tìm chỗ sai

Mỗi khúc của pipeline được kiểm tra ngay khi xong. Sai ở đâu thì dừng ở đó, nên biết được lỗi do dữ liệu, do tính toán, do gộp bảng hay do lưu database.

| Khúc (`phase`) | Kiểm tra | Sai thì `error_cause` là |
|---|---|---|
| `ingest`: raw vào Bronze | Thiếu file, thiếu cột, dòng hỏng; số dòng so với bộ Olist gốc (P1) | `data` |
| `clean`: Bronze thành Silver | Đếm lại khoá từ Bronze, Silver phải có đúng chừng đó dòng | `calculation` |
| `read`: đầu vào của Gold | Khoá trống, trùng; cột bắt buộc trống, tiền âm; tiền của đơn khớp tổng các món | `data` |
| `compute`: tính từng phần | Mỗi khoá một dòng, đủ đối tượng | `calculation` |
| `merge`: gộp thành bảng Gold | Đủ dòng, tổng 15 signal bằng trước khi gộp, 24 check của Gold | `merge` |
| `load`: lưu PostgreSQL | Số dòng và tổng 15 signal khớp với lúc tính. Sai thì hoàn tác, dữ liệu cũ còn nguyên | `database` |
| `export`: ghi Parquet | | `storage` |
| `compare`: so theo tháng | Xem [month_change.md](../m3/month_change.md), chỉ cảnh báo | |

Lỗi không đọc, ghi được MinIO ở `ingest` và `read` được ghi là `storage`. Số dòng raw lệch chỉ cảnh báo, vì có bản dữ liệu cố ý khác bản gốc.

## Log nằm ở đâu
1. **File `data/logs/<run_id>.jsonl`**: ghi ngay tại từng bước, trước khi đụng tới PostgreSQL. Database hỏng vẫn đọc được. Thư mục `data/` không được đẩy lên GitHub.
2. **Bảng `dq.pipeline_steps`** (từng bước) và **`dq.dq_check_results`** (từng kiểm tra, cột `phase`).

Mật khẩu PostgreSQL và MinIO được che trong nội dung lỗi.

## Xem lỗi gần nhất
```sql
SELECT run_id, phase, step_name, error_cause, error_message
FROM dq.pipeline_steps
WHERE status = 'FAILED'
ORDER BY started_at DESC
LIMIT 5;
```

## Đã thử
Chèn lỗi vào dữ liệu `kaggle_v1`, mốc 31/08/2018:

| Lỗi chèn vào | Báo đúng chỗ |
|---|---|
| Lặp 50 dòng `order_items` | `read/silver.order_items`, `data`, kèm mã đơn |
| Tiền của khách bị tách theo đơn | `compute/customer_signals.money`, `calculation` |
| Gộp làm mất món chưa đủ 10 đánh giá | `merge/product_signals`, `merge` |
| 3 khách bị ghi tiền bằng 0 khi lưu | `load/swap_snapshot`, `database` |
| PostgreSQL tắt giữa lúc lưu | Không ghi được vào bảng, file `.jsonl` vẫn có đủ |
| Silver mất khoảng 1% đơn | `clean/bronze_rows_accounted`, `calculation` |

Trong 4 lỗi đầu, snapshot Gold cũ còn nguyên.
