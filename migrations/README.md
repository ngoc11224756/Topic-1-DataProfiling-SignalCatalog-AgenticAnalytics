# Hướng dẫn thư mục `migrations/`

## 1. Kiến trúc 2 lớp của `migrations/`

Thư mục này kết hợp hai cơ chế chuẩn để vừa **an toàn cho database dùng chung**, vừa **dễ đọc và không sinh quá nhiều file mới khi sửa view**:

- **`001`–`008` (migration đánh số, append-only):** Do `yoyo-migrations` quản lý qua bảng `_yoyo_migration`. Mỗi file chỉ chạy **đúng 1 lần** cho mỗi database — dùng cho schema, bảng, cột, index, extension, role và guardrail.
- **`views/*.sql` (repeatable views):** Tự động chạy idempotent (`CREATE OR REPLACE VIEW` + `COMMENT ON` + `GRANT SELECT`) mỗi lần gọi `apply_migrations()` (`python -m src.common.db`), ngay sau khi `yoyo` chạy xong các file đánh số. Vì vậy, **sửa view không cần tạo thêm `008`, `009`**.
- `yoyo` chỉ quét trực tiếp các file `.sql`/`.py` ở cấp 1 của `migrations/`, nên tự động bỏ qua `README.md` và thư mục con `views/`.

---

## 2. Chỉ mục toàn bộ file SQL

| File | Mục đích / đối tượng chính | Ghi chú / Trạng thái hiện tại |
|---|---|---|
| [001_init_schemas.sql](001_init_schemas.sql) | Tạo schema `gold`, `dq`, role chỉ đọc `agent_reader` và default privileges `SELECT`. | Đang hiệu lực. Mật khẩu của `agent_reader` được set lúc runtime từ `.env`. |
| [002_dq_tables.sql](002_dq_tables.sql) | Tạo bảng `dq.pipeline_runs`, `dq.dq_check_results` và các index audit. | Đang hiệu lực. |
| [003_location_ref.sql](003_location_ref.sql) | Bật `pg_trgm`, tạo + seed `gold.state_ref` (27 bang) và tạo `gold.city_ref` kèm GIN index. | Đang hiệu lực (`gold.city_ref` được đồng bộ dữ liệu bởi pipeline). |
| [004_gold_signals.sql](004_gold_signals.sql) | Tạo schema tạm `staging` (không cấp quyền cho `agent_reader`) và 4 bảng `gold.*_signals` + index. | Đang hiệu lực; được bổ sung thêm 2 cột nullable ở `006_gold_view_fixes.sql`. |
| [005_gold_views.sql](005_gold_views.sql) | Bản đầu của 4 view `gold.v_*` và toàn bộ `COMMENT ON` cho 4 bảng nền + 4 view. | **Phần view đã bị thay thế** bởi `views/gold_views.sql`. Phần `COMMENT ON` của 4 bảng nền vẫn đang hiệu lực. |
| [006_gold_view_fixes.sql](006_gold_view_fixes.sql) | Thêm 2 cột nullable (`purchased_product_ids`, `order_estimated_ts`) và sửa lần 1 cho 4 view `gold.v_*`. | **Phần `ALTER TABLE` và 2 `COMMENT ON COLUMN` bảng nền (`purchased_product_ids`, `order_estimated_ts`) vẫn đang hiệu lực.** Phần view đã bị thay thế bởi `views/gold_views.sql`. |
| [007_gold_hardening.sql](007_gold_hardening.sql) | Áp dụng guardrail cho `agent_reader` (`statement_timeout`, `work_mem`, read-only) và tạo bảng `gold.snapshot_registry`. | Đang hiệu lực. |
| [008_pipeline_step_trace.sql](008_pipeline_step_trace.sql) | Tạo `dq.pipeline_steps` (trace từng bước), `dq.snapshot_metrics` (số tổng hợp mỗi tháng) và cột `phase` của `dq.dq_check_results`. | Đang hiệu lực. |
| [views/gold_views.sql](views/gold_views.sql) | **Nguồn chuẩn duy nhất (repeatable)** cho cả 4 view `gold.v_*`, toàn bộ `COMMENT ON` của view/cột view và `GRANT SELECT` cho `agent_reader`. | **Luôn là bản mới nhất** — tự chạy lại mỗi lần gọi `python -m src.common.db`. |

---

## 3. Bản đồ nhanh — "Xem schema hiện tại ở đâu?"

- **Schemas, role `agent_reader` & guardrails:** [001_init_schemas.sql](001_init_schemas.sql) + [007_gold_hardening.sql](007_gold_hardening.sql)
- **Bảng DQ audit (`dq.pipeline_runs`, `dq.dq_check_results`):** [002_dq_tables.sql](002_dq_tables.sql), [008_pipeline_step_trace.sql](008_pipeline_step_trace.sql) (trace, số theo tháng)
- **Bảng tham chiếu địa lý (`gold.state_ref`, `gold.city_ref`):** [003_location_ref.sql](003_location_ref.sql)
- **4 bảng Gold signals + cột bổ sung + `gold.snapshot_registry`:** [004_gold_signals.sql](004_gold_signals.sql), [006_gold_view_fixes.sql](006_gold_view_fixes.sql) (`ALTER TABLE`), [007_gold_hardening.sql](007_gold_hardening.sql)
- **4 Gold action views mới nhất (`gold.v_*`):** [views/gold_views.sql](views/gold_views.sql)
- **Từ điển nghiệp vụ, ngưỡng & quy tắc từ chối M4:** [gold_data_dictionary.md](../docs/m2/gold_data_dictionary.md), [signal_catalog.md](../docs/m2/signal_catalog.md)
- **Đối chiếu số liệu snapshot trực tiếp:** [gold_snapshot_report.sql](../scripts/gold_snapshot_report.sql), [PIPELINE_QUICKSTART.md](../docs/PIPELINE_QUICKSTART.md)

---

## 4. Cách chạy migration

Luôn chạy qua helper của dự án để áp dụng đủ cả migration đánh số (`yoyo`), `migrations/views/*.sql` và đồng bộ mật khẩu `agent_reader`:

```powershell
# Trên host (đọc kết nối từ .env)
python -m src.common.db

# Hoặc trong Docker
docker compose --env-file .env -f docker/docker-compose.yml run --rm --entrypoint python pyspark-etl -m src.common.db
```

> **Không chạy lệnh `yoyo apply` trực tiếp**, vì CLI `yoyo` sẽ bỏ qua `migrations/views/*.sql` và bỏ qua bước `sync_agent_reader_password()`.

---

## 5. 4 quy tắc bắt buộc khi thay đổi DB

1. **Không sửa hoặc xóa `001`–`008`** sau khi file đã merge lên `main` hoặc đã áp dụng trên Neon / database của nhóm.
2. **Thay đổi bảng / cột / index / role** → tạo file đánh số mới `009_<mo_ta>.sql` (có thể sửa nhiều lần trong cùng file mới khi PR chưa merge và chưa chạy lên Neon).
3. **Thay đổi view Gold (`gold.v_*`)** → sửa trực tiếp [views/gold_views.sql](views/gold_views.sql); chỉ thêm cột mới vào cuối (`CREATE OR REPLACE VIEW` không cho đổi thứ tự hoặc xóa cột cũ).
4. **Trong các file `00X_*.sql` do `yoyo` chạy**, không đặt dấu `;` bên trong chuỗi nháy đơn `'...'` (ví dụ trong `COMMENT ON`), tránh lỗi tách lệnh của `yoyo`.
