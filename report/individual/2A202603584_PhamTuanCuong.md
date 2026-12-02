# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Phạm Tuấn Cường
- MSSV: 2A202603584
- Lớp: L34 Track 2
- Repo bài nộp: [https://github.com/Ptuancuong/K5-L3L4-Track2-DAY18-PhamTuanCuong-2A202603584-Data-Pipelines](https://github.com/Ptuancuong/K5-L3L4-Track2-DAY18-PhamTuanCuong-2A202603584-Data-Pipelines)
- Commit được nộp: 54620dc (code và log; commit sau chỉ cập nhật báo cáo)
- Môi trường: Python 3.12.10, Windows 11 Pro (10.0.26200), pytest 8.4.2 trong `.venv`.

## 2. Tóm tắt cách làm

Toàn bộ code nằm trong [lab/src/template.py](../../lab/src/template.py); không sửa `pipeline_engine.py`, raw-data, test hay manifest (`python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`).

Luồng dữ liệu mô phỏng: bảng nguồn `cod_shipments` ghi WAL → replication slot đọc WAL thành envelope Debezium (`op`, `lsn`, `before`, `after`) + tombstone → broker Kafka cục bộ (6 partition, key = shipment_id) → consumer at-least-once ghi vào sink `cod_settlement` (merge hoặc append) rồi mới commit offset. Ghi đơn hàng + sự kiện đi qua transactional outbox để tránh dual write; schema của value được kiểm BACKWARD trước khi đăng ký.

M3 dùng bốn lượt đối chứng, mỗi lượt với broker và sink mới: (1) merge không crash = golden, (2) merge crash sau 4 thông điệp rồi replay, (3) append không crash = baseline, (4) append crash sau 4 thông điệp rồi replay.

Giới hạn mô phỏng: SQLite in-memory thay Postgres, `wal_log` là bảng thường thay WAL thật, "lag" là tổng `payload_bytes` chứ không phải byte LSN thật, broker là list trong bộ nhớ không có rebalance/retention. Kết quả chứng minh logic, không chứng minh hành vi vận hành của Postgres/Kafka/Debezium thật.

## 3. Kết quả và bằng chứng

Log: [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed`) và [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed`), cả hai exit code 0. Smoke `python lab/src/template.py` chạy sạch.

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2 passed.

Quan sát: seed có 10 vận đơn; sau khi cập nhật `LX-HOP-001` qua 3 trạng thái và xóa cứng `LX-DEL-001`, nightly batch trả về 9 dòng, `batch_saw_delete=False` và `batch_saw_intermediate_failed=False` (batch chỉ thấy `COD_COLLECTED`). CDC thấy chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, 1 sự kiện `op="d"` (`after=None`, `before.shipment_id="LX-DEL-001"`) và 1 tombstone (`value=None`). Slot được tạo trước khi insert; tombstone được lọc bằng `isinstance(e["value"], dict)` trước khi đọc `op`.

### M2 — Transactional Outbox

Lệnh: `... -k m2 -q` → 3 passed.

`write_order_and_outbox_atomic` đặt `insert_shipment` và `insert_outbox_event` trong cùng `with db.transaction()`. Khi `fail_after_order=True`, `RuntimeError` được ném giữa hai lần ghi → ROLLBACK, cả `cod_shipments` và `outbox_events` đều rỗng. `route_outbox_event` gửi tới `logix.outbox.event.Shipment`, key = `aggregateid`, value = payload đã `json.loads`, headers `event_id`/`event_type`; 3 sự kiện của `LX-KEY-99` cùng một partition và giữ thứ tự CREATED → IN_TRANSIT → COD_COLLECTED.

### M3 — Crash-and-Replay Proof

Lệnh: `... -k m3 -q` → 2 passed. Edge: `test_multiple_crashes_still_match_golden_checksum` (crash sau 2 và 8), `test_append_control_isolates_replayed_rows`, `test_tombstone_only_batch_does_not_crash_consumer` đều pass.

Kết quả chạy `run_crash_and_replay_proof(crash_after_n=4)`:

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
| ---------------------------------- | --------: | --------------: | -------------------------------------------------------------------- |
| 1. Merge, không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge, crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append, không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append, crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- Merge sau replay khớp golden cả 3 chỉ số (`merge_matches_golden=True`): upsert theo `shipment_id` với chặn LSN đơn điệu nên ghi lại 4 thông điệp đầu không đổi kết quả.
- Sai số do **kiểu sink append**: 12 − 5 = 7 dòng thừa ngay cả khi không crash, vì append lưu mọi lần cập nhật (kể cả retry trùng `LX-2002` lsn=109) và không xóa được `LX-2003`.
- Sai số **tăng thêm do replay**: 16 − 12 = 4 dòng (`replay_extra_rows=4`), đúng bằng 4 thông điệp đã ghi sink nhưng chưa commit offset trước crash; tổng COD tăng thêm 10.900.000 − 7.850.000 = 3.050.000 đồng.

Offset chỉ được commit sau khi vòng lặp chạy hết; khi crash, `SimulatedCrashError` được ném trước bước commit nên lần replay đọc lại từ offset 0.

### M4 — Replication Slot Hygiene

Lệnh: `... -k m4 -q` → 1 passed.

Khi connector bị pause và có 12 lần ghi noise (4096 byte mỗi lần), lag = 50.918 byte > ngưỡng 32.768 → `alert_triggered=True`. Resume + heartbeat đưa `confirmed_flush_lsn` lên LSN của heartbeat → lag = 0. Drop slot + `reclaim_wal()` → retained WAL = 0.

### M5 — Schema Evolution BACKWARD

Lệnh: `... -k m5 -q` → 2 passed.

- v1: chưa có schema → đăng ký version 1.
- v2: thêm `cod_fee_vnd` có `default: 0` → chấp nhận, version 2.
- v3: thêm `customs_clearance_code` required không default → từ chối, `breaking_fields=["customs_clearance_code"]`, lý do "New field 'customs_clearance_code' is required but has no default".
- v4: `cod_amount_vnd` đổi `int → string` → từ chối, `breaking_fields=["cod_amount_vnd"]`. Version không tăng khi bị từ chối.

Đây là bộ quy tắc BACKWARD đã giản lược của lab, không phải toàn bộ quy tắc Avro/Schema Registry (ví dụ không xét xóa trường, type promotion, union).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Đối chiếu [debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json) với engine: `plugin.name=pgoutput` + `publication.name=logix_pub` + `table.include.list` tương ứng `PUBLICATION_TABLES`; `slot.name=logix_cod_slot` giống slot ở M4; `tombstones.on.delete=true` sinh tombstone như M1; `heartbeat.action.query` ghi vào `debezium_heartbeat` như `emit_heartbeat`; SMT `EventRouter` với `route.by.field=aggregatetype`, `event.key=aggregateid` và `route.topic.replacement=logix.outbox.event.${routedByValue}` chính là logic `route_outbox_event`. Không chạy cụm Docker thật.

## 4. Quyết định kỹ thuật

**Commit offset sau khi ghi sink, chỉ khi cả batch thành công.** Đầu vào: danh sách thông điệp chưa commit theo thứ tự LSN; đầu ra: số thông điệp đã xử lý và offset `max_offset + 1` cho từng partition. Đánh đổi: thứ tự này cho at-least-once — không mất dữ liệu nhưng có thể ghi lặp sau crash — nên sink phải idempotent (merge/upsert có chặn LSN và watermark delete). Nếu commit trước khi ghi sẽ thành at-most-once và mất 4 thông điệp khi crash. Commit theo cả batch đơn giản nhưng làm số thông điệp phải replay lớn hơn so với commit từng thông điệp; trong production thường commit định kỳ và dựa vào sink idempotent hoặc transaction Kafka để đạt exactly-once hiệu quả.

## 5. Khó khăn và cách xử lý

- Python hệ thống chưa có pytest, nên `import pytest` báo `ModuleNotFoundError`.
- Cách xử lý: tạo `.venv` rồi cài `lab/config/requirements.txt` (pytest 8.4.2).
- Kiểm tra lại: autograder 10 passed.


## 6. Tự đánh giá và sử dụng AI

| CP | Kết quả |
| -- | ------------------------------------------------------------- |
| M1 | Đạt — 2/2 test, đủ hành vi theo rubric |
| M2 | Đạt — 3/3 test |
| M3 | Đạt — 2/2 test + edge; merge khớp golden, append 12 → 16 |
| M4 | Đạt — 1/1 test |
| M5 | Đạt — 2/2 test |

AI: dùng Claude Code (Anthropic) để đọc đề. Kiểm chứng: chạy `check_frozen.py`, smoke, autograder (10 passed), edge + frozen (18 passed) và in kết quả từng hàm để đối chiếu số liệu trong bảng M3.

## 7. Tài liệu tham khảo

- Tài liệu đề bài trong repo: `docs/student_guide.md`, `docs/exercises.md`, `docs/RUBRIC.md`, `docs/references/`.
- Không dùng nguồn ngoài khác.
