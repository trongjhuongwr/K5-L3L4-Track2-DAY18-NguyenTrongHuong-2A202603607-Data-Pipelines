# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- **Họ và tên:** NguyenTrongHuong *(vui lòng bổ sung dấu tiếng Việt chính xác nếu cần)*
- **MSSV:** `2A202603607`
- **Lớp:** `K5 · L3/L4 · Track2`
- **Repo bài nộp:** [K5-L3L4-Track2-DAY18-NguyenTrongHuong-2A202603607-Data-Pipelines](https://github.com/trongjhuongwr/K5-L3L4-Track2-DAY18-NguyenTrongHuong-2A202603607-Data-Pipelines)
- **Commit được nộp:** Code hoàn thiện M1–M5 tại `f7a5d23` (chia theo milestone: M1 `2ed9b5c`, M2 `f792f5c`, M3 `dd2a7a1`, M4 `ab8b56c`, M5 `f7a5d23`), log kiểm thử tại `252281b`, báo cáo ở commit kế tiếp trên nhánh `main`
- **Môi trường thực tế:** `Windows-11-10.0.26300-SP0`, Python `3.13.13` (`.venv`), `pytest==8.4.2`

---

## 2. Tóm tắt cách làm

Bài làm hoàn thiện toàn bộ 7 hàm TODO trong [lab/src/template.py](../../lab/src/template.py) cho 5 milestone cốt lõi (M1–M5) trên engine mô phỏng cục bộ [lab/src/pipeline_engine.py](../../lab/src/pipeline_engine.py):

1. **Luồng CDC → Outbox → Sink:**
   - **M1:** Khởi tạo replication slot `logix_m1_slot` ở `start_lsn=0` trước khi nạp dữ liệu seed, thực hiện chuỗi cập nhật trạng thái và xóa cứng (`DELETE`), sau đó đối chiếu luồng đọc batch (`extract_nightly_batch`) với luồng đọc WAL CDC (`read_cdc_events`).
   - **M2:** Gói thao tác ghi bảng nghiệp vụ `cod_shipments` và bảng `outbox_events` trong cùng một ACID transaction (`with db.transaction():`) để triệt tiêu lỗi Dual Write, đồng thời định tuyến sự kiện outbox sang Kafka theo topic `logix.outbox.event.<aggregatetype>` với khóa phân vùng `aggregateid`.
   - **M3:** Cài đặt consumer ngữ nghĩa *at-least-once* (`consume_batch_with_sink`) đọc theo thứ tự LSN, xử lý an toàn tombstone (`value=None`), áp dụng vào `CodSinkTable` trước khi commit offset (`offset + 1`), và thực hiện **4 lượt đối chứng** để chứng minh tính toàn vẹn của `merge` sink khi crash & replay so với sự sai lệch của `append` sink.
   - **M4:** Mô phỏng connector tạm dừng trong khi bảng ngoài publication (`audit_noise`) tiếp tục ghi làm phình WAL bị ghim bởi replication slot, sau đó khôi phục bằng heartbeat và dọn slot + reclaim WAL.
   - **M5:** Cài đặt kiểm tra tương thích `BACKWARD` (tập quy tắc giản lược) trong `LocalSchemaRegistry`.

2. **Giới hạn mô phỏng:**
   - `SourceDatabase` sử dụng SQLite `:memory:` để mô phỏng bảng OLTP, `wal_log`, `publication` và `replication_slots`; `LocalKafkaBroker` mô phỏng chia partition bằng MD5 và lưu offset trong bộ nhớ; `LocalSchemaRegistry` mô phỏng lưu phiên bản JSON schema cục bộ.
   - Mô phỏng này giúp kiểm chứng logic transaction, tombstone, LSN guard và offset commit một cách tất định trên laptop, nhưng không thay thế vận hành thực tế của PostgreSQL logical decoding (`pgoutput`), Kafka KRaft, Debezium Connect hay Confluent/Apicurio Schema Registry.

---

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [../../lab/src/template.py](../../lab/src/template.py)
- **Log kiểm thử core (autograder):** [../../lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed in 0.05s`, exit code `0`)
- **Log kiểm thử biên & FROZEN:** [../../lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed in 3.13s`, exit code `0`)
- **Kiểm tra FROZEN:** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

- **Hàm triển khai:** `run_delete_visibility_drill` trong [../../lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v` (đạt 2/2 test trong [pytest-core.txt](../../lab/results/pytest-core.txt))
- **Kết quả quan sát thực tế:**
  - Luồng **Nightly Batch** (`extract_nightly_batch(since_ts_ms=0)`) chỉ trả về **9 dòng**: `['LX-1001', 'LX-1002', 'LX-1003', 'LX-1004', 'LX-1005', 'LX-1006', 'LX-1007', 'LX-1008', 'LX-HOP-001']`. `batch_saw_delete = False` (hoàn toàn không thấy `LX-DEL-001` đã bị `DELETE`) và `batch_saw_intermediate_failed = False` (`LX-HOP-001` chỉ còn trạng thái cuối `COD_COLLECTED`).
  - Luồng **Log-based CDC** (`read_cdc_events("logix_m1_slot", include_tombstones=True, advance_slot=True)`) bắt được:
    - `1` sự kiện xóa (`op="d"`, `before` chứa `LX-DEL-001`, `after=None`).
    - `1` bản ghi tombstone (`key="LX-DEL-001"`, `value=None`) — cần kiểm tra `isinstance(evt["value"], dict)` trước khi đọc payload để tránh `TypeError`.
    - Đầy đủ 4 trạng thái theo đúng thứ tự LSN của `LX-HOP-001`: `['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`.

### M2 — Transactional Outbox

- **Hàm triển khai:** `write_order_and_outbox_atomic`, `route_outbox_event` trong [../../lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v` (đạt 3/3 test trong [pytest-core.txt](../../lab/results/pytest-core.txt))
- **Kết quả quan sát thực tế:**
  - Khi `fail_after_order=False`, hàm mở `with db.transaction():`, ghi thành công cả bảng `cod_shipments` (1 dòng) và `outbox_events` (1 dòng với `aggregateid="LX-OBX-01"`), trả về `True`.
  - Khi `fail_after_order=True`, `RuntimeError` được ném sau lệnh `insert_shipment` và trước `insert_outbox_event`; transaction tự động `ROLLBACK` nên cả hai bảng `cod_shipments` và `outbox_events` đều còn `0` dòng (không sinh dữ liệu mồ côi / Dual Write).
  - `route_outbox_event` định tuyến đúng tới topic `logix.outbox.event.Shipment`, key bằng `aggregateid` (`"LX-KEY-99"`) nên cả 3 thông điệp của cùng vận đơn rơi vào đúng 1 partition và giữ thứ tự `['CREATED', 'IN_TRANSIT', 'COD_COLLECTED']`, kèm headers `event_id` và `event_type`.

### M3 — Crash-and-Replay Proof

- **Hàm triển khai:** `consume_batch_with_sink`, `run_crash_and_replay_proof` trong [../../lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:**
  - `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v` (đạt 2/2 test trong [pytest-core.txt](../../lab/results/pytest-core.txt))
  - `python lab/tools/test_lab.py lab/tests/test_edge_cases.py -v` (kiểm tra thêm tombstone-only batch và crash tại `crash_after_n=2` và `8` trong [pytest-edge.txt](../../lab/results/pytest-edge.txt))
- **Bảng đối chứng 4 lượt trên `logix_cod_events.jsonl` (`crash_after_n=4`):**

| Lượt đối chứng | Kiểu Sink | Crash & Replay | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Merge không crash (Golden Run) | `merge` | Không | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge có replay | `merge` | Crash sau 4 msg | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append không crash (Baseline) | `append` | Không | `12` | `7,850,000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append có replay | `append` | Crash sau 4 msg | `16` | `10,900,000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Giải thích và tách biệt nguồn sai số:**
  - **Merge sau replay khớp 100% Golden Run** (`merge_matches_golden = True`): dù crash sau 4 thông điệp trước khi commit offset và phải đọc lại toàn bộ batch từ đầu, `CodSinkTable(mode="merge")` dùng `ON CONFLICT(shipment_id) DO UPDATE ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` cùng delete watermark `_delete_lsn` (ngăn hồi sinh `LX-2003` và loại bỏ bản ghi cũ/trùng `LX-2002` ở `lsn=109`).
  - **Sai số do bản chất `append` sink (không crash):** từ `5` dòng (`2,650,000` VND) tăng lên `12` dòng (`7,850,000` VND) — chênh **+7 dòng (+5,200,000 VND)** vì `append` chèn thêm dòng mới cho mọi sự kiện `c`/`u` (gồm cả lịch sử chuyển trạng thái và bản retry `LX-2002` `lsn=109`), đồng thời không thể xóa dòng `LX-2003` (`1,200,000` VND) khi gặp `op="d"`.
  - **Sai số tăng thêm do `replay`:** từ `12` dòng (`7,850,000` VND) ở lượt append baseline tăng lên `16` dòng (`10,900,000` VND) ở lượt append có crash/replay — tức **`replay_extra_rows = 4` dòng (+3,050,000 VND)** ứng với 4 thông điệp đầu tiên (`lsn` 101–104: `500,000 + 850,000 + 1,200,000 + 500,000`) bị ghi lặp vào sink trước khi consumer crash và chưa kịp commit offset.

### M4 — Replication Slot Hygiene

- **Hàm triển khai:** `run_slot_hygiene_drill` trong [../../lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v` (đạt 1/1 test trong [pytest-core.txt](../../lab/results/pytest-core.txt))
- **Kết quả quan sát thực tế:**
  - Khi tạm dừng connector (`pause_connector`) và ghi `12` sự kiện nhiễu vào bảng `audit_noise` (không thuộc `PUBLICATION_TABLES`), `lag_while_paused_bytes = 50,918` byte (vượt ngưỡng cảnh báo `32,768` byte → `alert_triggered = True`).
  - **Phục hồi A (Heartbeat):** gọi `resume_connector` và `emit_heartbeat` cập nhật `confirmed_flush_lsn` của slot vượt qua vùng WAL nhiễu → `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop slot & Reclaim):** gọi `drop_replication_slot` và `reclaim_wal` giải phóng toàn bộ WAL không còn slot nào ghim → `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Hàm triển khai:** `check_schema_evolution_backward` trong [../../lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v` (đạt 2/2 test trong [pytest-core.txt](../../lab/results/pytest-core.txt))
- **Kết quả quan sát thực tế trên [schema_versions.json](../../lab/raw-data/schema_versions.json):**
  - `v1_baseline`: chưa có schema trước đó → được chấp nhận (`compatible = True`, `registered_version = 1`).
  - `v2_additive_with_default`: thêm trường `cod_fee_vnd` (`required: false`, `default: 0`) → tương thích ngược, được chấp nhận (`compatible = True`, `registered_version = 2`, `breaking_fields = []`).
  - `v3_breaking_required_no_default`: thêm trường bắt buộc `customs_clearance_code` (`required: true`) không có `default` → bị từ chối (`compatible = False`, `registered_version = None`, `breaking_fields = ["customs_clearance_code"]`).
  - `v4_breaking_type_change`: đổi kiểu trường `cod_amount_vnd` từ `int` sang `string` → bị từ chối (`compatible = False`, `registered_version = None`, `breaking_fields = ["cod_amount_vnd"]`).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

*(Chỉ đọc đối chiếu cấu hình tham khảo trong [docs/references/docker/](../../docs/references/README.md); không chạy Docker trên máy và không tạo log pytest stretch).*
- **Publication & Replication Slot:** [docker-compose.yml](../../docs/references/docker/docker-compose.yml) cấu hình PostgreSQL 18 với `wal_level=logical`, `max_wal_senders=10`, `max_replication_slots=10`, `max_slot_wal_keep_size=2GB` (giới hạn dung lượng WAL bị giữ bởi slot) cùng Kafka 4.3.0 chạy chế độ KRaft không cần ZooKeeper; [debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json) cấu hình `plugin.name: pgoutput`, `slot.name: logix_cod_slot`, `publication.name: logix_pub`, `tombstones.on.delete: true` và `heartbeat.action.query` tương ứng trực tiếp với `SourceDatabase` và `emit_heartbeat` trong M1/M4.
- **Outbox Event Router:** cấu hình SMT `io.debezium.transforms.outbox.EventRouter` với predicate lọc topic `logix.public.outbox_events`, dùng `aggregateid` làm Kafka key và định tuyến theo `aggregatetype` sang `logix.outbox.event.${routedByValue}` — tương ứng trực tiếp với `route_outbox_event` trong M2.
- **dbt Incremental Merge ([dbt_fct_cod_settlement.sql](../../docs/references/docker/dbt_fct_cod_settlement.sql)):** chọn `on_schema_change='append_new_columns'` để tự động mở rộng bảng đích khi schema nguồn thêm cột mới tương thích ngược (như `v2` ở M5), lọc `where op is not null` để bỏ qua bản ghi tombstone của Kafka (tương ứng nhánh `msg.value is None` ở M3) trước khi dùng `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)` để giữ trạng thái mới nhất theo LSN (tương ứng `upsert_shipment` ở M3).

---

## 4. Quyết định kỹ thuật

- **Quyết định trọng tâm — Thứ tự "Ghi Sink trước, Commit Offset sau" và tách biệt xử lý Tombstone trong `consume_batch_with_sink`:**
  - **Đầu vào / Đầu ra:** Nhận luồng `KafkaMessage` sắp xếp theo LSN từ `poll_ordered_by_lsn`, ghi vào `CodSinkTable`, trả về số lượng thông điệp đã xử lý hoặc ném `SimulatedCrashError` nếu `processed == crash_after_n`.
  - **Lý do và đánh đổi:** Commit offset *trước* khi ghi sink sẽ biến hệ thống thành *at-most-once* (mất dữ liệu vĩnh viễn nếu crash sau commit, trước khi ghi sink). Do đó bắt buộc chọn *at-least-once* (ghi sink xong hết batch rồi mới `commit_offset(highest_offset + 1)` cho từng partition, tuyệt đối không commit trong `finally`), chấp nhận việc dữ liệu có thể bị gửi/xử lý lặp khi replay và đẩy trách nhiệm khử trùng (idempotency bằng `last_lsn` + `_delete_lsn`) sang `merge` sink.
  - **Khác biệt production vs. mô phỏng:** Trong production với Kafka thật, consumer poll theo từng partition và xử lý song song hoặc theo micro-batch, cần quản lý `enable.auto.commit=false` và xử lý rebalance; còn trong `LocalKafkaBroker`, `poll_ordered_by_lsn` gom các partition và sắp xếp toàn cục theo `lsn` (đặt tombstone về cuối với key `10**9`) giúp tái hiện hành vi lặp một cách tất định.

---

## 5. Khó khăn và cách xử lý

1. **Môi trường Python trên Windows:** Lệnh `python` mặc định trỏ tới Microsoft Store alias. Đã xác định Python `3.13.13` qua `py -0p`, tạo `.venv` cục bộ trong repo và dùng `.venv\Scripts\python.exe` để cài `pytest==8.4.2`.
2. **Xử lý bản ghi Tombstone (`value=None`) và thứ tự LSN:** Nếu truy cập trực tiếp `e["value"]["op"]` (M1) hoặc `msg.value["op"]` (M3) khi `value` là `None` sẽ gây `TypeError`. Đã tách nhánh kiểm tra `isinstance(..., dict)` / `msg.value is not None` trước khi đọc trường, đồng thời vẫn tăng bộ đếm `processed` và cập nhật `max_offset_by_partition` để batch chỉ gồm tombstone (trong `test_tombstone_only_batch_does_not_crash_consumer`) vẫn commit được offset sạch sẽ.

---

## 6. Tự đánh giá và sử dụng AI

- **Đối chiếu theo [docs/RUBRIC.md](../../docs/RUBRIC.md):**
  - CP1 / M1 — Delete Visibility: Đạt (`15/15` dự kiến — 2/2 autograder passed).
  - CP2 / M2 — Transactional Outbox: Đạt (`20/20` dự kiến — 3/3 autograder passed).
  - CP3 / M3 — Crash-and-Replay Proof: Đạt đủ 2 tiêu chí bắt buộc (`35/35` dự kiến — 2/2 autograder passed, tất cả edge cases passed).
  - CP4 / M4 — Replication Slot Hygiene: Đạt (`15/15` dự kiến — 1/1 autograder passed).
  - CP5 / M5 — Schema Evolution BACKWARD: Đạt (`15/15` dự kiến — 2/2 autograder passed).
  - **Tổng tự đánh giá:** 100/100 điểm chính (không có điểm bonus).
- **Khai báo sử dụng AI:**
  - **Công cụ:** Antigravity (Google Deepmind AI assistant).
  - **Phạm vi hỗ trợ:** Đọc cấu trúc repo, giải thích yêu cầu từng milestone, hỗ trợ cài đặt code cho 7 TODO trong [template.py](../../lab/src/template.py) và soạn bản nháp báo cáo để học viên rà soát lại.
  - **Tự kiểm chứng:** Đã trực tiếp kiểm tra lại mã nguồn, chạy `python lab/tools/check_frozen.py` (`FROZEN OK: 17/17`), chạy smoke test `template.py`, chạy toàn bộ `autograder` (`10 passed`), `test_edge_cases.py` + `test_frozen.py` (`18 passed`) và `test_content_scope.py` (`5 passed`), lưu log thật không chỉnh sửa tại `lab/results/`.

---

## 7. Tài liệu tham khảo

- Tài liệu nội bộ trong repo: [README.md](../../README.md), [docs/student_guide.md](../../docs/student_guide.md), [docs/CHECKPOINTS.md](../../docs/CHECKPOINTS.md), [docs/RUBRIC.md](../../docs/RUBRIC.md), [docs/RULES.md](../../docs/RULES.md), [docs/SUBMISSION.md](../../docs/SUBMISSION.md), [docs/references/README.md](../../docs/references/README.md).
- Tài liệu chính thức được dẫn trong repo: PostgreSQL Logical Decoding Documentation và Debezium Outbox Event Router Documentation.
