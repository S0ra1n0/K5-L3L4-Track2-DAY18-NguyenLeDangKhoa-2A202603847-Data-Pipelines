# Hướng Dẫn Thực Hành Chi Tiết (Student Guide) — LAB 18: Data Pipelines

> **Thời lượng Lab:** `15:45 – 17:35` (110 phút) — Thứ Tư 02/12, Phòng H201 & H202
> **Cấu trúc thời gian:** **Core Tasks (M1–M5): ≤ 95 phút (Bắt buộc để Pass)** · **Setup: 2 phút · Buffer tự kiểm tra: 13 phút** · **Stretch Task (S1): Tùy chọn ngoài quỹ giờ chuẩn**
> **Bài cá nhân. File bài làm duy nhất:** `lab/src/template.py` (không sửa `pipeline_engine.py`)
> **Lưu ý Zero-Key:** Bài demo Google Cloud Skills Boost **`GSP1052`** (Datastream) lúc `15:05–15:20` chỉ dành cho **Giảng viên trình diễn trực tiếp**; bạn **KHÔNG cần tài khoản Google Cloud hay bất kỳ API key nào** để hoàn thành LAB 18 và đạt 10/10 `pytest` trên laptop!

---

## Bước 0 — Bắt đầu từ root (2 phút)

Root là thư mục chứa README.md, docs, lab và report. Cài dependency bằng `python -m pip install -r lab/config/requirements.txt`, chạy `python lab/src/template.py`, rồi chạy `python lab/tools/test_lab.py lab/tests/autograder -q`. Smoke phải không crash; 10 test chức năng ban đầu chưa đạt vì TODO chưa được làm. Không dùng kết quả mẫu của đề làm bằng chứng đã chạy.

## Milestone 1 (CORE · 15 phút · 15:47–16:02): Delete Visibility — Batch vs. Log-Based CDC

### Mục tiêu
Chứng minh bằng thực nghiệm trên dữ liệu LogiX-VN (`lab/raw-data/logix_shipments_seed.json`) rằng **nightly batch polling** hoàn toàn mù trước lệnh `DELETE` và trạng thái trung gian `DELIVERY_FAILED`, trong khi **log-based CDC** đọc WAL phát đủ toàn bộ lịch sử chuyển trạng thái, sự kiện `op="d"` và `tombstone` (`value=None`).

### Hướng dẫn từng bước (`TODO 1` — `run_delete_visibility_drill`)
1. Đọc danh sách vận đơn ban đầu từ `seed_path` (nếu `None`, mặc định `RAW_DATA_DIR / "logix_shipments_seed.json"`).
2. Khởi tạo `db = SourceDatabase()` và tạo replication slot `db.create_replication_slot("logix_m1_slot", start_lsn=0)` **trước khi** nạp dữ liệu.
3. Dùng vòng lặp gọi `db.insert_shipment(row)` cho tất cả 10 vận đơn khởi tạo.
4. Cập nhật vận đơn `hop_shipment_id` (`LX-HOP-001`) qua 3 trạng thái liên tiếp:
   - `"IN_TRANSIT"` (ví dụ `1764661000000`)
   - `"DELIVERY_FAILED"` (`1764662000000`)
   - `"COD_COLLECTED"` (`1764663000000`)
5. Gọi `db.hard_delete_shipment(delete_shipment_id, 1764664000000)` để xóa cứng vận đơn `LX-DEL-001`.
6. So sánh hai luồng đọc:
   - **Nightly Batch:** `batch_rows = db.extract_nightly_batch(since_ts_ms=0)`. Kiểm tra xem `delete_shipment_id` có nằm trong `batch_shipment_ids` không (`False`) và trạng thái của `hop_shipment_id` trong batch có chứa `"DELIVERY_FAILED"` không (`False` — vì chỉ còn trạng thái cuối `COD_COLLECTED`).
   - **Log-based CDC:** `cdc_events = db.read_cdc_events("logix_m1_slot", include_tombstones=True, advance_slot=True)`. Lọc ra:
     - `cdc_delete_events`: các sự kiện có `e["key"] == delete_shipment_id`, `isinstance(e["value"], dict)` và `e["value"]["op"] == "d"`.
     - `tombstone_events`: các sự kiện có `e["key"] == delete_shipment_id` và `e["value"] is None`.
     - `cdc_hop_statuses`: danh sách các `e["value"]["after"]["status"]` theo đúng thứ tự LSN của `hop_shipment_id`.

### Gợi ý gỡ lỗi (Hints)
- Nếu `cdc_events` trả về rỗng, hãy kiểm tra xem bạn đã tạo replication slot trước khi insert dữ liệu hay chưa, hoặc có quên truyền `start_lsn=0` không.
- Đừng quên kiểm tra `isinstance(e["value"], dict)` trước khi truy cập `e["value"]["op"]` vì bản ghi tombstone có `value = None`!

### Kiểm chứng Milestone 1
```bash
python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v
```
Kỳ vọng: **2/2 PASSED**.

---

## Milestone 2 (CORE · 20 phút · 16:02–16:22): Transactional Outbox & Keyed Partition Routing

### Mục tiêu
Triệt tiêu lỗi **Dual Write** bằng cách ghi `cod_shipments` và `outbox_events` trong cùng một ACID transaction, sau đó mô phỏng SMT **Debezium Outbox Event Router** định tuyến sự kiện theo `aggregatetype` và đặt Kafka key bằng `aggregateid`.

### Hướng dẫn từng bước (`TODO 2` & `TODO 3`)
1. **`write_order_and_outbox_atomic(db, order, event_id, event_type, fail_after_order)`:**
   - Mở khối `with db.transaction():`.
   - Gọi `db.insert_shipment(order)`.
   - Nếu `fail_after_order` là `True`, ném ngay `raise RuntimeError("Simulated mid-tx failure")`! Nhờ `db.transaction()`, SQLite sẽ tự động `ROLLBACK` lệnh `insert_shipment` ở trên.
   - Gọi `db.insert_outbox_event({...})` với các trường: `id = event_id`, `aggregatetype = "Shipment"`, `aggregateid = order["shipment_id"]`, `type = event_type`, `payload = order`.
   - Trả về `True` sau khi rời khối `with` thành công.
2. **`route_outbox_event(broker, outbox_record, topic_prefix="logix")`:**
   - Tạo tên topic theo chuẩn Debezium 3.x: `f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"`.
   - Đặt Kafka key = `str(outbox_record["aggregateid"])` (đảm bảo mọi sự kiện của cùng `shipment_id` luôn vào đúng 1 partition).
   - Parse `outbox_record["payload"]` bằng `json.loads(...)` nếu nó đang là chuỗi JSON.
   - Gọi `broker.produce(topic=..., key=..., value=..., headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]})` và trả về đối tượng `KafkaMessage`.

### Kiểm chứng Milestone 2
```bash
python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v
```
Kỳ vọng: **3/3 PASSED**.

---

## Milestone 3 (CORE · 30 phút · 16:22–16:52 · TRỌNG TÂM CHẤM ĐIỂM): Crash-and-Replay Proof

### Mục tiêu
Chứng minh bằng số liệu và mã băm **`SHA-256`** rằng khi consumer bị crash giữa batch *trước khi commit offset* và replay lại từ offset cũ:
- **Merge (Upsert) Sink** bảo toàn hoàn hảo số dòng (`5`), tổng tiền COD (`2,650,000 VND`) và `SHA-256` khớp 100% Golden Run.
- **Append Sink** bị nhân đôi dòng và lệch tổng tiền COD (`append_corrupted == True`).

### Hướng dẫn từng bước (`TODO 4` & `TODO 5`)
1. **`consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=None)`:**
   - Lấy danh sách thông điệp chưa commit bằng `messages = broker.poll_ordered_by_lsn(topic, group_id)`.
   - Khởi tạo `processed = 0` và `max_offset_by_partition = {}`.
   - Với mỗi `msg` trong `messages`:
     - Cập nhật `max_offset_by_partition[msg.partition] = max(prev, msg.offset)`.
     - **Bẫy Tombstone:** Nếu `msg.value is None`, chỉ tăng `processed += 1` (không gọi sink!).
     - Nếu `msg.value` không rỗng, đọc `op = msg.value["op"]` và `lsn = int(msg.value["lsn"])`:
       - Khi `sink.mode == "merge"`:
         - Nếu `op in ("c", "u", "r")`: gọi `sink.upsert_shipment(...)` từ `msg.value["after"]`.
         - Nếu `op == "d"`: lấy `shipment_id` từ `msg.value["before"]["shipment_id"]` (fallback `msg.key`) và gọi `sink.delete_shipment(shipment_id, lsn)`.
       - Khi `sink.mode == "append"`:
         - Nếu `op in ("c", "u", "r")`: gọi `sink.append_shipment(...)` từ `msg.value["after"]`.
         - Nếu `op == "d"`: bỏ qua (append sink không thể xóa dòng cũ).
       - Tăng `processed += 1`.
     - **Tiêm lỗi Crash trước khi commit offset:** Nếu `crash_after_n is not None and processed == crash_after_n`: ném `raise SimulatedCrashError(...)`!
   - **Commit Offset (At-Least-Once):** Chỉ sau khi kết thúc vòng `for` mà không crash, duyệt qua `max_offset_by_partition` và gọi `broker.commit_offset(topic, group_id, partition, highest_offset + 1)`.
   - Trả về `processed`.
2. **`run_crash_and_replay_proof(events_path=None, crash_after_n=4)`:**
   - Viết hàm phụ nạp từng dòng JSON từ `lab/raw-data/logix_cod_events.jsonl` vào một `LocalKafkaBroker` (topic `"logix.public.cod_shipments"`, 6 partitions).
   - **Chặng 1 (Golden Run):** Broker mới + `CodSinkTable(mode="merge")`, gọi `consume_batch_with_sink(..., crash_after_n=None)`. Ghi lại `golden_count`, `golden_total_cod_vnd`, `golden_sha256`.
   - **Chặng 2 (Merge Crash & Replay):** Broker mới + `CodSinkTable(mode="merge")`. Gọi `consume_batch_with_sink(..., crash_after_n=crash_after_n)` bên trong `try ... except SimulatedCrashError:`; ngay trong khối `except`, gọi lại `consume_batch_with_sink(..., crash_after_n=None)` để replay từ offset chưa commit (`0`).
   - **Chặng 3 (Append Crash & Replay):** Làm tương tự Chặng 2 nhưng dùng `CodSinkTable(mode="append")`.
   - Trả về đủ khóa theo docstring, gồm kết quả append baseline và replay_extra_rows và xác nhận `merge_matches_golden == True` & `append_corrupted == True`.

### Vì sao cần thêm lượt append không crash?

Append đã có 12 dòng và tổng 7.850.000 đồng ngay cả khi không crash vì lưu cả các lần cập nhật. Chạy append không crash với broker/sink mới, lưu append_baseline_count, append_baseline_total_cod_vnd và append_baseline_sha256. Sau đó so với append có crash/replay: crash sau 4 thông điệp tạo 16 dòng, replay_extra_rows = 4. Không quy toàn bộ chênh lệch so với merge cho replay.

### Gợi ý gỡ lỗi (Hints)
- Vì `logix_cod_events.jsonl` có sẵn **1 bản ghi `DELETE` + 1 `tombstone` (`LX-2003`)** và **1 bản ghi duplicate retry (`LX-2002`, `lsn=109`)**, hãy chắc chắn `consume_batch_with_sink` không crash ở dòng `value: null`!
- Kiểm tra: sau khi crash ở thông điệp thứ 4, **tuyệt đối không được gọi `commit_offset` trong khối `finally`**, nếu không lần replay sẽ bỏ qua 4 thông điệp đầu!

### Kiểm chứng Milestone 3
```bash
python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v
```
Kỳ vọng: **2/2 PASSED**.

---

## Milestone 4 (CORE · 15 phút · 16:52–17:07): Replication Slot Hygiene Drill

### Mục tiêu
Diễn tập phát hiện WAL retention phình to khi dừng connector mà quên drop slot, sau đó khôi phục bằng **Heartbeat** và **Drop Slot + Reclaim WAL**.

### Hướng dẫn từng bước (`TODO 6` — `run_slot_hygiene_drill`)
1. Tạo `db = SourceDatabase()` và `db.create_replication_slot("logix_cod_slot", start_lsn=0)`.
2. Gọi `db.pause_connector("logix_cod_slot")` rồi gọi `db.write_noise_events(count=noise_writes, bytes_each=4096)` (mô phỏng tải ghi từ bảng không thuộc publication).
3. Đo `lag_paused = db.get_slot_lag_bytes("logix_cod_slot")` và `alert_triggered = lag_paused > wal_alert_threshold_bytes`.
4. **Phục hồi A (Heartbeat):** Gọi `db.resume_connector("logix_cod_slot")`, tiếp theo gọi `db.emit_heartbeat("logix_cod_slot")`, đo `lag_after_hb = db.get_slot_lag_bytes("logix_cod_slot")` (kỳ vọng `0`).
5. **Phục hồi B (Drop Slot dài hạn):** Gọi `db.drop_replication_slot("logix_cod_slot")` và `db.reclaim_wal()`, đo `retained_after_drop = db.total_retained_wal_bytes()` (kỳ vọng `0`).

### Kiểm chứng Milestone 4
```bash
python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v
```
Kỳ vọng: **1/1 PASSED**.

---

## Milestone 5 (CORE · 15 phút · 17:07–17:22): Schema Evolution (`BACKWARD`)

### Mục tiêu
Cài đặt bộ kiểm duyệt tương thích `BACKWARD` trong Schema Registry: chấp nhận thêm cột có `default` (`v2`) và từ chối thêm cột bắt buộc không có `default` (`v3`) hoặc đổi kiểu dữ liệu (`v4`).

### Hướng dẫn từng bước (`TODO 7` — `check_schema_evolution_backward`)
1. Lấy schema gần nhất qua `prev_schema = registry.get_latest_schema(subject)`.
2. Nếu `prev_schema is None`, đăng ký ngay bằng `ver = registry.register_raw(subject, candidate_schema)` và trả về `compatible=True`.
3. Chuyển danh sách `fields` của cả `prev_schema` và `candidate_schema` thành dictionary theo tên trường (`field["name"]`).
4. Duyệt qua từng trường trong `candidate_schema`:
   - **Trường mới (`name not in prev_fields`):** Nếu `field.get("required", False)` là `True` VÀ `"default" not in field` → ghi nhận vào `breaking_fields` và `reasons`.
   - **Trường cũ (`name in prev_fields`):** Nếu `field.get("type") != prev_fields[name].get("type")` → ghi nhận vào `breaking_fields` và `reasons`.
5. Nếu `breaking_fields` không rỗng → trả về `compatible=False, registered_version=None`. Ngược lại, gọi `registry.register_raw(subject, candidate_schema)` và trả về `compatible=True`.

### Kiểm chứng toàn bộ Core Tasks (17:22–17:35 Buffer (13 phút))
```bash
python lab/tools/test_lab.py lab/tests/autograder/ -v
```
**Đích đến:** `10 passed`! Chụp kết quả terminal chuẩn bị cho phiên Live Verification lúc `17:35`.

---

## ⭐ Stretch Task S1 (TÙY CHỌN — Ngoài Quỹ 95 Phút): Docker & `dbt` Tham khảo production

Dành cho học viên hoàn thành sớm trước `17:20` hoặc tự nghiên cứu sau giờ học:
1. Mở [`docs/references/docker/docker-compose.yml`](references/docker/docker-compose.yml): đối chiếu cấu hình **Kafka KRaft trong cấu hình tham khảo** (không còn ZooKeeper!) và các tham số Postgres 18 (`wal_level=logical`, `max_slot_wal_keep_size=2GB`).
2. Mở [`docs/references/docker/debezium-postgres-connector.json`](references/docker/debezium-postgres-connector.json): xác định nơi cấu hình `topic.prefix`, `plugin.name: pgoutput`, `tombstones.on.delete`, `heartbeat.action.query`, `signal.data.collection` (DBLog) và SMT `EventRouter` cho Outbox.
3. Mở [`docs/references/docker/dbt_fct_cod_settlement.sql`](references/docker/dbt_fct_cod_settlement.sql): giải thích bằng 3 câu vì sao model chọn `on_schema_change='append_new_columns'` và lọc `where op is not null` trước khi `row_number()`.


## Lưu bằng chứng và hoàn tất bài nộp

### Lưu log bằng shell đang dùng

PowerShell:

```powershell
python lab/tools/test_lab.py lab/tests/autograder -q  2>&1 | Tee-Object -FilePath lab/results/pytest-core.txt
python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q 2>&1 | Tee-Object -FilePath lab/results/pytest-edge.txt
```

Bash:

```bash
set -o pipefail
python lab/tools/test_lab.py lab/tests/autograder -q  2>&1 | tee lab/results/pytest-core.txt
python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q 2>&1 | tee lab/results/pytest-edge.txt
```

Đọc summary và exit code; Tee-Object/tee chỉ lưu output, không biến test lỗi thành đạt. Khi chọn test không khớp sẽ có deselected, không phải minh chứng đã hoàn thành milestone.

Xem [docs/SUBMISSION.md](SUBMISSION.md) để đặt tên repo/báo cáo và nộp link LMS; [docs/RUBRIC.md](RUBRIC.md) quyết định điểm, [docs/RULES.md](RULES.md) quy định AI và bằng chứng. Hạn nộp 23:59 GMT+7 ngày lab; kiểm tra tại lớp đến 18:00 không thay deadline nộp.

## Đọc hướng dẫn offline và kiểm tra file khóa

Mở [bản HTML](guide/index.html) trực tiếp trên máy, giữ ba file trong guide cùng nhau. Bản HTML có mục lục, tìm nội dung tiếng Việt có/không dấu, sáng/tối, sao chép lệnh, checklist tự theo dõi, mô phỏng và chế độ in. Các mô phỏng chỉ giải thích khái niệm, không chạy code bài làm hoặc tạo log nộp.

Trước khi bắt đầu và trước khi nộp, chạy `python lab/tools/check_frozen.py`. Kết quả FROZEN OK phải có đủ số file được khóa; nếu CHANGED/MISSING/INVALID, khôi phục từ bản đề và báo TA nếu cần. Không sửa lab/config/FROZEN.sha256. Pytest cũng kiểm trước khi thu thập test, nên lỗi FROZEN phải được xử lý trước khi xem lỗi TODO. Quy định điểm 0 khi sửa file khóa để thay đổi phép chấm nằm trong [docs/RULES.md](RULES.md).
