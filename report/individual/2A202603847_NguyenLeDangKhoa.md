# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Lê Đăng Khoa
- MSSV: 2A202603847
- Lớp: L3B (Track 2)
- Repo bài nộp: https://github.com/S0ra1n0/K5-L3L4-Track2-DAY18-NguyenLeDangKhoa-2A202603847-Data-Pipelines
- Commit được nộp: `<điền hash commit cuối cùng sau khi commit báo cáo + log — xem: git log --oneline -1>`
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.10, Windows 11, pytest 8.4.2 (cài từ `lab/config/requirements.txt` trong `.venv`)

## 2. Tóm tắt cách làm

Ở M1, thay đổi trên bảng nguồn cod_shipments được ghi vào WAL, đọc qua replication slot và đóng gói thành CDC event theo envelope Debezium (op, before, after, lsn). Ở M3, engine không đọc từ DB qua slot. Thay vào đó, nó nạp thẳng file lab/raw-data/logix_cod_events.jsonl (14 thông điệp đã ở dạng CDC event) vào broker 6 partition, rồi consumer đọc và ghi xuống sink cod_settlement. Sau đó nó được đóng gói thành CDC event theo envelope Debezium (op, before, after, lsn) và đẩy lên topic Kafka. Consumer đọc topic này và ghi xuống sink cod_settlement. Song song đó, M2 dùng mẫu Transactional Outbox: đơn hàng và bản ghi outbox_events được ghi trong cùng một transaction. Router sau đó đẩy event sang topic logix.outbox.event.Shipment, dùng mã vận đơn làm key để các event của cùng một vận đơn nằm chung partition và giữ đúng thứ tự. Em làm lần lượt từ CP0 (setup, đổi tên báo cáo) đến M1–M5. Sau mỗi milestone em chạy autograder với -k mX, khi pass mới commit, nên mỗi milestone có một commit riêng (xem bảng ở mục 3). Ở M3, em chạy bốn lượt đối chứng trên cùng input 14 thông điệp: hai kiểu sink (merge và append), mỗi kiểu chạy một lần không crash và một lần có crash rồi replay. Mỗi lượt dùng broker và sink mới. Lượt merge không crash là golden, dùng để chứng minh merge sau replay khớp hoàn toàn về số dòng, tổng COD và SHA-256. Lượt append không crash là baseline, dùng để tách phần sai lệch do bản chất của append ra khỏi phần sai lệch do replay. Cuối cùng em chạy lại toàn bộ autograder, edge tests và kiểm tra FROZEN, lưu log vào lab/results/. Toàn bộ bài là mô phỏng: engine dùng SQLite trong RAM để giả lập WAL, replication slot, Kafka (6 partition, chia theo hash md5 của key) và Schema Registry. Không có Postgres, Debezium hay Kafka thật, cũng không có mạng, độ trễ hay process crash thật. Vì vậy các con số như lag WAL hay số dòng replay chỉ minh họa cơ chế, không phản ánh hiệu năng production.

## 3. Kết quả và bằng chứng

**Code:** [`lab/src/template.py`](../../lab/src/template.py) · **Log:** [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt), [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) · **Số liệu chi tiết từng milestone:** [`lab/results/evidence-run.txt`](../../lab/results/evidence-run.txt) (output thật khi gọi các hàm trong template ở commit `93e36ca`).

| Bước | Lệnh | Kết quả |
|---|---|---|
| FROZEN | `python lab/tools/check_frozen.py` | `FROZEN OK: 17/17 protected files match.` |
| Autograder M1–M5 | `python lab/tools/test_lab.py lab/tests/autograder -q` | `10 passed` → `pytest-core.txt` |
| Edge + FROZEN | `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` | `18 passed` → `pytest-edge.txt` |
| Smoke | `python lab/src/template.py` | Chạy không crash, cả 5 dòng M1–M5 ra giá trị đúng |

| Milestone | Commit | Test |
|---|---|---|
| CP0 setup + đổi tên báo cáo | `eac9235` | — |
| M1 | `1302ed7` | `-k m1` → 2 passed |
| M2 | `1ee9315` | `-k m2` → 3 passed |
| M3 | `2859ca2` | `-k m3` → 2 passed |
| M4 | `b8a4114` | `-k m4` → 1 passed |
| M5 | `93e36ca` | `-k m5` → 2 passed |

### M1 — Delete Visibility

Code: `run_delete_visibility_drill` ([template.py:35](../../lab/src/template.py)). Kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2 passed.

| Luồng đọc | Quan sát (evidence-run.txt, mục M1) |
|---|---|
| Nightly batch (`extract_nightly_batch`) | 9 vận đơn, **không có `LX-DEL-001`**; `LX-HOP-001` chỉ còn `COD_COLLECTED` → `batch_saw_delete=False`, `batch_saw_intermediate_failed=False` |
| Log-based CDC (`read_cdc_events`) | `LX-HOP-001`: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`; 1 event `op="d"` (lsn 14, `before` còn đủ dữ liệu, `after=null`); 1 tombstone `{key: LX-DEL-001, value: None}` |

Nightly batch chỉ đọc trạng thái cuối cùng của bảng tại thời điểm chạy. Vì vậy dòng LX-DEL-001 đã bị xoá thì batch không còn thấy nữa. LX-HOP-001 cũng chỉ còn COD_COLLECTED, còn trạng thái trung gian DELIVERY_FAILED đã bị ghi đè trước khi batch chạy. Log-based CDC đọc từ WAL, nên mọi thay đổi đều thành một event riêng, kể cả từng bước chuyển trạng thái. Lệnh delete sinh ra event op="d", trong đó before vẫn giữ đủ dữ liệu cũ để phía dưới biết đã xoá cái gì. Sau đó là một tombstone (value=None) để Kafka log compaction dọn key này.

### M2 — Transactional Outbox

Code: `write_order_and_outbox_atomic` ([template.py:107](../../lab/src/template.py), `with db.transaction()` ở dòng 123), `route_outbox_event` ([template.py:140](../../lab/src/template.py)). Kiểm tra: `-k m2` → 3 passed.

| Tình huống | Quan sát (evidence-run.txt, mục M2) |
|---|---|
| Ghi thành công | trả về `True`; `cod_shipments`=1 dòng, `outbox_events`=1 dòng |
| Lỗi giữa hai lần ghi (`fail_after_order=True`) | `RuntimeError('Simulated mid-tx failure')`; cả hai bảng **0 dòng** |
| Routing 3 event của `LX-KEY-99` | topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, **cùng partition 4**, offset 0→1→2 đúng thứ tự CREATED→IN_TRANSIT→COD_COLLECTED; headers `event_id`, `event_type` |

Nếu ghi vào DB rồi mới gửi event sang Kafka như hai việc tách rời (dual-write), sẽ có lúc một bên thành công còn bên kia thất bại. Khi đó DB và downstream lệch nhau. Outbox xử lý bằng cách ghi cod_shipments và outbox_events trong cùng một transaction. Kết quả là cả hai cùng thành công, hoặc khi lỗi giữa chừng thì cả hai cùng rollback về 0 dòng, như lượt fail_after_order=True cho thấy. Router lấy mã vận đơn làm key, nên ba event của LX-KEY-99 cùng nằm ở partition 4 và giữ đúng thứ tự CREATED → IN_TRANSIT → COD_COLLECTED. Header event_id giúp consumer khử trùng khi nhận lại cùng một event.

### M3 — Crash-and-Replay Proof

Code: `consume_batch_with_sink` ([template.py:165](../../lab/src/template.py) — crash ở dòng 218 **trước** commit offset ở dòng 222), `run_crash_and_replay_proof` ([template.py:226](../../lab/src/template.py)). Kiểm tra: `-k m3` → 2 passed; edge tests (crash sau 2 và 8, batch chỉ tombstone) pass trong `pytest-edge.txt`.

**Bốn lượt đối chứng, `crash_after_n=4`** (input `lab/raw-data/logix_cod_events.jsonl`, 14 thông điệp, mỗi lượt dùng broker 6 partition + sink mới):

| # | Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---:|---:|---|
| 1 | Merge, không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2 | Merge, crash sau 4 + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3 | Append, không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4 | Append, crash sau 4 + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Kết quả: `merge_matches_golden=True`, `append_corrupted=True`, `replay_extra_rows=4`.

**Tách hai nguồn sai số của append:**

| So sánh | Chênh lệch | Nguyên nhân |
|---|---|---|
| Lượt 3 vs lượt 1 | +7 dòng, +5.200.000 | Do **kiểu sink append** (có cả khi không crash) |
| Lượt 4 vs lượt 3 | +4 dòng, +3.050.000 | Do **replay** 4 thông điệp đã ghi sink nhưng chưa commit offset |

Kiểm tra thêm (evidence-run.txt): crash sau 2 → append 14 dòng (`replay_extra_rows=2`); crash sau 8 → append 19 dòng (`replay_extra_rows=7`); merge cả hai trường hợp vẫn đúng SHA golden.

Consumer crash sau khi đã ghi 4 thông điệp xuống sink nhưng chưa commit offset. Khi chạy lại, nó đọc tiếp từ offset đã commit gần nhất, nên 4 thông điệp đó bị xử lý lần thứ hai. Đây là hành vi bình thường của at-least-once. Sink merge upsert theo khóa chính và có LSN guard: event replay mang LSN không mới hơn LSN đã lưu, nên không làm thay đổi dòng nào. Trạng thái cuối vì thế vẫn đúng 5 dòng, 2.650.000 VND, và SHA-256 trùng golden. Sink append thì biến mọi event thành một dòng mới. Do đó ngay cả khi không crash nó đã ra 12 dòng thay vì 5, và replay cộng thêm đúng 4 dòng trùng, lên 16 dòng và 10.900.000 VND. Nói cách khác, merge là idempotent còn append thì không. Muốn dùng append thì phải khử trùng ở phía sau.

### M4 — Replication Slot Hygiene

Code: `run_slot_hygiene_drill` ([template.py:309](../../lab/src/template.py)). Kiểm tra: `-k m4` → 1 passed.

| Bước | Quan sát (evidence-run.txt, mục M4) |
|---|---|
| Pause connector + 12 lần ghi × 4096 byte vào `audit_noise` | `lag_while_paused_bytes = 50.918` > 32.768 → `alert_triggered=True` |
| Phục hồi A: resume + heartbeat | `lag_after_heartbeat_bytes = 0` |
| Phục hồi B: drop slot + reclaim WAL | `retained_wal_after_drop_bytes = 0` |

Replication slot giữ lại WAL cho đến khi consumer xác nhận đã đọc tới LSN đó. Khi connector bị pause, slot không tiến lên. Vì vậy WAL vẫn tích lại, kể cả từ các bảng không được capture như audit_noise, tới 50.918 byte, vượt ngưỡng 32.768 và kích hoạt cảnh báo. Resume kèm heartbeat cho slot có event để xác nhận LSN mới, nên lag về 0. Nếu connector bị bỏ hẳn thì drop slot để giải phóng WAL (về 0), nhưng sẽ mất vị trí đọc và phải snapshot lại từ đầu. Trên Postgres thật, nên đặt thêm max_slot_wal_keep_size để slot treo không làm đầy ổ đĩa.

### M5 — Schema Evolution BACKWARD

Code: `check_schema_evolution_backward` ([template.py:353](../../lab/src/template.py)). Kiểm tra: `-k m5` → 2 passed.

| Schema | Kết quả | Trường gây lỗi / lý do | Số version trong registry |
|---|---|---|---:|
| v1_baseline | Chấp nhận, version 1 | — (schema đầu tiên) | 1 |
| v2_additive_with_default | Chấp nhận, version 2 | thêm `cod_fee_vnd` (default 0) | 2 |
| v3_breaking_required_no_default | **Từ chối**, version `None` | `customs_clearance_code`: trường mới bắt buộc, không có default | 2 |
| v4_breaking_type_change | **Từ chối**, version `None` | `cod_amount_vnd`: đổi type `int` → `string` | 2 |

BACKWARD nghĩa là consumer dùng schema mới vẫn đọc được dữ liệu ghi bằng schema cũ. v2 được nhận vì cod_fee_vnd có default 0, nên bản ghi cũ thiếu trường này vẫn đọc được. v3 bị từ chối vì customs_clearance_code là trường bắt buộc nhưng không có default, mà bản ghi cũ không có giá trị nào để điền. v4 bị từ chối vì cod_amount_vnd đổi kiểu int → string, nên dữ liệu cũ không đọc được theo kiểu mới. Schema bị từ chối không tạo version mới, nên registry vẫn dừng ở 2.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không thực hiện phần tham khảo S1.

## 4. Quyết định kỹ thuật

Đầu vào: consumer nhận một batch thông điệp từ broker và ghi từng thông điệp xuống sink. Offset chỉ được commit khi cả batch đã ghi xong. Đầu ra: nếu crash giữa batch (crash ở dòng 218, trước lệnh commit ở dòng 222), offset chưa được lưu. Lần chạy lại sẽ đọc lại mọi thông điệp đã ghi sink nhưng chưa commit. Như vậy pipeline đúng ngữ nghĩa at-least-once: không mất dữ liệu, nhưng có thể giao trùng. Đánh đổi: code đơn giản và ít lần commit, nhưng crash càng muộn trong batch thì phải replay càng nhiều. Với sink append, crash sau 2 thông điệp thừa 2 dòng, sau 4 thừa 4 dòng, sau 8 thừa 7 dòng. Ngược lại, sink merge có LSN guard vẫn khớp SHA golden trong cả ba trường hợp. Nghĩa là cách commit này chỉ an toàn khi đi kèm sink idempotent. Mô phỏng và production: trong lab, batch chỉ có 14 thông điệp và crash được giả lập trong code, nên chi phí replay không đáng kể. Trong production, consumer Kafka thật thường commit định kỳ hoặc sau mỗi N bản ghi để cân bằng giữa lượng replay và tải lên broker. Nhưng dù commit thưa hay dày, at-least-once vẫn có thể giao trùng (ví dụ khi rebalance). Vì vậy sink idempotent, upsert theo khóa chính kèm kiểm tra LSN, vẫn là bắt buộc.

## 5. Khó khăn và cách xử lý

Không gặp khó khăn đáng kể

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Tiêu chí rubric | Bằng chứng | Tự đánh giá |
|---|---:|---|---|---|
| M1 | 15 | Batch không thấy delete/DELIVERY_FAILED; CDC có delete, tombstone, đủ trạng thái | `pytest-core.txt`, evidence M1 | 15 |
| M2 | 20 | Commit có 2 bảng; lỗi thì 2 bảng rỗng; routing đúng topic/key/headers | `pytest-core.txt`, evidence M2 | 15 |
| M3 | 35 | Merge replay khớp golden (5 / 2.650.000 / SHA); append 12 → 16 | `pytest-core.txt`, `pytest-edge.txt`, evidence M3 | 30 |
| M4 | 15 | Lag > 32.768; heartbeat → 0; drop + reclaim → 0 | `pytest-core.txt`, evidence M4 | 15 |
| M5 | 15 | v1, v2 nhận; v3, v4 từ chối kèm tên trường | `pytest-core.txt`, evidence M5 | 15 |

### Sử dụng AI

- **Công cụ:** Claude Code.
- **AI đã làm:**
  - Viết code cho 7 TODO trong `lab/src/template.py` (M1–M5).
  - Tạo môi trường `.venv`, cài dependency, chạy test và sinh các file log trong `lab/results/` (`pytest-core.txt`, `pytest-edge.txt`, `evidence-run.txt`).
  - Dựng khung báo cáo (cấu trúc mục, bảng số liệu).
  - Soạn nháp phần tóm tắt (mục 2), quyết định kỹ thuật (mục 4) và lời giải thích M1–M5; em đã đọc lại và chỉnh theo cách hiểu của mình.
- **Cách em tự kiểm chứng:**
  - Đọc lại code từng hàm trong `template.py`, đối chiếu với yêu cầu trong `docs/student_guide.md`, kiểm tra các vị trí quan trọng (transaction ở dòng 123, crash trước commit offset ở dòng 218/222).
  - Tự chạy lại các lệnh ở mục 3 (`check_frozen.py`, autograder, edge tests, `-k mX` từng milestone, smoke `python lab/src/template.py`) và xem dòng summary, không chỉ exit code.
  - Đối chiếu từng con số trong báo cáo (số dòng, tổng COD, SHA-256, lag WAL, version registry) với output trong `evidence-run.txt`.

## 7. Tài liệu tham khảo

- Đề bài Lab 18: `README.md`, `docs/student_guide.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`; engine `lab/src/pipeline_engine.py`.
- Cấu hình tham khảo: `docs/references/README.md`, `docs/references/docker/`.
- Không dùng nguồn ngoài ngoài tài liệu đề bài; công cụ AI đã khai ở mục 6.