# Bài tập — Lab 18

**Bài cá nhân.** Điểm, bonus và điều kiện đạt chỉ quy định tại [docs/RUBRIC.md](RUBRIC.md). Hướng dẫn triển khai ở [student_guide.md](student_guide.md); checkpoint ở [docs/CHECKPOINTS.md](CHECKPOINTS.md). Thực hiện từ root repo, không tạo thêm tầng 02-lab.

## Bài 1 — Delete Visibility

**Đầu ra:** `run_delete_visibility_drill` trong lab/src/template.py.

So sánh một lần đọc trạng thái hiện tại với lịch sử thay đổi CDC. Batch chỉ thấy trạng thái cuối và không còn dòng đã xóa; CDC còn các lần cập nhật, sự kiện delete và tombstone. Tombstone có value=None nên phải xử lý trước khi truy cập payload.

1. Đọc dữ liệu và contract hàm trong template trước khi sửa.
2. Nạp seed, cập nhật trạng thái và xóa vận đơn; đối chiếu hai luồng đọc.
3. Chạy `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`, ghi kết quả và giải thích vào báo cáo.

**Hoàn thành khi:** Batch không thấy LX-DEL-001 và DELIVERY_FAILED; CDC có delete, tombstone và đủ trạng thái trung gian.


## Bài 2 — Transactional Outbox

**Đầu ra:** `write_order_and_outbox_atomic, route_outbox_event` trong lab/src/template.py.

Dual write xảy ra khi dữ liệu nghiệp vụ được ghi thành công nhưng sự kiện chưa được ghi. Transactional outbox đặt hai lần ghi trong cùng transaction để cùng commit hoặc cùng rollback. Khóa aggregateid giữ các sự kiện của một vận đơn trong cùng partition.

1. Đọc dữ liệu và contract hàm trong template trước khi sửa.
2. Thực hiện hai hàm outbox; tiêm lỗi giữa hai lần ghi và kiểm tra rollback.
3. Chạy `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`, ghi kết quả và giải thích vào báo cáo.

**Hoàn thành khi:** Ghi thành công có cả hai bảng; khi lỗi cả hai bảng rỗng; routing đúng topic, key và headers.


## Bài 3 — Crash-and-Replay Proof

**Đầu ra:** `consume_batch_with_sink, run_crash_and_replay_proof` trong lab/src/template.py.

At-least-once cho phép nhận lại sự kiện đã ghi vào sink nếu consumer chưa commit offset. Upsert cần lặp lại an toàn; append có thể thêm dòng. Dùng bốn lượt đối chứng: merge không crash, merge có replay, append không crash và append có replay để tách ảnh hưởng của kiểu sink khỏi ảnh hưởng của replay.

1. Đọc dữ liệu và contract hàm trong template trước khi sửa.
2. Chạy bốn lượt đối chứng, ghi sink trước commit offset và so sánh count, tổng COD, SHA-256.
3. Chạy `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`, ghi kết quả và giải thích vào báo cáo.

**Hoàn thành khi:** Merge sau replay khớp golden: 5 dòng, 2.650.000 đồng và cùng SHA-256. Append từ 12 lên 16 dòng khi replay 4 thông điệp.


## Bài 4 — Replication Slot Hygiene

**Đầu ra:** `run_slot_hygiene_drill` trong lab/src/template.py.

Replication slot giữ vị trí mà connector đã xác nhận. Khi connector ngừng tiến lên trong lúc nguồn vẫn ghi, lượng WAL cần giữ tăng. Trong mô phỏng, heartbeat giúp tiến vị trí đã xác nhận sau khi connector hoạt động lại; drop slot chỉ dùng khi không cần duy trì lượt CDC đó.

1. Đọc dữ liệu và contract hàm trong template trước khi sửa.
2. Tạm dừng connector, tạo tải ghi rồi kiểm tra hai cách phục hồi.
3. Chạy `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`, ghi kết quả và giải thích vào báo cáo.

**Hoàn thành khi:** Lag vượt 32.768 byte; heartbeat đưa lag về 0; drop slot và reclaim đưa retained WAL về 0.


## Bài 5 — Schema Evolution BACKWARD

**Đầu ra:** `check_schema_evolution_backward` trong lab/src/template.py.

Bộ registry cục bộ kiểm một tập quy tắc BACKWARD đã giản lược: thêm trường có default được chấp nhận, trường bắt buộc mới không default và đổi type bị từ chối. Không suy rộng bộ kiểm này thành toàn bộ quy tắc Avro hoặc Schema Registry production.

1. Đọc dữ liệu và contract hàm trong template trước khi sửa.
2. Đăng ký v1, thử v2/v3/v4 và kiểm tra version chỉ tăng khi schema được chấp nhận.
3. Chạy `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`, ghi kết quả và giải thích vào báo cáo.

**Hoàn thành khi:** v1 và v2 được chấp nhận; v3 và v4 bị từ chối với lý do và tên trường cụ thể.

## Stretch S1 — Tham khảo

Đọc cấu hình Docker/dbt trong docs/references/docker và giải thích đối chiếu với engine; không yêu cầu chạy cụm thật và không có điểm cộng riêng.
