# Checkpoints — Lab 18

**Bài cá nhân.** Thực hiện từ root repo; đi theo CP0 rồi CP1–CP5. Quỹ thời gian: 2 phút setup + 95 phút core + 13 phút tự kiểm = 110 phút. Chi tiết ở [hướng dẫn](student_guide.md).

## CP0 — Chuẩn bị môi trường (2 phút)

- **Mục tiêu:** chạy được starter trước khi sửa TODO.
- **Cần làm:** cài requirements, chạy `python lab/tools/check_frozen.py`, chạy `python lab/src/template.py`, đổi tên mẫu báo cáo.
- **Sản phẩm:** môi trường Python, thông tin học viên trong báo cáo.
- **Cần hiểu:** smoke chạy sạch không đồng nghĩa các hàm đã đúng.
- **Tự kiểm tra:** FROZEN OK; smoke không crash; pytest mặc định chọn bài học viên và báo các TODO chưa đạt.


## CP1 — Delete Visibility (15 phút)

- **Mục tiêu:** So sánh một lần đọc trạng thái hiện tại với lịch sử thay đổi CDC. Batch chỉ thấy trạng thái cuối và không còn dòng đã xóa; CDC còn các lần cập nhật, sự kiện delete và tombstone. Tombstone có value=None nên phải xử lý trước khi truy cập payload.
- **Cần làm:** sửa `run_delete_visibility_drill` trong `lab/src/template.py`. Nạp seed, cập nhật trạng thái và xóa vận đơn; đối chiếu hai luồng đọc.
- **Sản phẩm:** code và log kiểm tra M1; giải thích và đường dẫn bằng chứng trong báo cáo.
- **Cần hiểu:** So sánh một lần đọc trạng thái hiện tại với lịch sử thay đổi CDC. Batch chỉ thấy trạng thái cuối và không còn dòng đã xóa; CDC còn các lần cập nhật, sự kiện delete và tombstone. Tombstone có value=None nên phải xử lý trước khi truy cập payload.
- **Tự kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`. Batch không thấy LX-DEL-001 và DELIVERY_FAILED; CDC có delete, tombstone và đủ trạng thái trung gian.


## CP2 — Transactional Outbox (20 phút)

- **Mục tiêu:** Dual write xảy ra khi dữ liệu nghiệp vụ được ghi thành công nhưng sự kiện chưa được ghi. Transactional outbox đặt hai lần ghi trong cùng transaction để cùng commit hoặc cùng rollback. Khóa aggregateid giữ các sự kiện của một vận đơn trong cùng partition.
- **Cần làm:** sửa `write_order_and_outbox_atomic, route_outbox_event` trong `lab/src/template.py`. Thực hiện hai hàm outbox; tiêm lỗi giữa hai lần ghi và kiểm tra rollback.
- **Sản phẩm:** code và log kiểm tra M2; giải thích và đường dẫn bằng chứng trong báo cáo.
- **Cần hiểu:** Dual write xảy ra khi dữ liệu nghiệp vụ được ghi thành công nhưng sự kiện chưa được ghi. Transactional outbox đặt hai lần ghi trong cùng transaction để cùng commit hoặc cùng rollback. Khóa aggregateid giữ các sự kiện của một vận đơn trong cùng partition.
- **Tự kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`. Ghi thành công có cả hai bảng; khi lỗi cả hai bảng rỗng; routing đúng topic, key và headers.


## CP3 — Crash-and-Replay Proof (30 phút)

- **Mục tiêu:** At-least-once cho phép nhận lại sự kiện đã ghi vào sink nếu consumer chưa commit offset. Upsert cần lặp lại an toàn; append có thể thêm dòng. Dùng bốn lượt đối chứng: merge không crash, merge có replay, append không crash và append có replay để tách ảnh hưởng của kiểu sink khỏi ảnh hưởng của replay.
- **Cần làm:** sửa `consume_batch_with_sink, run_crash_and_replay_proof` trong `lab/src/template.py`. Chạy bốn lượt đối chứng, ghi sink trước commit offset và so sánh count, tổng COD, SHA-256.
- **Sản phẩm:** code và log kiểm tra M3; giải thích và đường dẫn bằng chứng trong báo cáo.
- **Cần hiểu:** At-least-once cho phép nhận lại sự kiện đã ghi vào sink nếu consumer chưa commit offset. Upsert cần lặp lại an toàn; append có thể thêm dòng. Dùng bốn lượt đối chứng: merge không crash, merge có replay, append không crash và append có replay để tách ảnh hưởng của kiểu sink khỏi ảnh hưởng của replay.
- **Tự kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`. Merge sau replay khớp golden: 5 dòng, 2.650.000 đồng và cùng SHA-256. Append từ 12 lên 16 dòng khi replay 4 thông điệp.


## CP4 — Replication Slot Hygiene (15 phút)

- **Mục tiêu:** Replication slot giữ vị trí mà connector đã xác nhận. Khi connector ngừng tiến lên trong lúc nguồn vẫn ghi, lượng WAL cần giữ tăng. Trong mô phỏng, heartbeat giúp tiến vị trí đã xác nhận sau khi connector hoạt động lại; drop slot chỉ dùng khi không cần duy trì lượt CDC đó.
- **Cần làm:** sửa `run_slot_hygiene_drill` trong `lab/src/template.py`. Tạm dừng connector, tạo tải ghi rồi kiểm tra hai cách phục hồi.
- **Sản phẩm:** code và log kiểm tra M4; giải thích và đường dẫn bằng chứng trong báo cáo.
- **Cần hiểu:** Replication slot giữ vị trí mà connector đã xác nhận. Khi connector ngừng tiến lên trong lúc nguồn vẫn ghi, lượng WAL cần giữ tăng. Trong mô phỏng, heartbeat giúp tiến vị trí đã xác nhận sau khi connector hoạt động lại; drop slot chỉ dùng khi không cần duy trì lượt CDC đó.
- **Tự kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`. Lag vượt 32.768 byte; heartbeat đưa lag về 0; drop slot và reclaim đưa retained WAL về 0.


## CP5 — Schema Evolution BACKWARD (15 phút)

- **Mục tiêu:** Bộ registry cục bộ kiểm một tập quy tắc BACKWARD đã giản lược: thêm trường có default được chấp nhận, trường bắt buộc mới không default và đổi type bị từ chối. Không suy rộng bộ kiểm này thành toàn bộ quy tắc Avro hoặc Schema Registry production.
- **Cần làm:** sửa `check_schema_evolution_backward` trong `lab/src/template.py`. Đăng ký v1, thử v2/v3/v4 và kiểm tra version chỉ tăng khi schema được chấp nhận.
- **Sản phẩm:** code và log kiểm tra M5; giải thích và đường dẫn bằng chứng trong báo cáo.
- **Cần hiểu:** Bộ registry cục bộ kiểm một tập quy tắc BACKWARD đã giản lược: thêm trường có default được chấp nhận, trường bắt buộc mới không default và đổi type bị từ chối. Không suy rộng bộ kiểm này thành toàn bộ quy tắc Avro hoặc Schema Registry production.
- **Tự kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`. v1 và v2 được chấp nhận; v3 và v4 bị từ chối với lý do và tên trường cụ thể.


## Tự kiểm và nộp (13 phút)

- **Mục tiêu:** giữ bằng chứng gắn với đúng code đã nộp.
- **Cần làm:** chạy lại `python lab/tools/check_frozen.py`, autograder và tests, lưu log trong lab/results, hoàn thiện báo cáo, commit và push.
- **Sản phẩm:** repo cá nhân và link LMS theo [docs/SUBMISSION.md](SUBMISSION.md).
- **Cần hiểu:** exit code, số test, điểm rubric và kết quả vấn đáp là các thông tin khác nhau.
- **Tự kiểm tra:** checklist nộp bài hoàn tất; các mục chưa đạt được khai rõ, không sửa log hoặc test để làm xanh.
