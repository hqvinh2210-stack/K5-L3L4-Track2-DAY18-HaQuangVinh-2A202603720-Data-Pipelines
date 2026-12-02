# Báo cáo cá nhân Lab 18 — Data Pipelines

## 1. Thông tin

- Họ và tên: Hà Quang Vinh
- MSSV: 2A202603720
- Lớp: K5 · L3/L4 · Track 2
- [Repo bài nộp](https://github.com/hqvinh2210-stack/K5-L3L4-Track2-DAY18-HaQuangVinh-2A202603720-Data-Pipelines)
- Commit code được kiểm thử: `a87ab20`
- Môi trường: Windows 10 build 19045, Python 3.11.15, pytest 8.4.2.

## 2. Tóm tắt cách làm

Lab tách ba việc: quan sát thay đổi tại nguồn qua CDC, ghi vận đơn và sự kiện outbox trong cùng transaction, và xử lý thông điệp tại sink. Tôi đối chiếu batch với CDC ở M1, kiểm tra transaction và routing ở M2, rồi dùng cùng bộ sự kiện cho bốn lượt chạy ở M3. Hai checkpoint cuối kiểm tra WAL khi connector tạm dừng và việc chấp nhận schema mới.

SQLite là cơ sở dữ liệu cục bộ của lab. Broker, WAL, replication slot và registry đều được mô phỏng bằng engine đi kèm. Kết quả phản ánh hành vi của bài thực hành trong môi trường này.

## 3. Kết quả và bằng chứng

Code nằm trong [template.py](../../lab/src/template.py). Log [core](../../lab/results/pytest-core.txt) ghi **10 test đạt** và log [edge/FROZEN](../../lab/results/pytest-edge.txt) ghi **18 test đạt**.

### M1 — Delete Visibility

Tôi tạo slot trước khi nạp seed, sau đó cập nhật `LX-HOP-001` qua `IN_TRANSIT`, `DELIVERY_FAILED` và `COD_COLLECTED`, rồi xóa `LX-DEL-001`. Batch đọc trạng thái hiện tại nên dòng đã xóa biến mất và trạng thái cuối của vận đơn còn lại là `COD_COLLECTED`. CDC đọc theo LSN nên còn giữ các lần cập nhật trung gian, một sự kiện delete và một tombstone có `value=None` cho dòng đã xóa.

Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`. Commit `3b7139f`.

### M2 — Transactional Outbox

Tôi ghi vận đơn và outbox trong cùng transaction. Khi tiêm lỗi ngay sau khi ghi vận đơn, transaction rollback và hai bảng đều rỗng trong ca thử. Khi ghi thành công, mỗi bảng có một bản ghi. Router gửi sự kiện tới `logix.outbox.event.Shipment`, dùng `aggregateid` làm key để các sự kiện của cùng vận đơn vào cùng partition, và đặt `event_id`, `event_type` trong headers.

Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`. Commit `a8f3505`.

### M3 — Crash-and-Replay Proof

Mỗi lượt bắt đầu với broker và sink mới. Với lượt có crash, tôi giữ nguyên broker, consumer group và sink cho lần chạy lại. Điểm crash là sau thông điệp thứ tư, trước khi commit offset.

| Lượt chạy | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có crash và replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có crash và replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp golden ở cả ba chỉ số. Append thường đã có 12 dòng vì các lần cập nhật được lưu thành dòng mới và delete không xóa dòng cũ. So với chính lượt append thường, replay thêm 4 dòng và 3.050.000 đồng. Phép so sánh này tách được phần tăng do replay khỏi khác biệt sẵn có giữa merge và append.

Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` và các test biên về tombstone, điểm crash và append control. Số liệu trong bảng được lấy bằng cách gọi trực tiếp `run_crash_and_replay_proof()`. Commit `9f68d1b`.

### M4 — Replication Slot Hygiene

Khi connector tạm dừng và nguồn vẫn ghi, lag đo được là **50.918 byte**, vượt ngưỡng 32.768 byte. Sau khi resume và gửi heartbeat, lag về 0. Sau khi drop slot và gọi reclaim, WAL còn giữ là 0 byte.

Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` và đối chiếu số byte bằng `run_slot_hygiene_drill()`. Commit `f4e79d2`.

### M5 — Schema Evolution BACKWARD

Registry nhận v1 làm phiên bản đầu tiên. v2 thêm `cod_fee_vnd` với mặc định `0` nên được đăng ký thành phiên bản 2. v3 thêm trường bắt buộc `customs_clearance_code` thiếu mặc định nên bị từ chối. v4 đổi `cod_amount_vnd` từ `int` sang `string` nên cũng bị từ chối. Phiên bản gần nhất vẫn là 2.

Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`. Commit `a87ab20`.

## 4. Quyết định kỹ thuật

Consumer ghi sink trước rồi mới commit offset theo từng partition sau khi xử lý xong cả batch. Nếu dừng giữa hai bước, broker vẫn coi các thông điệp đó là chưa xác nhận và gửi lại. Tôi chấp nhận việc đọc lại để tránh bỏ sót lần ghi. Sink merge xử lý theo khóa vận đơn và dùng LSN để lần ghi cũ không ghi đè trạng thái mới. Sink append thêm dòng cho mỗi lần nhận, nên cùng cách replay làm kết quả COD tăng.

## 5. Khó khăn và cách xử lý

Lần đầu chạy M1, test báo `True is False` ở `batch_saw_delete` và `0 == 1` ở số sự kiện delete. Khi kiểm tra file, hàm vẫn đang trả các giá trị của starter. Sau khi tính lại từ batch và CDC, tôi chạy lại lệnh lọc M1 và thấy cả hai test đạt.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu [rubric](../../docs/RUBRIC.md), CP1 có bằng chứng cho delete và trạng thái trung gian, CP2 có ca commit, rollback và routing, CP3 có đủ bốn lượt và hai phép so sánh, CP4 có các mốc đo WAL, CP5 có kết quả và trường bị từ chối. Phần Docker/dbt tùy chọn được bỏ qua.

Tôi dùng Codex để giải thích đề, hỗ trợ triển khai TODO 1–7 và soạn bản nháp báo cáo từ commit, log và số liệu chạy trực tiếp. Tôi tự chạy các nhóm pytest và đối chiếu kết quả với đề.

## 7. Tài liệu tham khảo

- [Hướng dẫn thực hành Lab 18](../../docs/student_guide.md)
- [Rubric Lab 18](../../docs/RUBRIC.md)
- [Engine mô phỏng](../../lab/src/pipeline_engine.py) và [dữ liệu được cấp](../../lab/raw-data)
