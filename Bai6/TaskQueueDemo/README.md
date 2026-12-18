# Bài 6: Xử lý bất đồng bộ với hàng đợi và Worker Service

## 1. Vì sao `POST /api/submissions` trả `202 Accepted`?
- **200 OK**: Yêu cầu đã hoàn thành và kết quả có ngay trong phản hồi (như khi gọi đồng bộ Bài 5, máy khách phải chờ trọn thời gian chấm ~2 giây).
- **202 Accepted**: API chỉ tiếp nhận yêu cầu, cấp `submissionId`, đẩy công việc vào hàng đợi RabbitMQ rồi trả phản hồi ngay (~10 ms) kèm `status: "Processing"` và `statusUrl` để máy khách hỏi lại sau. Thời gian chấm bài được chuyển từ kết nối HTTP sang tiến trình nền (`Grading.Worker`).

## 2. Luồng xử lý 5 bước của EduSubmit
1. **Máy khách → `Submission.Api`**: Gửi `POST /api/submissions`.
2. **`Submission.Api`**: Cấp `submissionId`, lưu trạng thái `Processing` và trả ngay `202 Accepted` kèm `statusUrl`.
3. **`Submission.Api` → RabbitMQ**: Đóng gói `GradingJobMessage` (JSON, `Persistent = true`) và gửi vào hàng đợi bền vững `edusubmit.grading.jobs` qua default exchange (`""`).
4. **RabbitMQ → `Grading.Worker`**: Broker giao thông điệp cho một worker đang rảnh (cơ chế *notify*, `autoAck: false`).
5. **`Grading.Worker`**: Chấm bài nền (giả lập 2 giây), chấm xong mới gọi `BasicAckAsync` để broker xóa thông điệp.

## 3. Ý nghĩa của `Ready` và `Unacked` trên trang quản trị RabbitMQ (15672)
- **`Ready`**: Số lượng thông điệp đang nằm chờ trong hàng đợi, chưa được giao cho worker nào.
- **`Unacked`**: Số lượng thông điệp đã được giao cho worker nhưng worker chưa gửi xác nhận (`ACK`). Nếu worker bị tắt trước khi `ACK`, thông điệp sẽ quay lại trạng thái `Ready` để giao lại cho worker khác.

## 4. Kết quả thí nghiệm BT2 (3 worker, 10 bài)
Chạy 3 tiến trình `Grading.Worker` cùng lúc (`W1`, `W2`, `W3`) và gửi 10 bài nộp:

| Worker | Các bài đã chấm | Số bài |
| :--- | :--- | :---: |
| W1 | *(điền danh sách bài máy bạn in ra, vd: 1002, 1006, 1009)* | 3 |
| W2 | *(điền danh sách bài máy bạn in ra, vd: 1003, 1005, 1008)* | 3 |
| W3 | *(điền danh sách bài máy bạn in ra, vd: 1001, 1004, 1007, 1010)* | 4 |
| **Tổng** | **Không bài nào trùng lặp** | **10** |

*Giải thích:* Các worker cùng lắng nghe một hàng đợi theo mô hình *competing consumers* nên mỗi bài chỉ được giao cho **đúng một** worker.

## 5. Trả lời BT4 (`Notification.Worker` nghe chung hàng đợi)
- **Hiện tượng:** Nếu cho `Notification.Worker` nghe **chung** hàng đợi `edusubmit.grading.jobs`, các bên tiêu thụ sẽ **chia nhau** thông điệp. `Notification.Worker` lấy mất một số bài khiến các bài đó không bao giờ được chấm (kẹt `Processing`).
- **Đề xuất cách sửa:** Dùng **fanout exchange** (Bài 7). `Grading.Worker` chấm xong sẽ phát sự kiện `SubmissionGraded` vào fanout exchange, mỗi dịch vụ quan tâm (`Notification`, `Audit log`, ...) sẽ có một hàng đợi riêng nối vào exchange đó để tất cả cùng nhận được bản sao thông điệp.

## 6. Bảng Phá thử

| Thao tác | Dự đoán | Kết quả thật | Giải thích |
| :--- | :--- | :--- | :--- |
| POST thiếu `answerText` | API từ chối 400 hoặc worker lỗi | Khi chưa validate: trả 202, worker lỗi trước ack và `Unacked` kẹt mãi. Sau khi làm BT1: trả `400 Bad Request` | Không kiểm tra đầu vào gây lỗi ở worker; kiểm tra ở cửa vào giúp chặn sớm |
| POST JSON hỏng `{ abc` | API từ chối | `400 Bad Request`, không vào hàng đợi | Minimal API từ chối khi đọc body không hợp lệ |
| Tắt RabbitMQ rồi POST | Không gửi được | `500 BrokerUnreachableException` | Phụ thuộc thời gian chuyển sang broker |
| Đổi tên `GradingQueue` ở worker | Worker không nhận được bài | Worker chờ mãi; trên 15672 xuất hiện 2 hàng đợi | Khai báo sai tên sẽ tự tạo một hàng đợi mới |
| Đặt `autoAck: true`, tắt worker khi đang chấm | Có thể mất bài | Thông điệp bị mất, không ai chấm lại | Broker xóa thông điệp ngay khi vừa giao |