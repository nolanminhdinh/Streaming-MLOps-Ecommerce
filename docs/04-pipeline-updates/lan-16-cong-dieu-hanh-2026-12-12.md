# Lần 16 - Cổng điều hành hợp nhất (12/12/2026)

## 1. Lý do

Muốn trình bày hoặc vận hành hệ thống phải mở riêng FlowLab, MinIO, MLflow, Swagger, Grafana, Prometheus, pgAdmin. Người dùng
cũng chưa có cách đưa tệp hoặc API của mình vào pipeline. Cổng điều hành gom các việc này vào một trang.

## 2. Thay đổi

| Phần | Nội dung |
|---|---|
| `portal/` (mới) | Backend FastAPI và giao diện tĩnh, không phụ thuộc Internet |
| `docker-compose.yml` | Thêm service `portal` (profile `demo`, `127.0.0.1:8060`); không đổi service khác |
| `ingestion/consumer_to_minio.py`, `consumer_inventory_to_postgres.py` | Đăng ký tín hiệu dừng trong `main()` thay vì lúc import, để dùng lại hàm kiểm tra ở nơi khác |
| `tests/test_portal.py` (mới) | 37 kiểm thử, không cần Docker |

Cách dùng: [cong-dieu-hanh.md](../05-how-to-run/cong-dieu-hanh.md).

**Bổ sung cùng ngày, theo góp ý của sinh viên về giao diện:** tên sản phẩm không còn bị cắt bằng dấu “...”; ô tìm sản phẩm theo tên ở
Thử dự báo; tìm, lọc ABC, sắp xếp ở trang Đặt hàng; tên panel Grafana bằng tiếng Việt; trang chi tiết cho từng sản phẩm.

## 3. Kiểm chứng trên stack thật

| Phép thử | Kết quả |
|---|---|
| Tải tệp Shopee 12 dòng, 1 dòng lỗi | Dự kiến 11 hợp lệ, 1 cách ly; thực tế 11 và 1, xong sau 28 giây |
| Tải tệp TikTok Shop 12 dòng, 1 dòng lỗi | Như trên, 29 giây |
| Tải tệp tồn kho 3 dòng | 3 dòng vào kho sau 7 giây |
| Kiểm tra lại đúng tệp Shopee | 0 dòng mới, 11 dòng cập nhật |
| Nhận đẩy qua khóa API | 1 đơn vào kho; sai khóa trả 401 |
| Kéo từ API mẫu 3 lượt, mỗi lượt 4 đơn mới | 12 đơn gửi Kafka |
| Phát mô phỏng 3 đơn/giây trong 1 phút, có lỗi cố ý | 179 đơn, 10 lỗi, 7 gửi lại |
| Kiểm tra drift (không công bố) | 7/8 đặc trưng đổi phân phối, 6,9 giây |
| Huấn luyện thử 5 thuật toán | 118 giây; manifest, feature store, `feature_spec.json`, `training_status.json` giữ nguyên mã băm SHA-256 |
| Doanh thu và số lượng của một SKU ở trang chi tiết so với Tổng quan | Khớp 24/24 phép so (8 SKU, 3 phạm vi) |
| Toàn bộ kiểm thử | 298 đạt, 26 bỏ qua (cần PostgreSQL hoặc mart) |

**Triển khai mô hình:** lúc làm cổng, thao tác này chỉ được kiểm bằng MLflow và API giả. Sau đó sinh viên tự triển khai trên stack
thật lúc 14h37 ngày 12/12: v4 (Naive) → v5 (Trung bình trượt), nhật ký ghi thành công. Quay lại phiên bản cũ chưa chạy trên stack thật.

## 4. Phát hiện khi làm

1. **Thứ hạng mô hình thay đổi theo dữ liệu.** Lượt huấn luyện thử trên lịch sử đến 29/11/2026 (326 ngày, 140.546 dòng) cho WAPE:
   Trung bình trượt 77,38%, Ridge 84,82%, Seasonal Naive 87,93%, Naive 91,03%, LightGBM 121,02%. Ở lượt 16/11 (đến 15/11), Naive
   tốt nhất với 58,22%. Hai lượt đo trên khoảng ngày khác nhau nên không so trực tiếp. Khi chạy lượt này, mô hình đang phục vụ là Naive v4; hiện là v5.
2. **Đơn COD của Shopee bị cách ly.** Trong bộ mẫu 5.000 dòng, 1.926 dòng vướng `SHIP_TIME_BEFORE_PAY_TIME`. Bộ kiểm định có
   miễn trừ cho đơn COD theo cờ `is_cod`, nhưng bước hợp nhất schema không chuyển cờ này sang nên miễn trừ không có tác dụng.
   Đã sửa ở [lần 17](lan-17-sua-loi-sau-kiem-tra-he-thong-2026-12-13.md).
3. **Trạng thái `PROCESSED` và `TO_CONFIRM_RECEIVE`** có trong bộ mẫu Shopee nhưng chưa có trong danh mục trạng thái hợp lệ (26 dòng). Đã sửa ở lần 17.
4. **Tỷ lệ hủy 30 ngày cao bất thường** do ngày 22/11 có thử tải cao điểm: 14.861 đơn, 82,4% bị hủy vì hết tồn mô phỏng.

## 5. Minh bạch sử dụng AI

- **AI hỗ trợ (Claude Code):** viết mã, kiểm thử, tài liệu của cổng điều hành và chạy các phép thử ở mục 3.
- **Sinh viên thực hiện:** đưa ra yêu cầu (một web gom toàn hệ thống, tải dữ liệu hoặc nối API, quản trị mô hình, dashboard tổng
  quát; Power BI dành cho nghiệp vụ), kiểm tra và quyết định có dùng trong đồ án hay không.
