# Lần 18: Hoàn thiện giao diện cổng điều hành

**Ngày:** 13/12/2026. Phạm vi: `portal/`, không đổi pipeline, mô hình đang phục vụ hay báo cáo Power BI.

## 1. Vấn đề

Giao diện của lần 16 hiện đủ số nhưng người xem phải tự tìm điều đáng lo. Các SKU không so được với nhau, phiếu đặt hàng không sửa được,
và bộ lọc mất khi tải lại trang.

## 2. Đã làm

| Phần | Thay đổi |
|---|---|
| Tổng quan | Vạch kỳ trước trên biểu đồ, mục “Cần chú ý”, phân rã nguyên nhân doanh thu đổi, sản phẩm tăng giảm mạnh nhất, bảng nhiệt theo giờ và thứ |
| Sản phẩm (mới) | So sánh toàn bộ SKU, lọc theo ngành hàng và tình trạng tồn |
| Đặt hàng | Bỏ chọn và sửa số lượng trước khi tải phiếu; thanh so tồn với điểm đặt hàng; hạn đặt hàng; lịch sử các lần đánh giá |
| Power BI (mới) | Tách khỏi trang Đặt hàng; nói rõ trang báo cáo nào trả lời câu hỏi nào |
| Mô hình AI | Nhu cầu đã bán và dự báo trên cùng trục; sai số sau triển khai của mọi phiên bản, có ghi phiên bản |
| Luồng dữ liệu | Mỗi bước có logo và tên công cụ: Shopee, TikTok Shop → Apache Kafka → MinIO, Parquet → Python, pandas → PostgreSQL. Logo lưu ở `portal/static/logo/` |
| Toàn cổng | Menu theo nhóm, số việc cần xử lý cạnh tên trang, tìm nhanh `Ctrl K`, bộ lọc nằm trên địa chỉ trang, bố cục cho điện thoại |

Nhận định ở Tổng quan do các hàm thuần trong `portal/insights.py` tính theo luật cố định, không dùng mô hình ngôn ngữ. Phân rã doanh thu
dùng LMDI: ba phần cộng lại đúng bằng mức thay đổi, không có phần dư.

## 3. Kiểm chứng

| Phép thử | Kết quả |
|---|---|
| Tổng ba phần phân rã so với mức đổi doanh thu (7, 30, 90 ngày; từng sàn) | Lệch 0 đồng |
| Doanh thu cộng từ trang Sản phẩm so với Tổng quan (30 ngày) | Khớp 7.139.392.600 đồng |
| Thời gian trả lời: tổng quan / sản phẩm | 0,5–0,7 giây / 0,4–0,7 giây |
| Chrome headless ở 1440, 1100 và 390 px | Không lỗi JavaScript, không tràn ngang |
| Sửa phiếu: bỏ dòng, đổi số lượng, tải CSV | Tệp khớp màn hình |
| Kiểm thử cổng / toàn bộ | 44 đạt / 312 đạt, 29 bỏ qua (test PostgreSQL bật riêng) |

Lỗi gặp khi kiểm tra và đã sửa: kỳ 1 năm chưa có kỳ trước nhưng vẫn báo tỷ lệ hủy tăng; tên sản phẩm dài đẩy cột tồn kho ra ngoài bảng;
menu chồng chữ trên điện thoại; nhãn ngày dính nhau ở biểu đồ hẹp.

## 4. Giới hạn

- Dữ liệu là mô phỏng và có các đợt thử tải, nên so sánh hai kỳ phản ánh cả đợt thử. Cổng nêu ngày gây đột biến nhưng không loại ngày đó.
- Phiếu đặt hàng chỉ tải về, không lưu lịch sử và không gửi nhà cung cấp.
- Chưa có đăng nhập và phân quyền.

## 5. Minh bạch sử dụng AI

- **AI hỗ trợ (Claude Code):** thiết kế giao diện, viết mã, kiểm thử, kiểm tra ảnh chụp và viết tài liệu.
- **Sinh viên thực hiện:** đặt yêu cầu trực quan, nhiều thông tin có giá trị và dễ dùng; đề xuất dùng logo công cụ ở trang Luồng dữ liệu; quyết định để lại các lỗi không ảnh hưởng vận hành.
