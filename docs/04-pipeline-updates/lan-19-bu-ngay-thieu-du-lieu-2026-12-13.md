# Lần 19: Bù dữ liệu cho các ngày thiếu

**Ngày:** 13/12/2026. Công cụ: `scripts/fill_missing_days.py`.

## 1. Vấn đề

Nguồn mô phỏng chỉ chạy những ngày có thử nghiệm, nên từ 16/11 đến 12/12 có 18 ngày không có đơn nào, và ngày 02/12 chỉ có 122 dòng.
Tồn kho của 20 sản phẩm chính cũng thiếu ở 34 ngày. Biểu đồ bị ngắt quãng và mô hình trung bình trượt tính cả những ngày trống.

## 2. Cách làm

- **Dữ liệu bù là mô phỏng**, sinh bằng đúng bộ sinh và tham số đã dùng cho 01–15/11 (seed 20261116, 300 đơn cơ bản/ngày), rồi kéo dài
  đến 12/12. Chạy lại cho ra đúng 11.709/11.709 đơn cũ, giống cả SKU và số lượng, nên phần bù nối liền với phần đã có.
- Ngày thiếu đơn là ngày không có đơn hoặc dưới 20% trung vị 28 ngày trước, cùng ngưỡng với bước xác nhận ngày.
- Tồn kho chỉ bù cặp SKU–ngày chưa có. Không sửa, không xóa dòng có sẵn. Không bù ngày 13/12 vì ngày chưa kết thúc.
- Đơn và tồn kho gửi qua Kafka rồi đi qua MinIO, ETL, kho và mart như dữ liệu thường. Đơn bù mang tiền tố `SIM26GAP-`.

## 3. Kết quả

| Chỉ số | Trước | Sau |
|---|---|---|
| Ngày không có đơn (01/01–12/12) | 18 | 0 |
| Ngày chưa xác nhận đủ dữ liệu | 19 | 0 |
| Dòng đơn trong kho | 184.057 | 196.064 (thêm 12.007) |
| Dòng tồn kho | 6.323 | 7.003 (thêm 680) |

- 12.007 đơn vào kho sau khoảng 2 phút, 0 dòng bị cách ly; worker tự xác nhận đủ 19 ngày.
- 184.057 dòng đơn cũ và 6.323 dòng tồn kho cũ giữ nguyên mã băm. Kho và mart khớp 196.064 dòng. Mô phỏng Refresh Power BI: PASS.
- Trước khi chạy đã sao lưu kho và khôi phục thử đạt (`backups/ecom_warehouse-20261213-0132*.dump`). Kế hoạch gửi: `output/bu-du-lieu-2026-12-13/ke-hoach.json`.

## 4. Tính lại dự báo và đề xuất đặt hàng

Dự báo 13–26/12 của v5 được tạo khi lịch sử còn trống nên thấp hơn khoảng 5 lần. Bảng dự báo chỉ thêm và bỏ qua bản trùng khóa phát hành,
nên phải xóa 1.036 dòng cũ (chưa dòng nào được chấm sai số) rồi chạy lại đúng mô hình v5. Sinh viên duyệt việc xóa này.

| Chỉ số | Trước | Sau |
|---|---|---|
| Tổng dự báo 14 ngày của v5 (74 SKU) | 4.741 | 25.310 |
| SKU cần đặt / phải đặt ngay | 14 / 0 | 20 / 15 |
| Số lượng đề xuất | 2.194 | 16.806 |

Mô hình, manifest và Registry không đổi. Dòng cũ lưu ở `output/bu-du-lieu-2026-12-13/` (dự báo và đề xuất đặt hàng).

## 5. Ảnh hưởng cần biết

- Tổng đơn, doanh thu và biểu đồ tháng 11, 12 thay đổi. Số trong báo cáo đồ án, slide và ảnh Power BI chụp trước ngày 13/12 không gồm
  phần bù. Power BI phải Refresh mới thấy dữ liệu mới.
- Một số ngày nguồn chỉ chạy một đến hai giờ (16, 17, 19, 20, 22, 23, 29/11 và 12/12) vẫn giữ nguyên vì đủ số đơn. Biểu đồ theo giờ vì
  vậy còn dồn vào vài khung giờ, và ngày 22/11 vẫn có tỷ lệ hủy cao do thử tải.
- Tồn kho nhảy bậc ở ranh giới giữa ngày bù và ngày nguồn chạy thật, vì mỗi lượt chạy nguồn bắt đầu với mức tồn riêng.
- Cảnh báo “Khối lượng mẻ ETL lệch khỏi mức tham chiếu” bật khi nạp phần bù và tự tắt sau 15 phút.

## 6. Minh bạch sử dụng AI

- **AI hỗ trợ (Claude Code):** tìm ngày thiếu, viết công cụ, chạy bù, đối soát và viết tài liệu.
- **Sinh viên thực hiện:** yêu cầu bù đủ dữ liệu cho các ngày thiếu; duyệt việc xóa và tính lại dự báo.
