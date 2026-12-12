# Lần 17 - Sửa lỗi sau đợt kiểm tra toàn hệ thống (13/12/2026)

## 1. Lý do

Đợt kiểm tra chỉ đọc ngày 12/12 (dịch vụ, log, kiểm thử, đối soát dữ liệu, bảo mật, mã nguồn) cho thấy dữ liệu đơn hàng khớp
hoàn toàn giữa kho thô, kho tích hợp và data mart, nhưng còn một số lỗi ở dự báo, kiểm định đơn COD và giám sát. Sinh viên quyết định
sửa các lỗi từ mức quan trọng trở xuống. Phần bảo mật mạng để lại, vì hệ thống đang phát triển trên máy cá nhân (mục 5).

## 2. Lỗi đã sửa

| Lỗi | Nguyên nhân | Cách sửa |
|---|---|---|
| `mart.fact_demand_forecast` thiếu 1.204 dòng (lượt dự báo 00:34 ngày 23/11) | `mart.refresh()` nhớ `forecast_id` lớn nhất ở cuối hàm. Batch-forecaster ghi 1.204 dòng trong khoảng 2 giây; nhiều khả năng chúng được ghi sau câu lệnh nạp nhưng trước lúc đọc mốc, nên bị vượt qua vĩnh viễn | Thêm mọi dòng mà mart chưa có, thay vì lọc theo mốc. Dòng sót tự được bù ở lượt sau |
| Đơn COD của Shopee bị cách ly `SHIP_TIME_BEFORE_PAY_TIME` | Bước hợp nhất schema không chuyển cờ COD sang bộ kiểm định | Thêm trường `is_cod`, suy từ cờ của sàn (`cod`, `is_cod`) hoặc phương thức thanh toán. Đơn trả trước vẫn bị kiểm tra như cũ |
| `PROCESSED`, `TO_CONFIRM_RECEIVE` bị coi là trạng thái lạ | Thiếu trong danh mục | Thêm vào bộ kiểm định và `mart.dim_order_status` ("Đang xử lý", "Đã giao"). `IN_TRANSIT`, `CANCEL_REQUESTED` cũng có nhóm riêng thay vì "Khác" |
| Dự báo có thể hết sau 14 ngày | Batch-forecaster chỉ chạy lại khi có ngày lịch sử mới hoặc đổi mô hình | Chạy lại cả khi sang ngày mới. Lịch sử không đổi thì mỗi lượt chỉ thêm phần ngày chưa có dự báo |
| Thử dự báo cho ngày đã qua được lưu như dự báo thật (36 dòng v5) | Chỉ so với ngày cuối của lịch sử | Không lưu khi ngày mục tiêu đã trôi qua theo giờ Việt Nam. 36 dòng cũ giữ nguyên |
| Cảnh báo khối lượng mẻ không tự tắt | Gauge giữ kết quả của mẻ cuối | Chỉ báo khi mẻ đó xong trong 15 phút gần nhất |
| Thiếu báo cáo drift bị hiện là 0 | Giá trị mặc định 0 | Trả -1, hiển thị "Chưa kiểm tra" |
| Tuổi lịch sử nhu cầu lệch một ngày từ 0 đến 7 giờ sáng | Tính theo ngày UTC | Tính theo giờ Việt Nam |
| `/predict/batch` không giới hạn số SKU | Thiếu ràng buộc | Tối đa 200 SKU mỗi lần |
| Tệp không có cột tên sản phẩm ghi đè tên thật bằng mã SKU; đơn thiếu khối lượng ghi đè thành 0,1 kg; đơn thiếu tên cửa hàng ghi đè thành "Shop" | `upsert_dim_products` và `upsert_dim_shops` điền giá trị mặc định rồi luôn ghi đè | Thiếu thì giữ giá trị đang có; giá trị mặc định chỉ dùng khi thêm mới |

**Thư viện và ảnh Docker**

- API dự báo và cổng điều hành: fastapi 0.135.1, starlette 1.3.1, requests 2.33.0; cổng điều hành thêm python-multipart 0.0.31. Danh
  mục lỗ hổng của PyPI không còn mục nào cho bốn gói này. Các gói tạo nên kết quả của mô hình (numpy, pandas, scikit-learn, lightgbm, mlflow) giữ nguyên.
- Chưa nâng mlflow 2.14.1 và lightgbm 4.4.0: mlflow phải nâng cùng lúc ở máy chủ, API, cổng và chuyển đổi cơ sở dữ liệu của nó;
  lightgbm phải huấn luyện và đánh giá lại. Phần lớn lỗ hổng của mlflow nằm ở máy chủ khi bị truy cập từ bên ngoài.
- MinIO cố định theo mã băm của bản đang chạy. Grafana ghi đúng phiên bản thật là 10.1.2; trước đây nhãn 11.0.0 trên máy trỏ nhầm.

**Sao lưu:** thêm `scripts/backup_warehouse.py`, cách dùng ở [core-pipeline.md](../05-how-to-run/core-pipeline.md).

## 3. Kiểm chứng

| Phép thử | Trước | Sau |
|---|---|---|
| Dự báo trong kho / trong mart | 12.648 / 11.444 | 13.684 / 13.684 |
| SKU được chấm sai số cho ngày 23/11 (dự báo trước 1 ngày) | 5 (WAPE 59,8%) | 91 (WAPE 36,7%) |
| Tệp mẫu Shopee 5.000 dòng: vướng thời gian giao và trả tiền | 1.926 | 2 (không phải COD) |
| Tệp mẫu Shopee: trạng thái không hợp lệ | 26 | 0 |
| Mô phỏng Refresh Power BI | FAIL (`mart_reconciles_public`) | PASS, 16/16 điều kiện |
| Kiểm thử mart trên PostgreSQL thật | 10/11 | 13/13 |
| Kiểm thử thường | 298 đạt | 305 đạt |
| Luật cảnh báo (promtool) | 6 trường hợp | 7/7 đạt |

- Dự báo 14 ngày cho 60 SKU trước và sau khi nâng thư viện giống nhau từng byte. `model_manifest.json` và `feature_spec.json` giữ nguyên mã băm.
- Thử đầu-cuối qua cổng điều hành: tệp 4 đơn (mã `COD261213…`) vào kho sau 16 giây; 3 đơn COD hợp lệ, 1 đơn trả trước có thời gian sai bị cách ly.
- Lỗi ghi đè tên sản phẩm lộ ra ở lượt kiểm tra thứ hai, do chính tệp thử 4 đơn ở trên gây ra: sản phẩm `OMO-6KG` bị đổi tên thành mã
  SKU và giá 175.000 đ thành 100.000 đ. Dòng này đã khôi phục theo bản sao lưu; sau khôi phục, cả 219 sản phẩm giống hệt bản sao lưu.
  Kiểm thử hồi quy trên PostgreSQL thật trượt với mã cũ và đạt với mã mới.
- Bản sao lưu kho (23,6 MB) và MLflow khôi phục thử đủ số dòng ở 10 bảng.

## 4. Ảnh hưởng tới số đã công bố

Sai số thực tế của Naive v4 có thêm 86 SKU của ngày 23/11, nên thẻ và biểu đồ sai số thực tế trong Power BI có thể khác ảnh chụp cũ sau
khi Refresh. Số đơn, doanh thu và tồn kho không đổi vì các lỗi trên.

## 5. Phần để lại có chủ đích

- **Bảo mật mạng:** các cổng dịch vụ còn mở trên mọi địa chỉ mạng, mật khẩu mặc định, MLflow không đăng nhập, container chạy quyền root.
  Cần xử lý trước khi đưa hệ thống ra khỏi máy cá nhân.
- **Phương thức thanh toán ngoài danh mục:** tên như "Cash on Delivery" trong tệp của sàn chưa có trong `Dim_Payment`, nên hiện là
  "Không xác định" ở báo cáo. Không ảnh hưởng doanh thu hay kiểm định.

## 6. Minh bạch sử dụng AI

- **AI hỗ trợ (Claude Code):** kiểm tra hệ thống, tìm nguyên nhân, sửa mã, viết kiểm thử và tài liệu.
- **Sinh viên thực hiện:** yêu cầu đợt kiểm tra, quyết định phạm vi sửa và phần để lại.
