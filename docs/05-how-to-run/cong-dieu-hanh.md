# Cổng điều hành (http://localhost:8060)

Một trang web gom toàn bộ hệ thống: báo cáo tổng quan, luồng dữ liệu, nạp dữ liệu, giám sát và quản trị mô hình.
FlowLab (cổng 8050) vẫn giữ nguyên cho các tình huống thử có nhãn `WEB…`.

## Mở

1. Mở Docker Desktop.
2. Chạy `start_portal.bat`, hoặc `docker compose --profile demo up -d --build portal`.
3. Vào <http://localhost:8060>. Nút ở góc dưới bên trái cho biết dịch vụ nào đang có sự cố.

## Các trang

| Trang | Làm được gì | Nguồn số liệu |
|---|---|---|
| Tổng quan | Doanh thu, đơn, tỷ lệ hủy, sản phẩm, tỉnh thành, tồn kho theo kỳ và theo sàn | Schema `mart`, cùng nguồn với Power BI |
| Chi tiết sản phẩm | Mở bằng cách bấm tên sản phẩm ở trang khác: lượng bán, dự báo, tồn kho, đề xuất đặt hàng, đơn gần nhất của một SKU | Schema `mart` |
| Luồng dữ liệu | Theo dõi đơn đi qua Kafka, kho thô, kiểm định, kho; phát đơn mô phỏng; mở xem từng tệp thô và dòng bị cách ly | Offset Kafka, `data/pipeline/`, PostgreSQL |
| Nạp dữ liệu | Tải tệp CSV, Excel, JSON; lấy định kỳ từ API; nhận đơn do hệ thống ngoài gửi tới | Đẩy vào Kafka |
| Giám sát | Chỉ số chính, dashboard Grafana, 9 luật cảnh báo, truy vấn PromQL | Prometheus |
| Mô hình AI | Mô hình đang phục vụ, sai số thực tế, thí nghiệm, phiên bản, huấn luyện thử, drift, thử dự báo | MLflow, API dự báo, `mart` |
| Đặt hàng, Power BI | Đề xuất đặt hàng kèm lý do; tìm, lọc theo nhóm ABC, sắp xếp theo cột; tải phiếu đặt hàng, trạng thái data mart | `mart.fact_replenishment_daily` |

## Nạp dữ liệu

Cổng không ghi thẳng vào kho. Cả ba cách đều gửi bản tin vào Kafka rồi đi đúng đường của pipeline.

**Tải tệp.** Chọn tệp, xác nhận ghép cột, bấm **Kiểm tra dữ liệu**. Bước kiểm tra chạy bằng chính mã ETL (hợp đồng
`orders-v1`, kiểm định, xung đột mã đơn, khử trùng) nên số hợp lệ và số cách ly báo trước khớp với kết quả thật. Sau khi
đẩy, trang theo dõi lô tới khi vào kho.

- Tối đa 10 MB và 5.000 dòng mỗi tệp.
- Chỉ các cột được ghép mới được gửi. Tên, số điện thoại, địa chỉ người mua bị bỏ lại.
- Tệp có mã đơn bị che bằng `*` bị từ chối, vì nhiều đơn khác nhau sẽ trùng mã.
- Gửi lại cùng tệp là an toàn: dòng cũ được cập nhật, không sinh bản trùng.

**Lấy từ API.** Khai báo địa chỉ GET trả JSON, header xác thực, chu kỳ. Cổng chỉ gửi bản ghi mới hoặc vừa thay đổi. Chưa có
API thật thì dùng API mẫu `http://localhost:8060/mock/shopee/orders` (dữ liệu mô phỏng). Open API của Shopee và TikTok Shop
yêu cầu ký từng yêu cầu bằng khóa đối tác; phần ký này **chưa làm**, nên hiện cần một dịch vụ trung gian trả JSON.

**Nhận từ hệ thống ngoài.** `POST /api/v1/ingest/{shopee|tiktok|inventory}` với header `X-API-Key`, thân
`{"records": [...]}`, tên trường đúng như của sàn, tối đa 1.000 bản ghi mỗi lần.

## Quản trị mô hình

- **Huấn luyện thử** chạy trên bản sao mã ở thư mục tạm, ghi kết quả vào thí nghiệm MLflow `demand-forecasting-portal`.
  Feature store, `feature_spec.json`, manifest và mô hình đang phục vụ không bị đổi. Naive luôn chạy kèm làm mốc.
- **Kiểm tra drift** dựng lại đặc trưng từ ngày đã xác nhận rồi so 7 ngày gần nhất với 28 ngày trước. Chọn “Cập nhật kết
  quả lên Prometheus” thì thay `drift_summary.json`; bản cũ lưu ở `data/monitoring_reports/history/`.
- **Đưa vào phục vụ** do người vận hành bấm và gõ `TRIỂN KHAI`. Điều kiện bắt buộc: cùng giao thức đánh giá, cùng nguồn dữ
  liệu đã xác nhận, đủ tệp mô hình, WAPE tính được. Điều kiện chất lượng: tốt nhất trong lượt huấn luyện và cả 3 fold chấm
  được; không đạt thì phải ghi lý do.
- Thứ tự: đăng ký phiên bản → ghi manifest → API nạp lại → chỉ đổi stage khi API xác nhận đúng phiên bản. Lỗi ở bước nào thì
  khôi phục manifest cũ. Mọi thao tác ghi vào `data/portal/model_audit.jsonl`.

## Dashboard Grafana trong cổng

Cổng đọc `monitoring/grafana/provisioning/dashboards/ecommerce_mlops_dashboard.json` và vẽ lại các panel từ cùng truy vấn
Prometheus. Tên panel hiện bằng tiếng Việt theo bảng `DISPLAY` trong `portal/monitoring.py`; tệp dashboard và giao diện Grafana
giữ nguyên. Panel mới chưa có trong bảng sẽ hiện tên gốc. Rê chuột vào tên để xem tên trong Grafana.

Số SKU cảnh báo ở đây khác trang Đặt hàng vì API dự báo tính nhanh cho cả danh mục (chờ hàng 3 ngày, mức phục vụ 95%), còn trang
Đặt hàng tính theo từng nhóm ABC. Không nhúng trực tiếp Grafana, vì cách đó phải tắt chống nhúng và cho xem không cần đăng nhập.

## Tìm sản phẩm

Các ô tìm nhận tên có dấu, không dấu hoặc mã SKU (“noi chien” ra “Nồi chiên không dầu”). Kho có 219 SKU nhưng nhiều SKU thử
nghiệm trùng tên, nên mã SKU luôn hiện kèm. Kỳ báo cáo và sàn đang chọn ở Tổng quan được giữ khi mở chi tiết sản phẩm.

## Power BI

Cổng cho cái nhìn tổng quát. Power BI (`powerbi/BaoCaoQuanLy/BaoCaoQuanLy.pbip`) dùng cùng data mart cho phân tích nghiệp vụ.
Refresh theo lịch và cảnh báo tự động của Power BI cần Power BI Service và tài khoản doanh nghiệp; **chưa cấu hình**.

## Bảo mật và giới hạn

- Chỉ mở trên `127.0.0.1`. Thao tác thay đổi cần mã phiên và đúng Origin; hệ thống ngoài chỉ gọi được đường dẫn nhận dữ liệu.
- Chưa có đăng nhập và phân quyền: ai dùng được máy này đều thao tác được. Cần bổ sung trước khi đưa lên máy chủ.
- Kết nối PostgreSQL ở chế độ chỉ đọc.
- Giá trị header xác thực và khóa API lưu dạng chữ thường trong `data/portal/` (không lên Git, không hiện lại trên web).
- Cổng khởi động lại thì kết nối API ở trạng thái tạm dừng, tác vụ đang chạy bị ghi là gián đoạn.

## Kiểm thử

```powershell
python -m pytest tests/test_portal.py -q
```

Tắt riêng cổng: `docker compose --profile demo stop portal`. Không dùng `docker compose down -v`.
