# Hệ thống dữ liệu luồng và MLOps dự báo nhu cầu hàng hóa thương mại điện tử

Đồ án tốt nghiệp ngành Khoa học Dữ liệu. Hệ thống làm các việc sau:

- thu nhận đơn hàng Shopee và TikTok Shop theo thời gian thực;
- làm sạch và hợp nhất dữ liệu qua ba tầng Bronze, Silver, Gold;
- dự báo nhu cầu 14 ngày cho từng sản phẩm;
- đề xuất lượng hàng cần đặt cho từng SKU.

Toàn bộ chạy bằng Docker Compose trên một máy.

![Sơ đồ kiến trúc hệ thống](docs/assets/kien-truc-he-thong.png)

<sub>Sơ đồ dựng từ [docs/assets/build_diagram.js](docs/assets/build_diagram.js), bản vector: [kien-truc-he-thong.svg](docs/assets/kien-truc-he-thong.svg).</sub>

**Mục lục:** [1. Bài toán](#1-bài-toán) · [2. Cách hệ thống giải quyết](#2-cách-hệ-thống-giải-quyết) · [3. Kết quả kiểm chứng](#3-kết-quả-kiểm-chứng) · [4. Công nghệ sử dụng](#4-công-nghệ-sử-dụng) · [5. Giao diện](#5-giao-diện) · [6. Chạy thử](#6-chạy-thử) · [7. Cấu trúc thư mục](#7-cấu-trúc-thư-mục) · [8. Giới hạn và hướng phát triển](#8-giới-hạn-và-hướng-phát-triển) · [9. Tài liệu](#9-tài-liệu)

---

## 1. Bài toán

### Bối cảnh

Một nhà bán hàng bán cùng lúc trên Shopee và TikTok Shop. Đơn hàng nằm ở hai hệ thống khác nhau và được xuất ra với hai cấu trúc khác nhau: bộ mẫu dùng trong đồ án có 84 cột phía Shopee và 71 cột phía TikTok Shop. Việc theo dõi tồn kho và quyết định đặt hàng thường làm bằng bảng tính vào cuối ngày. Ngày thường thì cách này còn chạy được. Vào ngày khuyến mãi lớn như 10/10 hay 11/11, số đơn tăng gấp nhiều lần và hàng bán chạy có thể hết ngay trong ngày, trước khi bảng tính kịp được cập nhật.

### Vấn đề cần giải quyết

| # | Vấn đề | Hậu quả nếu không xử lý |
|---|---|---|
| 1 | Dữ liệu nằm rải rác ở hai sàn, mỗi sàn một cấu trúc | Không có một con số doanh thu và tồn kho chung |
| 2 | Dữ liệu đến chậm: tổng hợp cuối ngày | Ngày cao điểm hết hàng trước khi kịp phản ứng |
| 3 | Sự kiện bị gửi lặp, đến muộn hoặc sai thứ tự; một đơn được cập nhật trạng thái nhiều lần | Doanh thu bị đếm trùng, tồn kho sai |
| 4 | Nguồn đổi cấu trúc hoặc gửi giá trị lỗi | Lỗi âm thầm lan vào báo cáo |
| 5 | Hạ tầng hỏng giữa chừng: cơ sở dữ liệu, kho lưu trữ, tiến trình xử lý | Mất đơn hoặc ghi dở dang |
| 6 | Không truy được một con số trong báo cáo về bản ghi gốc | Khó giải trình khi số liệu bị phản ánh |
| 7 | Đặt hàng theo cảm tính, không phân biệt mặt hàng quan trọng | Hàng chủ lực bị hết, hàng bán chậm bị tồn đọng |
| 8 | Mô hình dự báo không có quy trình quản lý | Không biết mô hình nào đang chạy, dự báo nào do phiên bản nào tạo, không quay lại được bản cũ |

### Phạm vi và giả định

- **Dữ liệu.** Dữ liệu bán hàng thật là dữ liệu bảo mật. Đồ án dùng bộ đơn hàng mẫu đã ẩn danh: Shopee 5.000 dòng, TikTok Shop 2.000 dòng, khoảng 25/12/2025 đến 10/08/2026. Từ cấu trúc của bộ mẫu này, đồ án xây bộ giả lập sinh đơn theo nhịp ngày, có ngày khuyến mãi. **Toàn bộ dữ liệu trong kho là dữ liệu mô phỏng hoặc kiểm thử.**
- **Quy mô hiện tại.** Kho có khoảng 196 nghìn dòng đơn của 219 sản phẩm, từ 01/01 đến 13/12/2026.
- **Ưu tiên.** Mục tiêu chính là pipeline dữ liệu chạy đúng từ đầu đến cuối: kiểm soát chất lượng, chống trùng, phục hồi sau lỗi, nạp gia tăng, truy vết. Học máy là nhánh dùng dữ liệu đó để minh họa quy trình MLOps. Đồ án không tối ưu độ chính xác dự báo.

---

## 2. Cách hệ thống giải quyết

### Tóm tắt: vấn đề → giải pháp

| # | Giải pháp | Mã nguồn chính |
|---|---|---|
| 1 | Hai sàn được chuẩn hóa về một hợp đồng dữ liệu chung và một mô hình hình sao trong PostgreSQL | [warehouse/contracts/orders-v1.json](warehouse/contracts/orders-v1.json), [warehouse/ddl/01_star_schema.sql](warehouse/ddl/01_star_schema.sql) |
| 2 | Đơn đi qua Kafka ngay khi phát sinh. Tiến trình xử lý chạy mỗi 30 giây, nên đơn có mặt trong kho sau vài chục giây | [ingestion/](ingestion/), [scripts/run_pipeline_worker.py](scripts/run_pipeline_worker.py) |
| 3 | Ghi lại bằng upsert theo khóa và phiên bản sự kiện. Cùng mã đơn và cùng thời điểm tạo là cập nhật trạng thái (bản mới nhất thắng). Cùng mã nhưng khác thời điểm tạo là xung đột: đơn đến sau bị cách ly | [warehouse/etl/identity.py](warehouse/etl/identity.py), [warehouse/ddl/03_event_versions.sql](warehouse/ddl/03_event_versions.sql) |
| 4 | Mỗi bản ghi được kiểm tra theo hợp đồng dữ liệu. Bản ghi sai được đưa vào vùng cách ly kèm lý do, không bị ép về giá trị mặc định | [warehouse/etl/contracts.py](warehouse/etl/contracts.py), [warehouse/etl/quarantine.py](warehouse/etl/quarantine.py) |
| 5 | Consumer chỉ xác nhận đã đọc sau khi ghi thành công. Checkpoint chỉ tiến khi ETL thành công. Khóa dùng chung ngăn hai tác vụ ghi chồng lên nhau | [ingestion/consumer_to_minio.py](ingestion/consumer_to_minio.py), [warehouse/etl/coordination.py](warehouse/etl/coordination.py) |
| 6 | Dữ liệu thô được giữ nguyên trong MinIO. Mỗi mẻ ETL đối soát số dòng nhận, hợp lệ và bị cách ly theo từng tệp nguồn; dòng đơn trong kho giữ mã dòng nguồn. Nhờ vậy có thể chạy lại một khoảng ngày và so khớp kho thô với kho dữ liệu | [warehouse/etl/observability.py](warehouse/etl/observability.py), [scripts/backfill_pipeline.py](scripts/backfill_pipeline.py) |
| 7 | Phân loại ABC × XYZ; tính tồn an toàn và điểm đặt hàng theo mức phục vụ riêng cho từng nhóm | [warehouse/reporting/bi_schema.sql](warehouse/reporting/bi_schema.sql) |
| 8 | MLflow lưu mọi lượt huấn luyện và phiên bản. Mô hình chỉ được triển khai khi qua cổng chất lượng. Mỗi dự báo ghi lại phiên bản đã tạo ra nó, và có thể quay về bản cũ | [portal/models.py](portal/models.py), [ml/training/](ml/training/), [serving/app/](serving/app/) |

Muốn tìm nhanh vị trí mã của một tính năng, xem [Bản đồ mã nguồn](docs/ban-do-ma-nguon.md).

### 2.1. Thu nhận theo luồng

- **Kafka.** Producer gửi đơn hàng và nhật ký tồn kho dưới dạng sự kiện JSON vào hai topic Kafka: `ecom.orders.raw` và `inventory.logs`. Kafka làm vùng đệm: khi phía sau chậm hoặc dừng, sự kiện vẫn được giữ lại chứ không mất.
- **At-least-once.** Consumer chỉ xác nhận đã đọc (commit offset) sau khi ghi thành công. Nếu tiến trình chết giữa chừng, sự kiện sẽ được đọc lại. Ở các bước sau, upsert theo khóa bảo đảm đọc lại không sinh bản trùng.
- **Nạp tệp và API.** Dữ liệu từ tệp CSV/Excel hoặc API đối tác (kéo định kỳ, hoặc đối tác đẩy vào bằng khóa API) được nạp qua cổng điều hành. Trước khi gửi, dữ liệu được kiểm tra bằng chính luật của ETL, sau đó cũng đi qua Kafka như đơn thường.

### 2.2. Bronze: kho thô trên MinIO

- Consumer gom sự kiện thành tệp Parquet trong MinIO (chuẩn S3), chia thư mục theo ngày và giờ Việt Nam.
- Tệp thô không bị sửa. Đây là nguồn để chạy lại (replay) hoặc nạp bù (backfill) một khoảng ngày khi cần.
- Bản ghi không qua được kiểm tra được ghi vào `quarantine/` kèm lý do, để xem và xử lý sau.

### 2.3. Silver: ETL vào kho tích hợp PostgreSQL

Service `pipeline-worker` chạy theo chu kỳ 30 giây. Khi có nhiều tệp đang chờ, nó xử lý ngay mẻ tiếp theo (tối đa 100 tệp mỗi mẻ). Mỗi tệp đi qua bốn bước:

1. **Kiểm tra hợp đồng dữ liệu:** đủ cột, đúng kiểu, giá trị hợp lệ. Bản ghi sai đi vào vùng cách ly.
2. **Định danh đơn:** phân biệt "cập nhật trạng thái" với "xung đột mã đơn" (lý do cách ly `ORDER_IDENTITY_CONFLICT`).
3. **Chuẩn hóa:** đưa hai sàn về chung một cấu trúc, tính tiền và gắn ngày nghiệp vụ theo giờ Việt Nam.
4. **Upsert theo khóa dòng đơn và phiên bản sự kiện:** ảnh chụp tồn kho cũ không ghi đè ảnh chụp mới. Checkpoint chỉ tiến khi cả mẻ thành công.

Sau mỗi chu kỳ, worker còn tự xác nhận các ngày đã đủ dữ liệu. Một ngày được xác nhận khi thỏa cả bốn điều kiện:

- ngày đó đã qua;
- không còn tệp chờ xử lý;
- Kafka không còn sự kiện chưa đọc;
- số đơn không thấp bất thường.

Chỉ những ngày đã xác nhận mới được dùng để huấn luyện và dự báo.

### 2.4. Gold: lớp báo cáo `bi` và `mart`

- **`bi`** là các view quyết định: tồn kho hôm nay, đề xuất đặt hàng, độ tin cậy dữ liệu.
- **`mart`** là data mart dạng **bảng vật lý** (9 bảng chiều, 5 bảng sự kiện) và là nguồn duy nhất của Power BI:
  - lịch sử đề xuất đặt hàng được giữ theo từng ngày;
  - mỗi dự báo ghi lại phiên bản mô hình đã tạo ra nó;
  - làm mới gia tăng theo thời điểm nạp, chồng lấn 10 phút để không sót dòng đến muộn.

### 2.5. Dự báo nhu cầu và MLOps

| Bước | Cách làm |
|---|---|
| Đặc trưng | 44 đặc trưng (độ trễ, trung bình trượt, độ lệch chuẩn trượt, giá, lịch...) tính từ các ngày đã xác nhận đủ dữ liệu |
| Huấn luyện | So 5 thuật toán: Naive (mốc so sánh), Seasonal Naive, Trung bình trượt, Ridge, LightGBM. Đánh giá walk-forward 3 fold, dự báo đệ quy nhiều ngày, chỉ số WAPE gộp và độ lệch |
| Quản lý mô hình | MLflow lưu tham số, chỉ số, tệp mô hình của từng lượt. Model Registry giữ các phiên bản để quay lại khi cần |
| Triển khai | Cổng chất lượng gồm hai nhóm điều kiện. Điều kiện bắt buộc: cùng giao thức đánh giá, học trên dữ liệu đã xác nhận, đủ tệp, WAPE tính được. Điều kiện chất lượng: tốt nhất trong lượt, hoặc người vận hành ghi lý do. Stage chỉ đổi sau khi API xác nhận đã nạp đúng phiên bản; nếu lỗi, hệ thống tự quay về bản cũ |
| Phục vụ | FastAPI: `/predict/demand`, `/predict/batch`, `/inventory/reorder-alert`, `/model/reload`, `/ready`, `/metrics` |
| Dự báo theo lô | `batch-forecaster` dự báo 14 ngày cho mọi SKU mỗi khi có ngày mới được xác nhận hoặc khi đổi phiên bản mô hình |
| Drift | So phân phối 7 ngày gần nhất với 28 ngày trước đó bằng KS-test và PSI. Báo drift khi từ 30% đặc trưng trở lên thay đổi |

Huấn luyện, triển khai và kiểm tra drift **do người vận hành kích hoạt** (trên cổng điều hành hoặc bằng dòng lệnh), không chạy tự động theo lịch.

### 2.6. Đề xuất đặt hàng

Sản phẩm được chia theo **ABC** (đóng góp doanh thu) và **XYZ** (mức biến động nhu cầu). Mỗi nhóm ABC có mức phục vụ riêng:

| Nhóm | Mức phục vụ | z |
|---|---|---|
| A | 98% | 2,054 |
| B | 95% | 1,645 |
| C | 90% | 1,282 |

```text
Tồn an toàn        SS  = ⌈ z × σ_ngày × √L ⌉                (L: thời gian chờ hàng, mặc định 3 ngày)
Điểm đặt hàng      ROP = nhu cầu trong L ngày + SS
Mức đặt tối đa         = ROP + nhu cầu 7 ngày
```

Nhu cầu trong L ngày lấy từ dự báo của mô hình khi có đủ dự báo cho cả L ngày. Nếu không đủ, công thức dùng trung bình lịch sử. Khi tồn kho xuống dưới điểm đặt hàng, SKU được đưa vào danh sách cần đặt kèm số lượng đề xuất.

### 2.7. Giám sát và cảnh báo

- Prometheus thu số đo của API dự báo và của pipeline: số tệp chờ, độ trễ, kết quả mỗi chu kỳ, trạng thái mô hình, tỷ lệ drift.
- Grafana hiển thị bảng giám sát.
- Luật cảnh báo gửi qua Alertmanager về một bộ nhận nội bộ (cổng 9094).
- Mỗi service có healthcheck Docker. Worker ghi nhịp tim vào `data/pipeline/status.json`.

### 2.8. Cổng điều hành và Power BI

- **Cổng điều hành** (<http://localhost:8060>) gom việc vận hành về một trang web: tổng quan kinh doanh, luồng dữ liệu, nạp tệp và nối API, giám sát, quản lý mô hình, đề xuất đặt hàng. Cổng không cần Internet.
- **Power BI** (dự án PBIP trong [powerbi/BaoCaoQuanLy/](powerbi/BaoCaoQuanLy/)) đọc từ `mart` theo chế độ Import và có 6 trang: Tồn kho, Dự báo, Đặt hàng nhà cung cấp, Đơn hàng các sàn, Chi tiết SKU, Độ tin cậy dữ liệu.

---

## 3. Kết quả kiểm chứng

Các phép thử dưới đây chạy trên stack thật bằng Docker, trên một máy cá nhân.

| Phép thử | Kết quả |
|---|---|
| Chạy liên tục 1 giờ | 3.318 bản tin Kafka = 3.318 dòng kho thô = 3.318 dòng trong kho. Độ trễ từ lúc nhận đến lúc vào kho p95 khoảng 41 giây. Stack dùng khoảng 3 GB RAM và 1,45 lõi CPU |
| Tải cao điểm | 12 sự kiện/giây trong 20 phút: 14.380 bản tin = 14.380 dòng trong kho = 14.380 dòng trong mart. p95 từ 33 đến 46 giây; hàng đợi Kafka về 0 sau 67 giây |
| Gửi lại cùng bộ dữ liệu | 20/20 lần cho kết quả giống hệt, không sinh bản trùng |
| Thử lỗi hạ tầng | Dừng PostgreSQL, dừng MinIO, tắt đột ngột worker: 3/3 phục hồi, không mất và không trùng đơn |
| Kiểm thử tự động | 316 test đạt, cùng các test chạy trên PostgreSQL thật (bật khi cần) |
| Dự báo | Lượt huấn luyện gần nhất: Trung bình trượt WAPE 77,38%, tốt hơn Naive (91,03%) trên cùng dữ liệu. Mô hình này đang được phục vụ |

Độ trễ vài chục giây chủ yếu đến từ chu kỳ 30 giây của worker. Đây là lựa chọn có chủ đích để không tốn tài nguyên khi không có đơn mới.

Bằng chứng chi tiết:

- [kiểm tra vận hành 1 giờ](docs/07-bao-cao-do-an/kiem-tra-van-hanh-streaming-1-gio-2026-11-19.md);
- [kiểm tra end-to-end](docs/07-bao-cao-do-an/kiem-tra-e2e-va-yeu-cau-pipeline-thuc-te-2026-11-16.md);
- [số đo tải cao điểm](output/peak-load-2026-11-22/);
- [nhật ký thay đổi](docs/04-pipeline-updates/).

---

## 4. Công nghệ sử dụng

| Tầng | Công nghệ | Vai trò trong hệ thống |
|---|---|---|
| Ngôn ngữ | Python 3.12, SQL | Toàn bộ pipeline, ETL, huấn luyện và API |
| Hàng đợi sự kiện | Apache Kafka 7.6 (Confluent), ZooKeeper | Vùng đệm giữa nguồn và xử lý; giữ sự kiện khi phía sau chậm hoặc dừng |
| Kho thô (Bronze) | MinIO, Apache Parquet, PyArrow | Lưu dữ liệu gốc không sửa, dạng cột nén, chuẩn S3 |
| Xử lý | pandas, SQLAlchemy, psycopg2 | Kiểm tra, chuẩn hóa và nạp dữ liệu |
| Kho dữ liệu (Silver, Gold) | PostgreSQL 16 | Mô hình hình sao, view quyết định, data mart; khóa và giao dịch bảo đảm dữ liệu đúng |
| Học máy | scikit-learn, LightGBM | Ridge, LightGBM và các mốc so sánh Naive, Trung bình trượt |
| Quản lý mô hình | MLflow 2.14 | Theo dõi thí nghiệm, Model Registry |
| Phục vụ mô hình | FastAPI | API dự báo và cảnh báo đặt hàng |
| Giám sát | Prometheus, Grafana, Alertmanager | Số đo, bảng giám sát, cảnh báo |
| Kiểm tra drift | KS-test và PSI (tự viết), Evidently (xuất báo cáo HTML nếu có cài) | Phát hiện thay đổi phân phối đặc trưng |
| Báo cáo | Power BI Desktop (PBIP, Import) | Báo cáo quản lý cho người ra quyết định |
| Cổng điều hành | FastAPI, HTML/CSS/JavaScript thuần | Một trang web cho mọi thao tác vận hành |
| Triển khai | Docker Compose | 14 service chạy nền trên một máy |
| Kiểm thử | pytest | Unit test, test tích hợp với PostgreSQL thật |

**Vì sao không dùng Spark hay Hadoop?**

- Khối lượng dữ liệu nhỏ: khoảng 200 nghìn dòng đơn, kho thô vài chục MB. Một máy với pandas và PostgreSQL xử lý thoải mái, trong khi cụm Spark sẽ tốn tài nguyên hơn nhiều mà không nhanh hơn.
- Tính đúng của dữ liệu được bảo đảm bằng khóa, upsert và giao dịch của PostgreSQL.
- Thiết kế vẫn tách rõ từng tầng: Kafka, kho thô dạng Parquet, ETL theo tệp. Khi khối lượng tăng, có thể thay riêng tầng xử lý mà không phải đổi các tầng khác.

---

## 5. Giao diện

**Cổng điều hành: trang Tổng quan** (ảnh chụp bằng Chrome headless, dữ liệu mô phỏng)

![Cổng điều hành](docs/assets/cong-dieu-hanh-tong-quan.png)

**Power BI: trang Sức khỏe tồn kho** (ảnh chụp từ Power BI Desktop)

![Power BI](docs/assets/power-bi-suc-khoe-ton-kho.png)

---

## 6. Chạy thử

**Cần có:** Docker Desktop (nên dành cho Docker từ 6 GB RAM trở lên) và Python 3.12 (để chạy producer và các script).

```powershell
# 1. Cấu hình (không commit .env lên Git)
Copy-Item .env.example .env

# 2. Môi trường Python
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

# 3. Bật toàn bộ stack (lần đầu sẽ build image)
docker compose --profile demo up -d --build
docker compose --profile demo ps

# 4. Phát đơn mô phỏng vào Kafka
python ingestion/producer.py

# 5. Tắt mà vẫn giữ dữ liệu
docker compose --profile demo stop
```

Trên Windows có thể chạy `start_portal.bat` thay cho bước 3.

> Không dùng `docker compose down -v`: lệnh này xóa volume của Kafka, ZooKeeper và PostgreSQL, tức là xóa hết dữ liệu.
> Không chạy consumer hoặc ETL thủ công khi `pipeline-worker` đang chạy.

| Địa chỉ | Dịch vụ |
|---|---|
| <http://localhost:8060> | Cổng điều hành |
| <http://localhost:8000/docs> | API dự báo (FastAPI) |
| <http://localhost:5000> | MLflow |
| <http://localhost:3000> | Grafana |
| <http://localhost:9090> | Prometheus |
| <http://localhost:9001> | MinIO Console |
| <http://localhost:8050> | Trang demo FlowLab |

Một số lệnh thường dùng:

```powershell
python -m pytest -q                                   # kiểm thử
python scripts/check_continuous_pipeline.py           # kiểm tra end-to-end có nhãn
python scripts/check_replay_determinism.py            # gửi lại cùng dữ liệu, so kết quả
python scripts/check_fault_recovery.py                # thử dừng PostgreSQL / MinIO / worker
python -m warehouse.reporting.mart --full             # làm mới toàn bộ data mart
```

Các bước huấn luyện, đăng ký mô hình và xử lý sự cố: xem [Hướng dẫn vận hành](docs/05-how-to-run/core-pipeline.md) và [Hướng dẫn cổng điều hành](docs/05-how-to-run/cong-dieu-hanh.md).

---

## 7. Cấu trúc thư mục

```text
streaming-mlops-ecommerce/
├── data_simulator/      # Bộ giả lập đơn hàng hai sàn và nhật ký tồn kho
├── ingestion/           # Producer, consumer Kafka -> MinIO và Kafka -> PostgreSQL
├── warehouse/           # Hợp đồng dữ liệu, DDL, ETL, lớp báo cáo bi và mart
├── ml/                  # Đặc trưng, huấn luyện, so sánh, đăng ký mô hình
├── serving/             # API dự báo FastAPI và logic tồn kho
├── monitoring/          # Prometheus, Grafana, Alertmanager, kiểm tra drift
├── portal/              # Cổng điều hành (http://localhost:8060)
├── demo_web/            # Trang demo FlowLab (http://localhost:8050)
├── powerbi/             # Báo cáo Power BI dạng PBIP và đặc tả
├── scripts/             # Worker, dự báo theo lô, backfill, kiểm tra vận hành
├── tests/               # Kiểm thử tự động
├── notebooks/           # Khám phá dữ liệu, phân loại ABC/XYZ
├── docs/                # Thiết kế, hướng dẫn vận hành, nhật ký thay đổi, báo cáo
└── docker-compose.yml
```

Bản đồ chi tiết từng tính năng → tệp → hàm: [docs/ban-do-ma-nguon.md](docs/ban-do-ma-nguon.md).

---

## 8. Giới hạn và hướng phát triển

| Giới hạn hiện tại | Hướng phát triển |
|---|---|
| Dữ liệu là mô phỏng theo cấu trúc bộ mẫu ẩn danh, có cả các lượt thử tải | Nối API thật của sàn qua cổng điều hành (đã có sẵn khung kéo/nhận API) |
| Sai số dự báo còn cao (WAPE khoảng 77%): nhu cầu theo từng SKU thưa và nhiều ngày bằng 0 | Thử các mô hình cho nhu cầu thưa (Croston/SBA/TSB, Hurdle; đã có bản thử offline trong `serving/app/sparse_demand.py`) |
| Huấn luyện, triển khai và kiểm tra drift chạy thủ công | Lập lịch huấn luyện lại khi có drift, vẫn giữ cổng chất lượng |
| Hàng đang về (`incoming_stock`) được thu nhưng chưa đưa vào công thức đặt hàng | Trừ hàng đang về khỏi lượng đề xuất |
| Số tệp trong MinIO và checkpoint tăng theo thời gian (giữ lại để làm bằng chứng) | Gộp tệp nhỏ, đặt vòng đời lưu trữ, rút gọn checkpoint |
| Cổng dịch vụ mở trong mạng nội bộ, mật khẩu mặc định (bản phát triển trên máy cá nhân) | Đặt mật khẩu riêng, chỉ mở cổng cần thiết trước khi triển khai thật |

---

## 9. Tài liệu

| Tài liệu | Nội dung |
|---|---|
| [docs/ban-do-ma-nguon.md](docs/ban-do-ma-nguon.md) | Tính năng nào nằm ở tệp và hàm nào |
| [docs/05-how-to-run/core-pipeline.md](docs/05-how-to-run/core-pipeline.md) | Vận hành pipeline và xử lý sự cố |
| [docs/05-how-to-run/cong-dieu-hanh.md](docs/05-how-to-run/cong-dieu-hanh.md) | Hướng dẫn cổng điều hành |
| [warehouse/README.md](warehouse/README.md) | Schema kho dữ liệu |
| [powerbi/dac-ta-bao-cao-quan-ly.md](powerbi/dac-ta-bao-cao-quan-ly.md) | Đặc tả báo cáo Power BI |
| [docs/04-pipeline-updates/](docs/04-pipeline-updates/) | Nhật ký từng lần thay đổi |
| [docs/07-bao-cao-do-an/](docs/07-bao-cao-do-an/) | Báo cáo đồ án và bằng chứng kiểm chứng |
| [PROJECT_CONTEXT.md](PROJECT_CONTEXT.md) | Công thức, schema và lịch sử dự án |

## Minh bạch sử dụng AI

Đồ án có sử dụng công cụ AI hỗ trợ lập trình (Antigravity, Codex, Claude Code). Commit có AI hỗ trợ được đánh dấu `[AI-assisted]`. Mỗi nhật ký thay đổi trong `docs/` có mục "Minh bạch sử dụng AI", tách phần AI hỗ trợ khỏi phần sinh viên tự thực hiện.
