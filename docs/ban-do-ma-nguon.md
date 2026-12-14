# Bản đồ mã nguồn

Tài liệu này giúp người chưa làm dự án tìm nhanh đoạn mã của từng tính năng. Mỗi dòng ghi tệp và tên hàm, bảng hoặc view. Mở tệp rồi tìm theo tên đó (Ctrl+F). Tài liệu không ghi số dòng vì số dòng thay đổi mỗi khi sửa mã.

Mỗi tệp mã đều có phần mô tả ở đầu tệp (docstring hoặc comment), cho biết tệp làm gì, ai gọi và cách chạy. Hướng dẫn vận hành nằm ở [05-how-to-run/core-pipeline.md](05-how-to-run/core-pipeline.md). Công thức và lịch sử thay đổi nằm ở [../PROJECT_CONTEXT.md](../PROJECT_CONTEXT.md) và [04-pipeline-updates/](04-pipeline-updates/).

## 1. Đường đi của một đơn hàng

```
Bộ mô phỏng            data_simulator/data_simulator.py   ECommerceSimulator
   |  sinh đơn Shopee/TikTok và ảnh chụp tồn kho
Producer               ingestion/producer.py              run_producer, send_event
   |  gửi lên Kafka: topic ecom.orders.raw (đơn), inventory.logs (tồn kho)
Consumer đơn hàng      ingestion/consumer_to_minio.py     main, flush_batch_to_minio
   |  gom 500 bản tin hoặc 10 giây -> một tệp Parquet trong MinIO raw/orders/ (kho thô, tầng Bronze)
Consumer tồn kho       ingestion/consumer_inventory_to_postgres.py   upsert_inventory
   |  ghi thẳng vào bảng Fact_Inventory_Daily
Pipeline worker        scripts/run_pipeline_worker.py     run_cycle (mỗi 30 giây, tối đa 100 tệp)
   |  gọi ETL cho các tệp mới
ETL                    warehouse/etl/pipeline.py          run_etl_pipeline
   |  extract -> transform -> kiểm định/hợp đồng -> xung đột mã đơn -> khử trùng -> cách ly -> load
Kho dữ liệu            PostgreSQL schema public (tầng Silver)   Fact_Orders, Dim_*
   |
View quyết định        warehouse/reporting/bi_schema.sql  schema bi
   |
Data mart              warehouse/reporting/mart_refresh.sql   mart.refresh() -> schema mart (tầng Gold)
   |
Power BI + cổng điều hành   powerbi/BaoCaoQuanLy/, portal/
```

Nhánh học máy đọc từ kho: `ml/features` -> `ml/training` -> MLflow Registry -> `serving/app` (API dự báo) <- `scripts/run_batch_forecast.py` (dự báo 14 ngày theo lô). Các bước huấn luyện, đăng ký mô hình, kiểm tra drift và huấn luyện lại đều do người vận hành chạy, không tự chạy theo lịch.

## 2. Tìm theo tính năng

### 2.1. Sinh dữ liệu mô phỏng

| Muốn tìm | Tệp | Hàm / lớp |
|---|---|---|
| Sinh đơn Shopee, TikTok, tồn kho | [data_simulator/data_simulator.py](../data_simulator/data_simulator.py) | `ECommerceSimulator`, `ShopeeOrderEvent`, `TikTokOrderEvent`, `InventoryMovementEvent` |
| Hệ số nhu cầu theo thứ, giờ, ngày sale, ngày lương | [data_simulator/data_simulator.py](../data_simulator/data_simulator.py) | docstring đầu tệp, `ECommerceSimulator` |
| Hồ sơ nhu cầu từng SKU | [data_simulator/demand.py](../data_simulator/demand.py) | `DemandProfile`, `ProductDemandModel`, `expected_multiplier` |
| Sinh lịch sử nhiều ngày | [data_simulator/history.py](../data_simulator/history.py), [scripts/simulate_historical_data.py](../scripts/simulate_historical_data.py) | `iter_historical_days` |
| Bù ngày thiếu dữ liệu (đơn `SIM26GAP-`) | [scripts/fill_missing_days.py](../scripts/fill_missing_days.py) | `missing_days`, `build`, `publish` |
| Phát tải cao điểm cố định (ví dụ 12 sự kiện/giây) | [scripts/peak_load_producer.py](../scripts/peak_load_producer.py) | |

### 2.2. Thu nhận qua Kafka và kho thô MinIO

| Muốn tìm | Tệp | Hàm |
|---|---|---|
| Gửi sự kiện lên Kafka, mã lượt `R<HHMMSS>` | [ingestion/producer.py](../ingestion/producer.py) | `build_producer`, `send_event`, `send_inventory_snapshot`, `run_producer` |
| Ghi tệp Parquet vào MinIO, phân vùng theo ngày giờ Việt Nam | [ingestion/consumer_to_minio.py](../ingestion/consumer_to_minio.py) | `flush_batch_to_minio`, `main` |
| Chỉ commit offset Kafka sau khi ghi thành công (at-least-once) | [ingestion/consumer_to_minio.py](../ingestion/consumer_to_minio.py), [ingestion/consumer_inventory_to_postgres.py](../ingestion/consumer_inventory_to_postgres.py) | `main`, `flush_inventory_batch` |
| Ghi tồn kho, ảnh chụp cũ không ghi đè ảnh mới | [ingestion/consumer_inventory_to_postgres.py](../ingestion/consumer_inventory_to_postgres.py) | `prepare_snapshots`, `upsert_inventory` |
| Luồng NiFi (ngoài phạm vi nghiệm thu) | [ingestion/nifi/deploy_ecommerce_flow.py](../ingestion/nifi/deploy_ecommerce_flow.py), [docker-compose.nifi.yml](../docker-compose.nifi.yml) | |

### 2.3. ETL: kho thô -> kho dữ liệu

| Bước | Tệp | Hàm |
|---|---|---|
| Điều phối cả lượt ETL, ghi lineage và đối soát | [warehouse/etl/pipeline.py](../warehouse/etl/pipeline.py) | `run_etl_pipeline` |
| Liệt kê và đọc tệp Parquet trong MinIO | [warehouse/etl/extract.py](../warehouse/etl/extract.py) | `list_parquet_files`, `read_parquet_from_minio`, `extract_orders` |
| Hợp nhất schema Shopee/TikTok, làm sạch, mã dòng | [warehouse/etl/transform.py](../warehouse/etl/transform.py) | `unify_schema`, `clean_data`, `source_line_key`, `deduplicate_lines` |
| Hợp đồng dữ liệu `orders-v1` (đổi schema phá vỡ thì cách ly) | [warehouse/etl/contracts.py](../warehouse/etl/contracts.py), [warehouse/contracts/orders-v1.json](../warehouse/contracts/orders-v1.json) | `check_order_contract` |
| Kiểm định giá trị (giá âm, thời gian ngược...) | [warehouse/etl/data_validation.py](../warehouse/etl/data_validation.py) | `DataValidator`, `ValidationReport` |
| Xung đột mã đơn (`ORDER_IDENTITY_CONFLICT`) | [warehouse/etl/identity.py](../warehouse/etl/identity.py) | `split_identity_conflicts` |
| Ghi bản ghi lỗi vào MinIO `quarantine/` kèm lý do | [warehouse/etl/quarantine.py](../warehouse/etl/quarantine.py) | `persist_quarantine` |
| Ghi vào kho (upsert theo khóa dòng, bản mới hơn mới được ghi) | [warehouse/etl/load.py](../warehouse/etl/load.py) | `load`, `load_fact_orders`, `upsert_dim_*` |
| Độ trễ, bất thường khối lượng, đối soát số dòng | [warehouse/etl/observability.py](../warehouse/etl/observability.py) | `latency_summary`, `batch_volume`, `object_accounting` |
| Khóa để ETL, backfill và migration không chạy cùng lúc | [warehouse/etl/coordination.py](../warehouse/etl/coordination.py) | `pipeline_lock` |
| Tự xác nhận ngày đủ dữ liệu (4 điều kiện) | [warehouse/etl/coverage.py](../warehouse/etl/coverage.py) | `confirm_completed_days`, `volume_plausible`, `kafka_lag` |

### 2.4. Pipeline worker (chạy liên tục)

| Muốn tìm | Tệp | Hàm |
|---|---|---|
| Vòng lặp chính: consumer, ETL, checkpoint, nhịp tim | [scripts/run_pipeline_worker.py](../scripts/run_pipeline_worker.py) | `main`, `run_cycle`, `check_consumers`, `write_state` |
| Xác nhận ngày và làm mới data mart sau mỗi chu kỳ | [scripts/run_pipeline_worker.py](../scripts/run_pipeline_worker.py) | `maybe_confirm_coverage`, `maybe_refresh_mart` |
| Cấu hình chu kỳ (`PIPELINE_POLL_SECONDS`, `PIPELINE_OBJECT_BATCH_SIZE`) | [docker-compose.yml](../docker-compose.yml) | service `pipeline-worker` |

### 2.5. Cấu trúc kho, view bi và data mart

| Muốn tìm | Tệp | Bảng / view / hàm |
|---|---|---|
| Bảng kho chính (lược đồ hình sao) | [warehouse/ddl/01_star_schema.sql](../warehouse/ddl/01_star_schema.sql) | `Fact_Orders`, `Fact_Inventory_Daily`, `Fact_Forecast_Predictions`, `Dim_*`, `Warehouse_Daily_Coverage` |
| Phiên bản sự kiện nguồn | [warehouse/ddl/03_event_versions.sql](../warehouse/ddl/03_event_versions.sql) | `source_updated_at`, `Model_Serving_Snapshot` |
| Ràng buộc toàn vẹn | [warehouse/ddl/04_integrity_constraints.sql](../warehouse/ddl/04_integrity_constraints.sql) | |
| Cơ sở dữ liệu riêng cho MLflow | [warehouse/ddl/00_create_mlflow_db.sql](../warehouse/ddl/00_create_mlflow_db.sql) | |
| Khởi tạo kho (không xóa dữ liệu) | [scripts/init_warehouse.py](../scripts/init_warehouse.py) | `init_warehouse` |
| View quyết định (schema bi) | [warehouse/reporting/bi_schema.sql](../warehouse/reporting/bi_schema.sql) | `bi.fact_order_line`, `bi.inventory_latest`, `bi.forecast_daily`, `bi.data_freshness` |
| Công thức đề xuất đặt hàng (tồn an toàn, điểm đặt hàng) | [warehouse/reporting/bi_schema.sql](../warehouse/reporting/bi_schema.sql) | `bi.replenishment_recommendation` |
| Bảng data mart (schema mart) | [warehouse/ddl/05_mart_star_schema.sql](../warehouse/ddl/05_mart_star_schema.sql) | `mart.dim_*`, `mart.fact_sales_line`, `mart.fact_sales_order`, `mart.fact_inventory_daily`, `mart.fact_demand_forecast`, `mart.fact_replenishment_daily` |
| Làm mới data mart (gia tăng / đầy đủ) | [warehouse/reporting/mart_refresh.sql](../warehouse/reporting/mart_refresh.sql), [warehouse/reporting/mart.py](../warehouse/reporting/mart.py) | `mart.refresh(p_full)`, `refresh_mart` |
| Cài schema bi và mart | [warehouse/reporting/install.py](../warehouse/reporting/install.py) | `install_bi_schema` |
| View cũ cho bản Power BI đầu tiên (bi vẫn dùng) | [powerbi/views_for_powerbi.sql](../powerbi/views_for_powerbi.sql) | `vw_powerbi_*` |

### 2.6. Học máy: đặc trưng, huấn luyện, đăng ký

| Muốn tìm | Tệp | Hàm |
|---|---|---|
| Dựng feature store từ kho | [ml/features/feature_pipeline.py](../ml/features/feature_pipeline.py) | `build_feature_store`, `load_orders_data`, `save_feature_spec` |
| Đặc trưng chuỗi thời gian (lag, trung bình trượt, EMA) | [ml/features/time_series_features.py](../ml/features/time_series_features.py) | `TimeSeriesFeatureExtractor`, `aggregate_daily`, `extract_features`, `walk_forward_split` |
| Phân nhóm ABC/XYZ | [ml/features/abc_xyz.py](../ml/features/abc_xyz.py) | `ABCXYZClassifier` |
| Các baseline Naive, Seasonal Naive, Trung bình trượt | [serving/app/baseline_models.py](../serving/app/baseline_models.py) | `NaiveModel`, `SeasonalNaiveModel`, `MovingAverageModel` |
| Huấn luyện và đánh giá walk-forward, ghi MLflow | [ml/training/train_baseline.py](../ml/training/train_baseline.py) | `run_training_pipeline`, `evaluate_walk_forward`, `get_ml_model` |
| Đánh giá nhiều ngày theo kiểu đệ quy như serving | [ml/training/recursive_evaluation.py](../ml/training/recursive_evaluation.py) | `forecast_fold_recursively` |
| WAPE, bias, MAE, RMSE | [ml/training/metrics.py](../ml/training/metrics.py) | `weighted_absolute_percentage_error`, `forecast_bias`, `aggregate_fold_metrics` |
| Chặn huấn luyện khi thiếu ngày lịch sử | [ml/training/data_readiness.py](../ml/training/data_readiness.py) | `assess_order_history`, `publish_training_status` |
| So sánh các mô hình | [ml/training/compare_models.py](../ml/training/compare_models.py) | `run_model_comparison` |
| Đăng ký mô hình vào Registry, ghi manifest | [ml/training/register_model.py](../ml/training/register_model.py) | `find_best_run`, `register_champion_model` |
| Cấu hình MLflow | [ml/mlflow/setup_tracking.py](../ml/mlflow/setup_tracking.py) | `configure_mlflow` |
| Ứng viên cho SKU bán thưa (SBA, TSB, Hurdle; chưa dùng khi phục vụ) | [serving/app/sparse_demand.py](../serving/app/sparse_demand.py) | `statistical_forecast`, `SparseDemandRegressor` |

### 2.7. Dịch vụ dự báo (FastAPI, cổng 8000)

| Muốn tìm | Tệp | Hàm |
|---|---|---|
| Các endpoint `/predict/demand`, `/predict/batch`, `/inventory/reorder-alert`, `/model/reload`, `/model/metadata`, `/health`, `/ready`, `/metrics` | [serving/app/main.py](../serving/app/main.py) | `predict_demand`, `predict_batch`, `get_reorder_alerts`, `reload_model`, `readiness_check`, `get_metrics` |
| Nạp mô hình từ Registry hoặc tệp cục bộ, thử lại nền | [serving/app/model_loader.py](../serving/app/model_loader.py) | `ModelManager.load_model`, `retry_if_due`, `forecast` |
| Dựng đặc trưng một ngày, khớp với lúc huấn luyện | [serving/app/features.py](../serving/app/features.py) | `build_feature_row`, `to_model_input` |
| Đọc lịch sử nhu cầu và tồn kho từ kho, lưu dự báo đã phát | [serving/app/data_access.py](../serving/app/data_access.py) | `WarehouseRepository.get_daily_history`, `get_latest_stock`, `record_served_forecasts` |
| Cảnh báo đặt hàng (SS, ROP) trong API | [serving/app/inventory_service.py](../serving/app/inventory_service.py) | `InventoryService.calculate_policy`, `evaluate_sku` |
| Hình dạng dữ liệu vào/ra của API | [serving/app/schemas.py](../serving/app/schemas.py) | |
| Đọc trạng thái pipeline cho API | [serving/app/pipeline_status.py](../serving/app/pipeline_status.py) | `read_pipeline_status` |
| Dự báo 14 ngày theo lô, ghi `Model_Serving_Snapshot` | [scripts/run_batch_forecast.py](../scripts/run_batch_forecast.py) | `run_once`, `active_skus` |

### 2.8. Giám sát, drift, huấn luyện lại

| Muốn tìm | Tệp |
|---|---|
| Prometheus đọc chỉ số từ đâu | [monitoring/prometheus/prometheus.yml](../monitoring/prometheus/prometheus.yml) |
| Luật cảnh báo (dịch vụ dừng, tồn đọng, mẻ chậm...) | [monitoring/prometheus/alert_rules.yml](../monitoring/prometheus/alert_rules.yml) |
| Alertmanager và bộ nhận cảnh báo nội bộ | [monitoring/alertmanager/alertmanager.yml](../monitoring/alertmanager/alertmanager.yml), [scripts/local_alert_receiver.py](../scripts/local_alert_receiver.py) |
| Dashboard Grafana | [monitoring/grafana/provisioning/dashboards/ecommerce_mlops_dashboard.json](../monitoring/grafana/provisioning/dashboards/ecommerce_mlops_dashboard.json) |
| Phát hiện drift (KS-test, PSI; ngưỡng 30% đặc trưng) | [monitoring/evidently/drift_detector.py](../monitoring/evidently/drift_detector.py): `DriftDetector.detect_drift`, `run_drift_pipeline` |
| Huấn luyện lại khi có drift (chạy thủ công) | [monitoring/evidently/trigger_retraining.py](../monitoring/evidently/trigger_retraining.py): `ClosedLoopRetrainer.evaluate_and_trigger` |
| Kiểm thử luật cảnh báo bằng promtool | [scripts/check_pipeline_alert_rules.py](../scripts/check_pipeline_alert_rules.py) |

### 2.9. Cổng điều hành (service portal, http://localhost:8060)

Phần máy chủ (Python, FastAPI) nằm ở [portal/](../portal/), phần giao diện (JS thuần) nằm ở [portal/static/js/](../portal/static/js/). Hướng dẫn: [05-how-to-run/cong-dieu-hanh.md](05-how-to-run/cong-dieu-hanh.md).

| Trang | Giao diện | Máy chủ |
|---|---|---|
| Khung trang, menu, điều hướng | [main.js](../portal/static/js/main.js), [core.js](../portal/static/js/core.js), [charts.js](../portal/static/js/charts.js) | [app.py](../portal/app.py): `guard`, `session` |
| Tổng quan (doanh thu đổi vì đâu, việc cần chú ý) | [page-overview.js](../portal/static/js/page-overview.js), [period.js](../portal/static/js/period.js) | [reporting.py](../portal/reporting.py): `overview`; [insights.py](../portal/insights.py): `drivers`, `attention` |
| Sản phẩm | [page-product.js](../portal/static/js/page-product.js), [page-catalog.js](../portal/static/js/page-catalog.js), [picker.js](../portal/static/js/picker.js) | [reporting.py](../portal/reporting.py): `product`, `catalog`, `products` |
| Đặt hàng, phiếu đặt hàng CSV (danh sách bên trái, khung giải thích từng bước bên phải: điểm đặt hàng, số lượng đề xuất) | [page-business.js](../portal/static/js/page-business.js) | [reporting.py](../portal/reporting.py): `replenishment` (kèm các thành phần công thức); [app.py](../portal/app.py): `purchase_order` |
| Power BI | [page-powerbi.js](../portal/static/js/page-powerbi.js) | [app.py](../portal/app.py): `business` |
| Luồng dữ liệu, bộ phát mô phỏng | [page-flow.js](../portal/static/js/page-flow.js) | [flow.py](../portal/flow.py): `FlowSampler`, `kafka_offsets`, `worker_state`; [connectors.py](../portal/connectors.py): `Simulator` |
| Nạp dữ liệu (tệp, API, hệ thống ngoài đẩy vào) | [page-ingest.js](../portal/static/js/page-ingest.js) | [ingest.py](../portal/ingest.py): `parse_file`, `dry_run`, `Batches`; [connectors.py](../portal/connectors.py): `Connectors`; [app.py](../portal/app.py): `push` |
| Giám sát | [page-monitor.js](../portal/static/js/page-monitor.js) | [monitoring.py](../portal/monitoring.py): `panels`, `dashboard`, `alerts`, `services` |
| Mô hình AI (phiên bản, triển khai, huấn luyện thử, drift) | [page-models.js](../portal/static/js/page-models.js) | [models.py](../portal/models.py): `overview` (kèm sai số theo tầm dự báo), `serving_training` (lượt huấn luyện tạo ra mô hình đang phục vụ), `drift_summary`/`drift_daily` (số đơn theo ngày của hai cửa sổ drift), `assess`, `deploy`; [jobs.py](../portal/jobs.py): `Jobs` |
| Tìm nhanh (Ctrl+K) | [finder.js](../portal/static/js/finder.js) | |

Lưu ý: `deploy` trong [portal/models.py](../portal/models.py) đổi mô hình đang phục vụ. Huấn luyện thử và kiểm tra drift chạy trong thư mục tạm, không ghi đè tệp của mô hình đang phục vụ.

### 2.10. Trang demo FlowLab (service demo-web, http://localhost:8050)

| Muốn tìm | Tệp |
|---|---|
| Máy chủ, phát đợt dữ liệu có nhãn `WEB...` | [scripts/demo_web_server.py](../scripts/demo_web_server.py) |
| Giao diện | [demo_web/app.js](../demo_web/app.js), [demo_web/index.html](../demo_web/index.html) |
| Kiểm chứng độc lập một kịch bản | [scripts/verify_demo_scenarios.py](../scripts/verify_demo_scenarios.py) |

### 2.11. Power BI

| Muốn tìm | Tệp |
|---|---|
| Báo cáo PBIP 6 trang | [powerbi/BaoCaoQuanLy/](../powerbi/BaoCaoQuanLy/) |
| Đặc tả báo cáo | [powerbi/dac-ta-bao-cao-quan-ly.md](../powerbi/dac-ta-bao-cao-quan-ly.md) |
| Sinh lại PBIP (ghi đè giao diện đã chỉnh tay, phải hỏi trước) | [scripts/build_powerbi_project.py](../scripts/build_powerbi_project.py) |
| Kiểm tra trước khi Refresh, đối chiếu số với SQL | [scripts/check_powerbi_refresh_readiness.py](../scripts/check_powerbi_refresh_readiness.py), [scripts/check_powerbi_kpi_values.py](../scripts/check_powerbi_kpi_values.py) |
| Xuất CSV sao lưu | [powerbi/export_powerbi_dataset.py](../powerbi/export_powerbi_dataset.py) |

### 2.12. Vận hành và kiểm tra hệ thống

| Việc | Script |
|---|---|
| Kiểm tra từ đầu đến cuối với dữ liệu có nhãn | [scripts/check_continuous_pipeline.py](../scripts/check_continuous_pipeline.py) |
| Gửi cùng dữ liệu hai lần, so kết quả | [scripts/check_replay_determinism.py](../scripts/check_replay_determinism.py) |
| Thử ngừng PostgreSQL, MinIO, worker | [scripts/check_fault_recovery.py](../scripts/check_fault_recovery.py) |
| Đối soát kho thô với kho | [scripts/check_etl_warehouse_readonly.py](../scripts/check_etl_warehouse_readonly.py) |
| Chạy bền (CPU/RAM, lag, độ trễ) và vẽ báo cáo | [scripts/check_streaming_soak.py](../scripts/check_streaming_soak.py), [scripts/render_soak_report.py](../scripts/render_soak_report.py) |
| Chạy lại ETL cho một khoảng ngày | [scripts/backfill_pipeline.py](../scripts/backfill_pipeline.py) |
| Xác nhận thủ công một ngày | [scripts/confirm_daily_coverage.py](../scripts/confirm_daily_coverage.py) |
| Sao lưu kho | [scripts/backup_warehouse.py](../scripts/backup_warehouse.py) |
| Khôi phục đơn bị gộp do trùng mã | [scripts/repair_collided_order_ids.py](../scripts/repair_collided_order_ids.py) |
| Migration sửa dữ liệu cửa hàng | [scripts/migrate_consolidate_shops.py](../scripts/migrate_consolidate_shops.py), [scripts/migrate_repair_tiktok_shops.py](../scripts/migrate_repair_tiktok_shops.py) |
| Chụp ảnh giao diện các dịch vụ | [scripts/capture_service_screenshots.py](../scripts/capture_service_screenshots.py) |
| Nạp lịch sử CSV đã ẩn danh | [scripts/import_public_historical_orders.py](../scripts/import_public_historical_orders.py) |

Các script còn lại trong [scripts/](../scripts/) phục vụ thí nghiệm, vẽ sơ đồ hoặc cập nhật bản báo cáo cũ; tên và docstring đầu tệp cho biết mục đích.

## 3. Service Docker và mã chạy bên trong

Khai báo ở [docker-compose.yml](../docker-compose.yml). Bật toàn bộ: `docker compose --profile demo up -d`.

| Service | Cổng | Chạy mã nào |
|---|---|---|
| zookeeper, kafka, kafka-init | 29092 | Kafka; `kafka-init` tạo topic |
| minio, minio-init | 9000, 9001 | Kho thô; `minio-init` tạo bucket |
| postgres | 5432 | Kho dữ liệu, cơ sở dữ liệu MLflow |
| mlflow | 5000 | [ml/mlflow/Dockerfile](../ml/mlflow/Dockerfile) |
| fastapi | 8000 | [serving/app/main.py](../serving/app/main.py) (mã được chép vào image, sửa xong phải build lại) |
| trainer (profile trainer) | | Chạy một lần các script trong `ml/` |
| pipeline-worker | | [scripts/run_pipeline_worker.py](../scripts/run_pipeline_worker.py) và hai consumer |
| batch-forecaster | | [scripts/run_batch_forecast.py](../scripts/run_batch_forecast.py) |
| csv-backup (profile backup) | | [powerbi/export_powerbi_dataset.py](../powerbi/export_powerbi_dataset.py) |
| portal (profile demo) | 8060 | [portal/app.py](../portal/app.py) |
| demo-web (profile demo) | 8050 | [scripts/demo_web_server.py](../scripts/demo_web_server.py) |
| prometheus, alertmanager, alert-receiver, grafana | 9090, 9093, 9094, 3000 | [monitoring/](../monitoring/), [scripts/local_alert_receiver.py](../scripts/local_alert_receiver.py) |

Service nào mount mã nguồn (pipeline-worker, batch-forecaster, portal, demo-web) thì sửa tệp Python xong chỉ cần restart service đó. Tệp trong `portal/static/` có hiệu lực ngay khi tải lại trang.

## 4. Tệp trạng thái hay cần xem

| Tệp | Ai ghi | Nội dung |
|---|---|---|
| `data/pipeline/status.json` | pipeline-worker | Nhịp tim, số tệp chờ, độ trễ p95 |
| `data/pipeline/checkpoint.json` | pipeline-worker | Danh sách tệp MinIO đã nạp xong |
| `data/pipeline/runs/` | ETL | Lineage và đối soát từng lượt chạy |
| `data/model_manifest.json` | `register_model.py`, cổng điều hành | Phiên bản mô hình đang phục vụ |
| `data/feature_spec.json` | `feature_pipeline.py` | Thứ tự cột đặc trưng, bảng mã hóa |
| `data/training_status.json` | `data_readiness.py` | Kết quả kiểm tra đủ dữ liệu huấn luyện của lượt chạy bằng dòng lệnh gần nhất (lượt chạy từ cổng không ghi vào đây) |
| `data/monitoring_reports/drift_summary.json` | `drift_detector.py` | Kết quả drift gần nhất |
| `data/portal/` | cổng điều hành | Lô nạp, tác vụ, nhật ký triển khai `model_audit.jsonl`, khóa API (không commit) |

## 5. Kiểm thử

Chạy: `python -m pytest -q --tb=short` (cấu hình ở [pytest.ini](../pytest.ini), chỉ tìm test trong `tests/`).

| Phần được kiểm | Tệp test |
|---|---|
| Bộ mô phỏng | `test_data_simulator.py`, `test_historical_demand.py`, `test_fill_missing_days.py` |
| Thu nhận Kafka/MinIO | `test_ingestion.py`, `test_runtime_integrity_fixes.py` |
| ETL, hợp đồng, cách ly, xung đột mã đơn | `test_etl.py`, `test_order_line_integrity.py`, `test_pipeline_integrity.py`, `test_core_operations.py` |
| Worker, backfill, xác nhận ngày, cảnh báo | `test_pipeline_completion.py`, `test_coverage.py` |
| Kho và data mart (PostgreSQL thật, bật bằng biến môi trường) | `test_mart.py`, `test_warehouse_schema_v2.py`, `test_pipeline_completion_postgres.py`, `test_powerbi_sql_metrics.py` |
| Học máy | `test_features.py`, `test_ml_pipeline.py`, `test_data_readiness.py`, `test_baseline_metric_remediation.py`, `test_sparse_demand.py`, `test_deep_learning.py` |
| Dịch vụ dự báo | `test_serving.py`, `test_serving_realdata.py`, `test_model_recovery.py` |
| Giám sát, drift | `test_monitoring.py` |
| Power BI | `test_powerbi_import.py` |
| Cổng điều hành, demo-web | `test_portal.py`, `test_demo_web.py` |
| Tải | `test_load_test.py` |

Biến môi trường bật test PostgreSQL thật: `RUN_PIPELINE_COMPLETION_PG=1`, `RUN_MART_TESTS=1`, `RUN_WAREHOUSE_SCHEMA_TESTS=1`, `RUN_POWERBI_SQL_TESTS=1`. Các test này chạy trong giao dịch và hoàn tác, không để lại dữ liệu.

## 6. Thư mục không phải mã chạy

| Thư mục | Nội dung |
|---|---|
| [docs/](./) | Tài liệu thiết kế, nhật ký thay đổi (`04-pipeline-updates/`), hướng dẫn chạy (`05-how-to-run/`), báo cáo đồ án (`07-bao-cao-do-an/`) |
| [docs/assets/](assets/) | Sơ đồ kiến trúc và ảnh giao diện dùng trong README; sơ đồ dựng lại bằng `build_diagram.js` |
| `output/` | Kết quả và bằng chứng do script sinh ra (ảnh, số đo) |
| `notebooks/` | Notebook khám phá dữ liệu |
| `tmp/`, `Tai_lieu_chat_DATN_2026-11-08/` | Bản sao tài liệu cũ, không phải mã đang dùng (có test trùng tên, nên pytest chỉ tìm trong `tests/`) |
