-- 03_event_versions.sql: bổ sung cột/bảng cho kho đã cài từ trước (chỉ THÊM, không sửa hay xóa dữ liệu cũ).
-- Chạy lại nhiều lần vẫn an toàn nhờ IF NOT EXISTS. Được scripts/apply_event_version_migration.py áp dụng
-- mỗi khi pipeline-worker khởi động.
-- source_updated_at: lúc đơn được cập nhật ở nguồn, dùng để bản tin mới hơn thắng bản tin cũ.
-- snapshot_at: lúc chụp tồn kho ở nguồn, dùng để ảnh chụp cũ đến muộn không ghi đè ảnh mới.
ALTER TABLE Fact_Orders ADD COLUMN IF NOT EXISTS source_updated_at TIMESTAMP;
ALTER TABLE Fact_Inventory_Daily ADD COLUMN IF NOT EXISTS snapshot_at TIMESTAMPTZ;
-- Thông tin cho đề xuất đặt hàng (thêm 16/11/2026): số ngày chờ hàng, hàng đang về và ngày dự kiến về.
-- Bản tin tồn kho vốn đã có các trường này nhưng trước đây bị bỏ qua.
-- Ảnh chụp cũ mang giá trị NULL nghĩa là chưa biết, không được hiểu là 0.
ALTER TABLE Fact_Inventory_Daily ADD COLUMN IF NOT EXISTS lead_time_days INTEGER;
ALTER TABLE Fact_Inventory_Daily ADD COLUMN IF NOT EXISTS incoming_stock INTEGER;
ALTER TABLE Fact_Inventory_Daily ADD COLUMN IF NOT EXISTS restock_eta TIMESTAMPTZ;
-- Cận dưới / cận trên của dự báo (dự báo ± 1,96 lần độ lệch chuẩn, do serving tính); dự báo cũ để NULL.
ALTER TABLE Fact_Forecast_Predictions ADD COLUMN IF NOT EXISTS lower_bound NUMERIC(14, 3);
ALTER TABLE Fact_Forecast_Predictions ADD COLUMN IF NOT EXISTS upper_bound NUMERIC(14, 3);
-- Mỗi lượt dự báo theo lô ghi một dòng: mô hình đang phục vụ (tên, phiên bản, thuật toán), độ chính xác khi
-- kiểm tra lại trên quá khứ (WAPE, bias, MAE, RMSE lấy từ MLflow) và số SKU dự báo được bằng mô hình / bằng quy tắc / lỗi.
CREATE TABLE IF NOT EXISTS Model_Serving_Snapshot (
    snapshot_id          BIGSERIAL PRIMARY KEY,
    snapshot_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    model_registry_name  TEXT NOT NULL,
    model_version        TEXT NOT NULL,
    model_stage          TEXT,
    algorithm            TEXT,
    training_data_origin TEXT,
    run_id               TEXT,
    evaluation_protocol  TEXT,
    cv_wape              NUMERIC(10, 3),
    cv_bias              NUMERIC(10, 3),
    cv_mae               NUMERIC(14, 3),
    cv_rmse              NUMERIC(14, 3),
    cv_scored_rows       INTEGER,
    history_end          DATE,
    forecast_from        DATE,
    forecast_to          DATE,
    skus_requested       INTEGER,
    skus_model           INTEGER,
    skus_heuristic       INTEGER,
    skus_failed          INTEGER
);
