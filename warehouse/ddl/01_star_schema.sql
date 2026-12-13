-- 01_star_schema.sql
-- Tạo các bảng chính của kho dữ liệu (schema public) theo lược đồ hình sao (star schema).
-- Chạy bằng scripts/init_warehouse.py; chạy lại không xóa dữ liệu (CREATE ... IF NOT EXISTS).
--
-- Lược đồ hình sao: bảng sự kiện (Fact_...) ở giữa ghi từng sự kiện có số đo (bán bao nhiêu, bao nhiêu tiền),
-- các bảng chiều (Dim_...) xung quanh mô tả sự kiện đó (sản phẩm nào, ngày nào, cửa hàng nào...).
-- Bảng sự kiện chỉ giữ khóa số nguyên trỏ tới bảng chiều.
--
-- Nguyên tắc thiết kế:
--   - Fact_Orders chứa đơn hàng của mọi sàn trong cùng một bảng (cột platform cho biết sàn).
--   - Bảng chiều gom thông tin dùng chung: sản phẩm, địa lý, ngày, cửa hàng, thanh toán, vận chuyển.
--   - Doanh thu tính theo buyer_total_amount (số tiền khách thực trả).

-- ========== BẢNG CHIỀU (DIMENSION) ==========

-- Dim_Products: chuẩn hóa SKU từ cả Shopee (item_sku) và TikTok (seller_sku)
CREATE TABLE IF NOT EXISTS Dim_Products (
    product_key     SERIAL PRIMARY KEY,
    sku             VARCHAR(50) UNIQUE NOT NULL,
    product_name    VARCHAR(500),
    category        VARCHAR(100),
    sub_category    VARCHAR(100),
    unit_cost       NUMERIC(14, 2),         -- tên cũ: thực ra lưu GIÁ BÁN gốc (original_price), không phải giá vốn
    weight_kg       NUMERIC(8, 3),          -- trọng lượng sản phẩm
    created_at      TIMESTAMP DEFAULT NOW(),
    updated_at      TIMESTAMP DEFAULT NOW()
);

-- Dim_Shops: gian hàng của doanh nghiệp trên từng sàn
CREATE TABLE IF NOT EXISTS Dim_Shops (
    shop_key        SERIAL PRIMARY KEY,
    shop_id         VARCHAR(50),             -- mã cửa hàng của Shopee; với TikTok là tên cửa hàng (TikTok không gửi mã)
    shop_name       VARCHAR(255) NOT NULL,
    platform        VARCHAR(20) NOT NULL,    -- 'shopee' | 'tiktok'
    connection_id   VARCHAR(50),
    created_at      TIMESTAMP DEFAULT NOW(),
    UNIQUE(shop_id, platform)
);

-- Dim_Geography: chuẩn hóa địa chỉ giao hàng theo tỉnh/thành
CREATE TABLE IF NOT EXISTS Dim_Geography (
    geo_key         SERIAL PRIMARY KEY,
    state           VARCHAR(100) NOT NULL,   -- Tỉnh/TP
    city            VARCHAR(100),
    district        VARCHAR(100),
    country         VARCHAR(10) DEFAULT 'VN',
    region          VARCHAR(50),             -- Bắc/Trung/Nam
    created_at      TIMESTAMP DEFAULT NOW(),
    UNIQUE(state, city, district)
);

-- Dim_Dates: bảng lịch, mỗi ngày một dòng (tạo sẵn 2025-2027, ETL tự thêm ngày ngoài khoảng này)
CREATE TABLE IF NOT EXISTS Dim_Dates (
    date_key        SERIAL PRIMARY KEY,
    full_date       DATE UNIQUE NOT NULL,
    day_of_week     SMALLINT,               -- thứ theo PostgreSQL: 0 = Chủ nhật, 1 = Thứ Hai, ..., 6 = Thứ Bảy
    day_name        VARCHAR(20),
    week_of_year    SMALLINT,
    month           SMALLINT,
    month_name      VARCHAR(20),
    quarter         SMALLINT,
    year            SMALLINT,
    is_weekend      BOOLEAN,
    is_holiday      BOOLEAN DEFAULT FALSE,   -- chưa dùng (sinh viên quyết định không gắn cờ ngày lễ/ngày lương)
    is_mega_sale    BOOLEAN DEFAULT FALSE,   -- ngày đôi: 1/1, 2/2, ..., 12/12
    created_at      TIMESTAMP DEFAULT NOW()
);

-- Dim_Payment: phương thức thanh toán
CREATE TABLE IF NOT EXISTS Dim_Payment (
    payment_key     SERIAL PRIMARY KEY,
    payment_method  VARCHAR(50) UNIQUE NOT NULL,  -- COD, VNPay, MoMo, ...
    is_cod          BOOLEAN DEFAULT FALSE,
    created_at      TIMESTAMP DEFAULT NOW()
);

-- Dim_Carriers: đơn vị vận chuyển
CREATE TABLE IF NOT EXISTS Dim_Carriers (
    carrier_key     SERIAL PRIMARY KEY,
    carrier_name    VARCHAR(100) UNIQUE NOT NULL,  -- SPX Express, J&T, ...
    created_at      TIMESTAMP DEFAULT NOW()
);

-- ========== BẢNG SỰ KIỆN (FACT) ==========

-- Fact_Orders: mỗi dòng là bản mới nhất của một dòng hàng trong một đơn (của mọi sàn)
CREATE TABLE IF NOT EXISTS Fact_Orders (
    order_fact_id       BIGSERIAL PRIMARY KEY,

    -- Khóa trỏ tới các bảng chiều
    product_key         INTEGER REFERENCES Dim_Products(product_key),
    shop_key            INTEGER REFERENCES Dim_Shops(shop_key),
    geo_key             INTEGER REFERENCES Dim_Geography(geo_key),
    date_key            INTEGER REFERENCES Dim_Dates(date_key),
    payment_key         INTEGER REFERENCES Dim_Payment(payment_key),
    carrier_key         INTEGER REFERENCES Dim_Carriers(carrier_key),

    -- Định danh đơn hàng gốc
    order_id            VARCHAR(50) NOT NULL,      -- order_sn (Shopee) | order_id (TikTok)
    source_line_id      VARCHAR(128) NOT NULL,     -- mã dòng hàng trong đơn (nguồn cũ: "sku:<mã SKU>")
    platform            VARCHAR(20) NOT NULL,      -- 'shopee' | 'tiktok'

    -- Trạng thái
    order_status        VARCHAR(30) NOT NULL,
    is_cancelled        BOOLEAN DEFAULT FALSE,
    cancel_reason       VARCHAR(255),

    -- Số lượng và tiền (VND)
    quantity            INTEGER NOT NULL,
    original_price      NUMERIC(14, 2),            -- giá gốc 1 sản phẩm
    discounted_price    NUMERIC(14, 2),            -- giá sau giảm (nếu có)
    subtotal            NUMERIC(14, 2),            -- quantity × original_price
    buyer_total_amount  NUMERIC(14, 2),            -- số tiền thực tế khách trả
    seller_discount     NUMERIC(14, 2) DEFAULT 0,
    platform_discount   NUMERIC(14, 2) DEFAULT 0,  -- shopee_discount | platform_discount
    voucher_total       NUMERIC(14, 2) DEFAULT 0,  -- tổng voucher

    -- Phí sàn (chỉ áp dụng Shopee)
    commission_fee      NUMERIC(14, 2) DEFAULT 0,
    service_fee         NUMERIC(14, 2) DEFAULT 0,
    transaction_fee     NUMERIC(14, 2) DEFAULT 0,

    -- Phí vận chuyển
    shipping_fee        NUMERIC(14, 2) DEFAULT 0,
    original_shipping   NUMERIC(14, 2) DEFAULT 0,

    -- Thuế (chỉ áp dụng TikTok)
    tax_amount          NUMERIC(14, 2) DEFAULT 0,

    -- Các mốc thời gian của đơn (giờ Việt Nam, không ghi múi giờ)
    create_time         TIMESTAMP NOT NULL,
    pay_time            TIMESTAMP,
    shipped_time        TIMESTAMP,
    completed_time      TIMESTAMP,
    cancel_time         TIMESTAMP,

    -- Lúc dòng được ghi / cập nhật lần cuối trong kho (data mart dựa vào cột này để làm mới gia tăng)
    loaded_at           TIMESTAMP DEFAULT NOW(),

    -- Chống trùng: mỗi (mã đơn, sàn, mã dòng) chỉ có một dòng, nên ETL chạy lại nhiều lần vẫn ra cùng kết quả
    CONSTRAINT uq_fact_orders_order_platform_line UNIQUE (order_id, platform, source_line_id)
);

-- Nâng cấp kho đã cài từ phiên bản cũ mà không xóa dữ liệu: thêm cột mã dòng; dòng cũ (mỗi SKU một dòng)
-- nhận mã "sku:<mã SKU>", dòng không tìm được SKU nhận "legacy:<số thứ tự>"; đổi ràng buộc chống trùng sang khóa mới.
ALTER TABLE Fact_Orders ADD COLUMN IF NOT EXISTS source_line_id VARCHAR(128);
ALTER TABLE Fact_Orders ADD COLUMN IF NOT EXISTS source_updated_at TIMESTAMP;
UPDATE Fact_Orders f SET source_line_id = 'sku:' || p.sku
FROM Dim_Products p WHERE f.product_key = p.product_key AND f.source_line_id IS NULL;
UPDATE Fact_Orders SET source_line_id = 'legacy:' || order_fact_id::TEXT WHERE source_line_id IS NULL;
ALTER TABLE Fact_Orders ALTER COLUMN source_line_id SET NOT NULL;
ALTER TABLE Fact_Orders DROP CONSTRAINT IF EXISTS uq_fact_orders_order_platform;
CREATE UNIQUE INDEX IF NOT EXISTS uq_fact_orders_order_platform_line
ON Fact_Orders(order_id, platform, source_line_id);

-- Fact_Inventory_Daily: tồn kho cuối cùng trong ngày của mỗi SKU ở kho trung tâm, nạp từ topic Kafka `inventory.logs`
-- (ingestion/consumer_inventory_to_postgres.py)
CREATE TABLE IF NOT EXISTS Fact_Inventory_Daily (
    inventory_fact_id  BIGSERIAL PRIMARY KEY,
    product_key        INTEGER REFERENCES Dim_Products(product_key),
    shop_key           INTEGER REFERENCES Dim_Shops(shop_key),
    date_key           INTEGER REFERENCES Dim_Dates(date_key),
    stock_on_hand      INTEGER NOT NULL DEFAULT 0,
    safety_stock       INTEGER,
    reorder_point      INTEGER,
    loaded_at          TIMESTAMP DEFAULT NOW()
);

-- Cột bổ sung cho tồn kho: lúc chụp ở nguồn, số ngày chờ hàng, hàng đang về, ngày dự kiến về.
ALTER TABLE Fact_Inventory_Daily ADD COLUMN IF NOT EXISTS snapshot_at TIMESTAMPTZ;
ALTER TABLE Fact_Inventory_Daily ADD COLUMN IF NOT EXISTS lead_time_days INTEGER;   -- số ngày nhà cung cấp giao hàng
ALTER TABLE Fact_Inventory_Daily ADD COLUMN IF NOT EXISTS incoming_stock INTEGER;   -- hàng đã đặt, đang về
ALTER TABLE Fact_Inventory_Daily ADD COLUMN IF NOT EXISTS restock_eta TIMESTAMPTZ;  -- dự kiến hàng về
-- Fact_Forecast_Predictions: các dự báo mà dịch vụ dự báo (serving) đã thật sự phát ra, mỗi dòng là
-- (SKU, ngày được dự báo, phiên bản mô hình). Khi ngày đó qua, đem so với số bán thực tế để đo sai số.
-- Bảng chỉ THÊM: cùng khóa phát hành thì bỏ qua, không ghi đè dự báo đã lưu.
CREATE TABLE IF NOT EXISTS Fact_Forecast_Predictions (
    forecast_id          BIGSERIAL PRIMARY KEY,
    product_key          INTEGER NOT NULL REFERENCES Dim_Products(product_key),
    target_date          DATE NOT NULL,
    predicted_quantity   NUMERIC(14, 3) NOT NULL CHECK (predicted_quantity >= 0),
    model_name           VARCHAR(255) NOT NULL,
    model_version        VARCHAR(100) NOT NULL,
    model_source         VARCHAR(50) NOT NULL,
    history_source       VARCHAR(50) NOT NULL,
    history_end_date     DATE,
    forecast_generated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fact_forecasts_issue UNIQUE (
        product_key, target_date, model_version, history_end_date
    )
);

-- Fact_Historical_Order_Lines: dòng hàng lịch sử nạp từ tệp CSV đã ẩn danh, chỉ dùng cho dự báo nhu cầu.
-- Để bảng riêng vì: mỗi dòng là (SKU x dòng nguồn), mã đơn đã bị ẩn nên không dùng làm khóa đơn được,
-- và không đưa thông tin khách hàng/tài chính không cần thiết vào báo cáo Power BI.
CREATE TABLE IF NOT EXISTS Fact_Historical_Order_Lines (
    historical_line_id BIGSERIAL PRIMARY KEY,
    source_dataset      VARCHAR(80) NOT NULL,
    source_record_id    VARCHAR(80) NOT NULL,
    data_origin         VARCHAR(80) NOT NULL,
    source_order_id     VARCHAR(128),
    platform            VARCHAR(20) NOT NULL,
    sku                 VARCHAR(128) NOT NULL,
    product_name        VARCHAR(500),
    order_status        VARCHAR(40) NOT NULL,
    is_cancelled        BOOLEAN NOT NULL DEFAULT FALSE,
    quantity            INTEGER NOT NULL CHECK (quantity > 0),
    create_time         TIMESTAMP NOT NULL,
    loaded_at           TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_historical_order_line_source UNIQUE (
        source_dataset, platform, source_record_id
    )
);

-- Bổ sung cho kho cũ: nguồn gốc dữ liệu của dự báo (data_origin); dự báo cũ không rõ nguồn gốc mang 'unknown'
-- và không được dùng để chấm độ chính xác. Khóa chống trùng mở rộng thêm tên mô hình và nguồn dữ liệu.
ALTER TABLE Fact_Forecast_Predictions ADD COLUMN IF NOT EXISTS data_origin TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE Fact_Forecast_Predictions ADD COLUMN IF NOT EXISTS lower_bound NUMERIC(14, 3);
ALTER TABLE Fact_Forecast_Predictions ADD COLUMN IF NOT EXISTS upper_bound NUMERIC(14, 3);
ALTER TABLE Fact_Forecast_Predictions ADD COLUMN IF NOT EXISTS source_datasets JSONB NOT NULL DEFAULT '[]'::JSONB;
ALTER TABLE Fact_Forecast_Predictions DROP CONSTRAINT IF EXISTS uq_fact_forecasts_issue;
ALTER TABLE Fact_Forecast_Predictions ADD CONSTRAINT uq_fact_forecasts_issue UNIQUE (
    product_key, target_date, model_name, model_version, history_end_date, data_origin, source_datasets
);

-- Warehouse_Daily_Coverage: danh sách ngày đã được xác nhận là nạp đủ dữ liệu (xem warehouse/etl/coverage.py).
-- Mô hình chỉ học trên các ngày có trong bảng này. Dữ liệu đi qua pipeline dùng source_dataset='';
-- dữ liệu nạp từ tệp CSV xác nhận theo từng tệp (dấu vân tay của tệp).
CREATE TABLE IF NOT EXISTS Warehouse_Daily_Coverage (
    data_origin TEXT NOT NULL,
    source_dataset TEXT NOT NULL DEFAULT '',
    full_date DATE NOT NULL,
    confirmed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (data_origin, source_dataset, full_date)
);

-- Model_Serving_Snapshot: mỗi lượt dự báo theo lô (scripts/run_batch_forecast.py) ghi một dòng. Phải giữ giống hệt
-- khai báo trong 03_event_versions.sql (tệp đó tạo bảng này cho kho đã có dữ liệu từ trước).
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

CREATE INDEX IF NOT EXISTS idx_historical_lines_sku_date
    ON Fact_Historical_Order_Lines(sku, create_time);
CREATE INDEX IF NOT EXISTS idx_historical_lines_origin_date
    ON Fact_Historical_Order_Lines(data_origin, create_time);


-- ========== CHỈ MỤC (giúp truy vấn theo ngày, sản phẩm, sàn... nhanh hơn) ==========

CREATE INDEX IF NOT EXISTS idx_fact_orders_date ON Fact_Orders(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_product ON Fact_Orders(product_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_shop ON Fact_Orders(shop_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_platform ON Fact_Orders(platform);
CREATE INDEX IF NOT EXISTS idx_fact_orders_status ON Fact_Orders(order_status);
CREATE INDEX IF NOT EXISTS idx_fact_orders_create ON Fact_Orders(create_time);
CREATE INDEX IF NOT EXISTS idx_fact_inventory_date ON Fact_Inventory_Daily(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_forecasts_target ON Fact_Forecast_Predictions(product_key, target_date);
CREATE INDEX IF NOT EXISTS idx_fact_forecasts_generated ON Fact_Forecast_Predictions(forecast_generated_at);
-- Mỗi SKU chỉ có 1 dòng tồn kho mỗi ngày (kho trung tâm): consumer tồn kho ghi theo khóa này,
-- ảnh chụp mới nhất trong ngày ghi đè ảnh cũ.
CREATE UNIQUE INDEX IF NOT EXISTS uq_fact_inventory_product_date
    ON Fact_Inventory_Daily(product_key, date_key);


-- ========== DỮ LIỆU BAN ĐẦU: lịch ngày 2025-2027 ==========

INSERT INTO Dim_Dates (full_date, day_of_week, day_name, week_of_year,
                       month, month_name, quarter, year, is_weekend, is_mega_sale)
SELECT
    d::DATE AS full_date,
    EXTRACT(DOW FROM d)::SMALLINT AS day_of_week,
    TO_CHAR(d, 'FMDay') AS day_name,      -- FM: không đệm khoảng trắng ('Monday', không phải 'Monday   ')
    EXTRACT(WEEK FROM d)::SMALLINT AS week_of_year,
    EXTRACT(MONTH FROM d)::SMALLINT AS month,
    TO_CHAR(d, 'FMMonth') AS month_name,
    EXTRACT(QUARTER FROM d)::SMALLINT AS quarter,
    EXTRACT(YEAR FROM d)::SMALLINT AS year,
    EXTRACT(DOW FROM d) IN (0, 6) AS is_weekend,
    -- ngày sale đôi: số ngày bằng số tháng (1/1, 2/2, ..., 12/12)
    (EXTRACT(DAY FROM d) = EXTRACT(MONTH FROM d)) AS is_mega_sale
FROM generate_series('2025-01-01'::DATE, '2027-12-31'::DATE, '1 day') AS d
ON CONFLICT (full_date) DO NOTHING;


-- ========== DỮ LIỆU BAN ĐẦU: các phương thức thanh toán phổ biến ở Việt Nam ==========

INSERT INTO Dim_Payment (payment_method, is_cod) VALUES
    ('COD', TRUE),
    ('Shopee Wallet', FALSE),
    ('VNPay', FALSE),
    ('Credit Card', FALSE),
    ('Debit Card', FALSE),
    ('SPayLater', FALSE),
    ('Bank Transfer', FALSE),
    ('MoMo', FALSE),
    ('ZaloPay', FALSE)
ON CONFLICT (payment_method) DO NOTHING;
