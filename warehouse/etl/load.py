"""Bước 3 của ETL (Load): ghi đơn hàng đã kiểm định vào kho dữ liệu PostgreSQL (lược đồ hình sao).

Kho tổ chức theo "lược đồ hình sao": bảng sự kiện Fact_Orders ở giữa (mỗi dòng là một dòng hàng
trong một đơn), xung quanh là các bảng chiều mô tả: sản phẩm (Dim_Products), cửa hàng (Dim_Shops),
địa lý (Dim_Geography), ngày (Dim_Dates), thanh toán (Dim_Payment), đơn vị vận chuyển (Dim_Carriers).
Fact_Orders chỉ lưu "khóa" (số nguyên) trỏ tới các bảng chiều.

Quy trình:
  1. Thêm mới / cập nhật các bảng chiều, rồi lấy bảng tra từ giá trị sang khóa (ví dụ SKU -> product_key).
  2. Đổi mỗi dòng đơn sang các khóa đó.
  3. Ghi vào Fact_Orders theo kiểu "upsert": dòng mới thì chèn, dòng đã có (cùng mã đơn, sàn, mã dòng)
     thì cập nhật, nhưng chỉ khi bản tin mới hơn bản đang lưu. Nhờ vậy gửi lại cùng dữ liệu
     nhiều lần vẫn cho đúng một kết quả.
"""

import logging
import os
from datetime import datetime, timezone

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

# ─── Cấu hình kết nối PostgreSQL (đọc từ .env; mặc định khớp docker-compose.yml) ───
PG_USER = os.getenv("POSTGRES_USER", "ecom")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "ecom_password")
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "ecom_warehouse")

DATABASE_URL = f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

logger = logging.getLogger("etl.load")


def get_engine():
    """Tạo đối tượng kết nối (engine) tới kho dữ liệu PostgreSQL."""
    return create_engine(DATABASE_URL)


def _clean_val(val, default=None):
    """Đổi giá trị rỗng kiểu pandas (NaN, None, chuỗi "nan") thành `default`; giá trị khác giữ nguyên."""
    if val is None or pd.isna(val) or str(val).lower() == "nan":
        return default
    return val


def _clean_ts(val):
    """Đổi giá trị thời gian kiểu pandas thành datetime của Python; rỗng hoặc không đọc được thì trả về None."""
    if val is None or pd.isna(val) or str(val).lower() == "nan":
        return None
    if isinstance(val, (datetime, pd.Timestamp)):
        return val.to_pydatetime() if hasattr(val, "to_pydatetime") else val
    try:
        ts = pd.to_datetime(val)
        return None if pd.isna(ts) else ts.to_pydatetime()
    except Exception:
        return None

def _first_known(df: pd.DataFrame, keys: list, columns: list) -> pd.DataFrame:
    """Gom bảng về một dòng cho mỗi khóa; mỗi cột lấy giá trị đầu tiên thật sự có trong lô.

    Ví dụ trong lô có hai dòng cùng SKU, dòng đầu thiếu tên sản phẩm, dòng sau có tên: kết quả lấy tên
    của dòng sau, thay vì để dòng thiếu che mất dòng có.
    """
    known = df[keys + columns].dropna(subset=keys[:1]).copy()
    for column in columns:
        known[column] = known[column].map(lambda v: None if _clean_val(v) is None or not str(v).strip() else v).astype(object)
    return known.groupby(keys, as_index=False, sort=False, dropna=False).first()


def upsert_dim_products(engine, df: pd.DataFrame) -> dict:
    """Thêm mới / cập nhật bảng sản phẩm Dim_Products; trả về bảng tra {SKU: product_key}.

    Tên và khối lượng không bắt buộc (TikTok Shop không gửi khối lượng, tệp tải lên có thể thiếu cột tên):
    thiếu thì giữ giá trị đang có trong kho; chỉ khi SKU xuất hiện lần đầu mới dùng mặc định
    (tên = mã SKU, khối lượng 0,1 kg). Giá vốn (unit_cost) luôn lấy theo đơn mới nhất.
    """
    skus = _first_known(df, ["sku"], ["product_name", "category", "original_price", "weight_kg"])
    records = [
        {
            "sku": str(r.get("sku")),
            "name": _clean_val(r.get("product_name")),
            "cat": _clean_val(r.get("category"), "Chung"),
            "cost": float(_clean_val(r.get("original_price"), 0.0)),
            "weight": None if _clean_val(r.get("weight_kg")) is None else float(r["weight_kg"]),
        }
        for r in skus.to_dict(orient="records")
        if _clean_val(r.get("sku")) is not None
    ]

    with engine.begin() as conn:
        if records:
            conn.execute(text("""
                INSERT INTO Dim_Products (sku, product_name, category, unit_cost, weight_kg)
                VALUES (:sku, COALESCE(CAST(:name AS VARCHAR), :sku), :cat, :cost, COALESCE(CAST(:weight AS NUMERIC), 0.1))
                ON CONFLICT (sku) DO UPDATE SET
                    product_name = COALESCE(CAST(:name AS VARCHAR), Dim_Products.product_name),
                    unit_cost = EXCLUDED.unit_cost,
                    weight_kg = COALESCE(CAST(:weight AS NUMERIC), Dim_Products.weight_kg),
                    updated_at = NOW()
            """), records)

        # Đọc lại toàn bộ bảng để có bảng tra SKU -> khóa (gồm cả SKU vừa thêm).
        result = conn.execute(text("SELECT sku, product_key FROM Dim_Products"))
        mapping = {r[0]: r[1] for r in result}

    logger.info("Dim_Products: %d SKUs upserted", len(skus))
    return mapping


def upsert_dim_shops(engine, df: pd.DataFrame) -> dict:
    """Thêm mới / cập nhật bảng cửa hàng Dim_Shops; trả về bảng tra {(mã cửa hàng, sàn): shop_key}.

    Tên cửa hàng thiếu thì giữ tên đang có; cửa hàng mới mà không có tên thì đặt tạm là "Shop".
    """
    shops = _first_known(df, ["platform", "shop_id"], ["shop_name"])
    records = [
        {
            "sid": str(r.get("shop_id")) if _clean_val(r.get("shop_id")) is not None else "",
            "name": _clean_val(r.get("shop_name")),
            "platform": str(r.get("platform")),
        }
        for r in shops.to_dict(orient="records")
    ]

    with engine.begin() as conn:
        if records:
            conn.execute(text("""
                INSERT INTO Dim_Shops (shop_id, shop_name, platform)
                VALUES (:sid, COALESCE(CAST(:name AS VARCHAR), 'Shop'), :platform)
                ON CONFLICT (shop_id, platform) DO UPDATE SET
                    shop_name = COALESCE(CAST(:name AS VARCHAR), Dim_Shops.shop_name)
            """), records)

        result = conn.execute(text("SELECT shop_id, platform, shop_key FROM Dim_Shops"))
        mapping = {(r[0], r[1]): r[2] for r in result}

    logger.info("Dim_Shops: %d shops upserted", len(shops))
    return mapping


def upsert_dim_geography(engine, df: pd.DataFrame) -> dict:
    """Thêm địa chỉ mới vào bảng địa lý Dim_Geography; trả về bảng tra {(tỉnh, thành phố, quận): geo_key}."""
    geos = df[["state", "city", "district", "country"]].dropna(subset=["state"]).drop_duplicates(
        subset=["state", "city", "district"]
    )
    records = [
        {
            "state": str(r.get("state")),
            "city": _clean_val(r.get("city"), ""),
            "district": _clean_val(r.get("district"), ""),
            "country": _clean_val(r.get("country"), "VN"),
            "region": _classify_region(str(r.get("state") or "")),
        }
        for r in geos.to_dict(orient="records")
    ]

    with engine.begin() as conn:
        if records:
            conn.execute(text("""
                INSERT INTO Dim_Geography (state, city, district, country, region)
                VALUES (:state, :city, :district, :country, :region)
                ON CONFLICT (state, city, district) DO NOTHING
            """), records)

        result = conn.execute(text("SELECT state, city, district, geo_key FROM Dim_Geography"))
        mapping = {(r[0], r[1], r[2]): r[3] for r in result}

    logger.info("Dim_Geography: %d locations upserted", len(geos))
    return mapping


def _classify_region(state: str) -> str:
    """Xếp tỉnh/thành vào miền Bắc, Trung hoặc Nam; tỉnh không có trong hai danh sách dưới được coi là miền Bắc."""
    south = {"TP.HCM", "Bình Dương", "Đồng Nai", "Long An", "Cần Thơ",
             "Bà Rịa - Vũng Tàu", "Tây Ninh", "Bến Tre", "Tiền Giang",
             "An Giang", "Kiên Giang", "Vĩnh Long", "Trà Vinh",
             "Sóc Trăng", "Bạc Liêu", "Cà Mau", "Hậu Giang", "Đồng Tháp"}
    central = {"Đà Nẵng", "Khánh Hoà", "Thừa Thiên Huế", "Quảng Nam",
               "Quảng Ngãi", "Bình Định", "Phú Yên", "Ninh Thuận",
               "Bình Thuận", "Gia Lai", "Đắk Lắk", "Đắk Nông",
               "Kon Tum", "Lâm Đồng", "Nghệ An", "Hà Tĩnh",
               "Quảng Bình", "Quảng Trị", "Thanh Hoá"}
    if state in south:
        return "Nam"
    elif state in central:
        return "Trung"
    else:
        return "Bắc"


def ensure_dim_dates(conn, dates):
    """Thêm vào bảng lịch Dim_Dates những ngày còn thiếu (ngày của các đơn/ảnh chụp đang ghi).

    Chạy trong giao dịch của nơi gọi. Mỗi ngày có thứ, tuần, tháng, quý, năm, cờ cuối tuần và cờ ngày
    sale đôi (ngày trùng tháng). Ngày đã có thì bỏ qua.
    """
    rows = [{"day": value} for value in sorted({value for value in dates if value is not None and pd.notna(value)})]
    if rows:
        conn.execute(text("""
            INSERT INTO Dim_Dates (full_date, day_of_week, day_name, week_of_year,
                                   month, month_name, quarter, year, is_weekend, is_mega_sale)
            SELECT d, EXTRACT(DOW FROM d), TO_CHAR(d, 'FMDay'), EXTRACT(WEEK FROM d),
                   EXTRACT(MONTH FROM d), TO_CHAR(d, 'FMMonth'), EXTRACT(QUARTER FROM d),
                   EXTRACT(YEAR FROM d), EXTRACT(DOW FROM d) IN (0, 6),
                   EXTRACT(DAY FROM d) = EXTRACT(MONTH FROM d)
            FROM (SELECT CAST(:day AS DATE) AS d) dates
            ON CONFLICT (full_date) DO NOTHING
        """), rows)


def lookup_dim_dates(engine, dates: list) -> dict:
    """Bảo đảm các ngày đã có trong Dim_Dates rồi trả về bảng tra {ngày: date_key}."""
    with engine.begin() as conn:
        ensure_dim_dates(conn, dates)
        result = conn.execute(text("SELECT full_date, date_key FROM Dim_Dates"))
        mapping = {r[0]: r[1] for r in result}
    return mapping


def lookup_dim_payment(engine) -> dict:
    """Bảng tra {phương thức thanh toán: payment_key} (bảng Dim_Payment được tạo sẵn, ETL không thêm mới)."""
    with engine.begin() as conn:
        result = conn.execute(text("SELECT payment_method, payment_key FROM Dim_Payment"))
        mapping = {r[0]: r[1] for r in result}
    return mapping


def upsert_dim_carriers(engine, df: pd.DataFrame) -> dict:
    """Thêm đơn vị vận chuyển mới vào Dim_Carriers; trả về bảng tra {tên đơn vị: carrier_key}."""
    carriers = [{"name": name} for name in df["carrier_name"].dropna().unique()]

    with engine.begin() as conn:
        if carriers:
            conn.execute(text("""
                INSERT INTO Dim_Carriers (carrier_name)
                VALUES (:name)
                ON CONFLICT (carrier_name) DO NOTHING
            """), carriers)

        result = conn.execute(text("SELECT carrier_name, carrier_key FROM Dim_Carriers"))
        mapping = {r[0]: r[1] for r in result}

    logger.info("Dim_Carriers: %d carriers upserted", len(carriers))
    return mapping


# ─────────────────────────────────────────────────────────────
# 2. GHI BẢNG SỰ KIỆN Fact_Orders
# ─────────────────────────────────────────────────────────────

def load_fact_orders(
    engine,
    df: pd.DataFrame,
    product_map: dict,
    shop_map: dict,
    geo_map: dict,
    date_map: dict,
    payment_map: dict,
    carrier_map: dict,
    batch_size: int = 5000,
) -> int:
    """Ghi các dòng đơn vào Fact_Orders, mỗi lượt tối đa batch_size dòng; trả về số dòng đã chèn hoặc cập nhật.

    Mỗi dòng được đổi sang khóa của các bảng chiều. Thiếu khóa sản phẩm hoặc khóa ngày thì báo lỗi
    (không ghi dòng thiếu thông tin bắt buộc). Khóa cửa hàng, địa lý, thanh toán, vận chuyển được phép rỗng.
    """
    if df.empty:
        return 0

    records = df.to_dict(orient="records")
    rows_to_insert = []

    for row in records:
        # Đổi giá trị sang khóa của các bảng chiều.
        product_key = product_map.get(row.get("sku"))
        shop_key = shop_map.get((row.get("shop_id") or "", row.get("platform")))
        geo_key = geo_map.get((row.get("state"), row.get("city"), row.get("district")))

        # Khóa ngày theo ngày đặt hàng (giờ Việt Nam).
        order_date = row.get("order_date")
        date_key = date_map.get(order_date) if order_date else None
        if product_key is None or date_key is None:
            raise ValueError(f"Unresolved required dimension for order {row.get('order_id')}")

        payment_key = payment_map.get(row.get("payment_method"))
        carrier_key = carrier_map.get(row.get("carrier_name"))

        rows_to_insert.append({
            "product_key": product_key,
            "shop_key": shop_key,
            "geo_key": geo_key,
            "date_key": date_key,
            "payment_key": payment_key,
            "carrier_key": carrier_key,
            "order_id": str(row.get("order_id")),
            "source_line_id": str(row["source_line_id"]),
            "platform": str(row.get("platform")),
            "order_status": _clean_val(row.get("order_status")),
            "is_cancelled": bool(row.get("is_cancelled", False)),
            "cancel_reason": _clean_val(row.get("cancel_reason")),
            "quantity": int(_clean_val(row.get("quantity"), 0)),
            "original_price": float(_clean_val(row.get("original_price"), 0.0)),
            "discounted_price": float(row.get("discounted_price")) if _clean_val(row.get("discounted_price")) is not None else None,
            "subtotal": float(_clean_val(row.get("subtotal"), 0.0)),
            "buyer_total_amount": float(_clean_val(row.get("buyer_total_amount"), 0.0)),
            "seller_discount": float(_clean_val(row.get("seller_discount"), 0.0)),
            "platform_discount": float(_clean_val(row.get("platform_discount"), 0.0)),
            "voucher_total": float(_clean_val(row.get("voucher_total"), 0.0)),
            "commission_fee": float(_clean_val(row.get("commission_fee"), 0.0)),
            "service_fee": float(_clean_val(row.get("service_fee"), 0.0)),
            "transaction_fee": float(_clean_val(row.get("transaction_fee"), 0.0)),
            "shipping_fee": float(_clean_val(row.get("shipping_fee"), 0.0)),
            "original_shipping": float(_clean_val(row.get("original_shipping"), 0.0)),
            "tax_amount": float(_clean_val(row.get("tax_amount"), 0.0)),
            "create_time": _clean_ts(row.get("create_time")),
            "pay_time": _clean_ts(row.get("pay_time")),
            "shipped_time": _clean_ts(row.get("shipped_time")),
            "completed_time": _clean_ts(row.get("completed_time")),
            "cancel_time": _clean_ts(row.get("cancel_time")),
            # Lúc cập nhật ở nguồn; nguồn không gửi thì lấy mốc muộn nhất trong vòng đời đơn.
            "source_updated_at": _clean_ts(row.get("source_updated_at")) or max(
                (_clean_ts(row.get(key)) for key in ("create_time", "pay_time", "shipped_time", "completed_time", "cancel_time")
                 if _clean_ts(row.get(key)) is not None), default=None),
        })

    if not rows_to_insert:
        return 0

    # Chèn dòng mới; nếu (mã đơn, sàn, mã dòng) đã có thì cập nhật. Điều kiện WHERE ở cuối: chỉ cập nhật khi
    # bản tin mới có thời điểm cập nhật không cũ hơn bản đang lưu, để bản tin cũ đến muộn không ghi đè.
    # Các mốc thời gian dùng COALESCE: bản tin mới thiếu mốc nào thì giữ mốc đã có.
    insert_stmt = text("""
        INSERT INTO Fact_Orders (
            product_key, shop_key, geo_key, date_key, payment_key, carrier_key,
            order_id, source_line_id, platform, order_status, is_cancelled, cancel_reason,
            quantity, original_price, discounted_price, subtotal, buyer_total_amount,
            seller_discount, platform_discount, voucher_total,
            commission_fee, service_fee, transaction_fee,
            shipping_fee, original_shipping, tax_amount,
            create_time, pay_time, shipped_time, completed_time, cancel_time, source_updated_at
        ) VALUES (
            :product_key, :shop_key, :geo_key, :date_key, :payment_key, :carrier_key,
            :order_id, :source_line_id, :platform, :order_status, :is_cancelled, :cancel_reason,
            :quantity, :original_price, :discounted_price, :subtotal, :buyer_total_amount,
            :seller_discount, :platform_discount, :voucher_total,
            :commission_fee, :service_fee, :transaction_fee,
            :shipping_fee, :original_shipping, :tax_amount,
            :create_time, :pay_time, :shipped_time, :completed_time, :cancel_time, :source_updated_at
        )
        ON CONFLICT (order_id, platform, source_line_id) DO UPDATE SET
            product_key = EXCLUDED.product_key,
            shop_key = EXCLUDED.shop_key,
            geo_key = EXCLUDED.geo_key,
            payment_key = EXCLUDED.payment_key,
            carrier_key = EXCLUDED.carrier_key,
            quantity = EXCLUDED.quantity,
            original_price = EXCLUDED.original_price,
            discounted_price = EXCLUDED.discounted_price,
            subtotal = EXCLUDED.subtotal,
            buyer_total_amount = EXCLUDED.buyer_total_amount,
            seller_discount = EXCLUDED.seller_discount,
            platform_discount = EXCLUDED.platform_discount,
            voucher_total = EXCLUDED.voucher_total,
            commission_fee = EXCLUDED.commission_fee,
            service_fee = EXCLUDED.service_fee,
            transaction_fee = EXCLUDED.transaction_fee,
            shipping_fee = EXCLUDED.shipping_fee,
            original_shipping = EXCLUDED.original_shipping,
            tax_amount = EXCLUDED.tax_amount,
            -- Đơn hàng có thể đổi trạng thái giữa các lần ETL (PAID → SHIPPED → COMPLETED/CANCELLED).
            -- DO NOTHING sẽ giữ mãi trạng thái cũ, nên cập nhật các cột vòng đời đơn hàng.
            order_status   = EXCLUDED.order_status,
            is_cancelled   = EXCLUDED.is_cancelled,
            cancel_reason  = COALESCE(EXCLUDED.cancel_reason, Fact_Orders.cancel_reason),
            date_key       = COALESCE(Fact_Orders.date_key, EXCLUDED.date_key),
            pay_time       = COALESCE(EXCLUDED.pay_time, Fact_Orders.pay_time),
            shipped_time   = COALESCE(EXCLUDED.shipped_time, Fact_Orders.shipped_time),
            completed_time = COALESCE(EXCLUDED.completed_time, Fact_Orders.completed_time),
            cancel_time    = COALESCE(EXCLUDED.cancel_time, Fact_Orders.cancel_time),
            loaded_at      = NOW(),
            source_updated_at = EXCLUDED.source_updated_at
        WHERE EXCLUDED.source_updated_at >= COALESCE(Fact_Orders.source_updated_at,
            GREATEST(Fact_Orders.create_time, Fact_Orders.pay_time, Fact_Orders.shipped_time,
                     Fact_Orders.completed_time, Fact_Orders.cancel_time))
    """)

    # Ghi mọi lượt trong cùng một giao dịch: lỗi ở lượt nào thì toàn bộ được hoàn tác.
    total_inserted = 0
    with engine.begin() as conn:
        for i in range(0, len(rows_to_insert), batch_size):
            chunk = rows_to_insert[i : i + batch_size]
            result = conn.execute(insert_stmt, chunk)
            total_inserted += result.rowcount

    logger.info("Fact_Orders: %d rows upserted", total_inserted)
    return total_inserted


# ─────────────────────────────────────────────────────────────
# 3. HÀM GHI CHÍNH
# ─────────────────────────────────────────────────────────────

def load(df: pd.DataFrame, batch_size: int = 5000, engine=None) -> dict:
    """Ghi một bảng đơn đã kiểm định vào kho: cập nhật bảng chiều trước, rồi ghi Fact_Orders.

    Tham số:
        df: bảng đơn đã chuẩn hóa và kiểm định.
        batch_size: số dòng mỗi lượt ghi.
        engine: kết nối dùng để ghi. Nơi gọi có thể truyền một giao dịch đang mở, khi đó mọi lệnh ghi
                (bảng chiều và bảng sự kiện) nằm trong giao dịch đó và thành công hoặc hoàn tác cùng nhau.
    Trả về dict thống kê: trạng thái, số dòng đã ghi, số phần tử trong các bảng chiều.
    """
    if df.empty:
        logger.warning("DataFrame rỗng, bỏ qua load")
        return {"status": "skipped", "reason": "empty_dataframe"}

    engine = get_engine() if engine is None else engine
    logger.info("Kết nối PostgreSQL: %s", DATABASE_URL.replace(PG_PASS, "***"))

    # Cập nhật các bảng chiều và lấy bảng tra khóa
    product_map = upsert_dim_products(engine, df)
    shop_map = upsert_dim_shops(engine, df)
    geo_map = upsert_dim_geography(engine, df)
    date_map = lookup_dim_dates(engine, df.get("order_date", pd.Series()).tolist())
    payment_map = lookup_dim_payment(engine)
    carrier_map = upsert_dim_carriers(engine, df)

    # Ghi bảng sự kiện
    n_loaded = load_fact_orders(
        engine, df,
        product_map, shop_map, geo_map,
        date_map, payment_map, carrier_map,
        batch_size=batch_size,
    )

    result = {
        "status": "success",
        "rows_loaded": n_loaded,
        "dim_products": len(product_map),
        "dim_shops": len(shop_map),
        "dim_geography": len(geo_map),
        "dim_carriers": len(carrier_map),
    }
    logger.info("Load hoàn tất: %s", result)
    return result


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    import sys
    sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
    from warehouse.etl.pipeline import run_etl_pipeline
    from warehouse.etl.transform import BUSINESS_TZ
    print(run_etl_pipeline(target_date=pd.Timestamp.now(tz=BUSINESS_TZ).to_pydatetime()))
