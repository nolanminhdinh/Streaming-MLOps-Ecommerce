"""Số liệu tổng quan, chỉ đọc từ schema mart (cùng nguồn với Power BI) để hai nơi không lệch định nghĩa."""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from portal import insights

PLATFORMS = {"shopee", "tiktok"}
PERIODS = {7, 30, 90, 365}


@lru_cache(maxsize=1)
def engine():
    """Kết nối PostgreSQL (tạo một lần rồi dùng lại), đặt phiên ở chế độ chỉ đọc."""
    url = URL.create(
        "postgresql+psycopg2", username=os.getenv("POSTGRES_USER", "ecom"),
        password=os.getenv("POSTGRES_PASSWORD", "ecom_password"), host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")), database=os.getenv("POSTGRES_DB", "ecom_warehouse"))
    # Chỉ đọc ở mức phiên: cổng điều hành không bao giờ ghi thẳng vào kho, mọi dữ liệu mới đi qua Kafka.
    return create_engine(url, pool_size=4, max_overflow=2, pool_pre_ping=True, connect_args={
        "connect_timeout": 3, "options": "-c statement_timeout=15000 -c default_transaction_read_only=on"})


def rows(sql: str, **params) -> list[dict]:
    """Chạy truy vấn SQL có tham số, trả danh sách dòng dạng dict."""
    with engine().connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), params).mappings()]


def one(sql: str, **params) -> dict:
    """Chạy truy vấn và trả dòng đầu tiên (dict rỗng nếu không có dòng nào)."""
    found = rows(sql, **params)
    return found[0] if found else {}


def window(days: int, last: date) -> tuple[date, date, date, date]:
    """Kỳ hiện tại kết thúc ở ngày có đơn gần nhất; kỳ trước liền kề, cùng độ dài."""
    start = last - timedelta(days=days - 1)
    return start, last, start - timedelta(days=days), start - timedelta(days=1)


_PLATFORM_FILTER = "(CAST(:platform AS TEXT) IS NULL OR p.platform_code = :platform)"


def check_scope(days: int, platform: str | None) -> None:
    """Kiểm tra tham số lọc trên địa chỉ trang: kỳ báo cáo (7/30/90/365 ngày) và sàn."""
    if days not in PERIODS:
        raise ValueError("Kỳ báo cáo chỉ nhận 7, 30, 90 hoặc 365 ngày.")
    if platform is not None and platform not in PLATFORMS:
        raise ValueError("Sàn chỉ nhận shopee hoặc tiktok.")


def business_today() -> date:
    """Ngày nghiệp vụ theo giờ Việt Nam; container chạy giờ UTC."""
    return datetime.now(timezone(timedelta(hours=7))).date()


def last_order_day() -> date | None:
    """Ngày gần nhất có đơn trong data mart; mọi kỳ báo cáo tính lùi từ ngày này."""
    return one("""SELECT MAX(d.full_date) AS last FROM mart.fact_sales_order f
                  JOIN mart.dim_date d ON d.date_key = f.order_date_key""").get("last")


def confirmed_days(start: date, end: date) -> list[date]:
    """Các ngày trong khoảng đã được xác nhận đủ dữ liệu."""
    return [r["day"] for r in rows("""SELECT full_date AS day FROM mart.dim_date
                                      WHERE is_data_confirmed AND full_date BETWEEN :start AND :end""", start=start, end=end)]


def overview(days: int = 30, platform: str | None = None) -> dict:
    """Số liệu cho trang Tổng quan: doanh thu, đơn, tỷ lệ hủy theo ngày và theo sàn/danh mục/địa phương, so với kỳ trước."""
    check_scope(days, platform)
    last = last_order_day()
    if last is None:
        return {"empty": True}
    start, end, prev_start, prev_end = window(days, last)
    scope = {"platform": platform}
    totals_sql = f"""
        SELECT COALESCE(SUM(f.net_amount), 0)::FLOAT AS revenue, COUNT(*) AS orders,
               COUNT(*) FILTER (WHERE f.is_cancelled) AS cancelled, COALESCE(SUM(f.net_units), 0) AS units,
               COUNT(DISTINCT f.order_date_key) AS active_days
        FROM mart.fact_sales_order f
        JOIN mart.dim_date d ON d.date_key = f.order_date_key
        JOIN mart.dim_platform p USING (platform_key)
        WHERE d.full_date BETWEEN :start AND :end AND {_PLATFORM_FILTER}"""
    current = one(totals_sql, start=start, end=end, **scope)
    previous = one(totals_sql, start=prev_start, end=prev_end, **scope)
    period = {"start": start, "end": end, **scope}
    daily = rows(f"""
        SELECT d.full_date AS day, p.platform_code AS platform, SUM(f.net_amount)::FLOAT AS revenue, COUNT(*) AS orders,
               COUNT(*) FILTER (WHERE f.is_cancelled) AS cancelled, SUM(f.net_units) AS units
        FROM mart.fact_sales_order f JOIN mart.dim_date d ON d.date_key = f.order_date_key
        JOIN mart.dim_platform p USING (platform_key)
        WHERE d.full_date BETWEEN :prev_start AND :end AND {_PLATFORM_FILTER}
        GROUP BY 1, 2 ORDER BY 1, 2""", **period, prev_start=prev_start)
    status = rows(f"""
        SELECT s.status_group AS label, MIN(s.funnel_order) AS sort, COUNT(*) AS orders
        FROM mart.fact_sales_order f JOIN mart.dim_date d ON d.date_key = f.order_date_key
        JOIN mart.dim_platform p USING (platform_key) JOIN mart.dim_order_status s USING (status_key)
        WHERE d.full_date BETWEEN :start AND :end AND {_PLATFORM_FILTER}
        GROUP BY 1 ORDER BY 2""", **period)
    heat = rows(f"""
        SELECT d.iso_day_of_week AS weekday, f.order_hour AS hour, COUNT(*) AS orders
        FROM mart.fact_sales_order f JOIN mart.dim_date d ON d.date_key = f.order_date_key
        JOIN mart.dim_platform p USING (platform_key)
        WHERE d.full_date BETWEEN :start AND :end AND {_PLATFORM_FILTER}
        GROUP BY 1, 2 ORDER BY 1, 2""", **period)
    both = {**period, "prev_start": prev_start}
    compared = """SUM(f.net_amount) FILTER (WHERE d.full_date >= :start)::FLOAT AS revenue,
               SUM(f.net_amount) FILTER (WHERE d.full_date < :start)::FLOAT AS before"""
    sold = rows(f"""
        SELECT pr.sku, pr.product_name AS name, pr.category, COALESCE(SUM(f.net_quantity) FILTER (WHERE d.full_date >= :start), 0) AS units, {compared}
        FROM mart.fact_sales_line f JOIN mart.dim_date d ON d.date_key = f.order_date_key
        JOIN mart.dim_platform p USING (platform_key) JOIN mart.dim_product pr USING (product_key)
        WHERE d.full_date BETWEEN :prev_start AND :end AND {_PLATFORM_FILTER}
        GROUP BY 1, 2, 3""", **both)
    places = rows(f"""
        SELECT g.state AS label, g.region, COUNT(*) FILTER (WHERE d.full_date >= :start) AS orders, {compared}
        FROM mart.fact_sales_order f JOIN mart.dim_date d ON d.date_key = f.order_date_key
        JOIN mart.dim_platform p USING (platform_key) JOIN mart.dim_geography g USING (geo_key)
        WHERE d.full_date BETWEEN :prev_start AND :end AND {_PLATFORM_FILTER}
        GROUP BY 1, 2""", **both)
    for item in sold + places:
        item["revenue"], item["before"] = item["revenue"] or 0.0, item["before"] or 0.0
    inventory, stock = inventory_summary(), replenishment()["items"]
    now = [r for r in daily if r["day"] >= start]
    until = one("""SELECT MAX(d.full_date) AS day FROM mart.fact_demand_forecast f JOIN mart.dim_date d ON d.date_key = f.target_date_key
                   JOIN mart.dim_model m USING (model_key) WHERE m.is_serving""").get("day")
    return {"empty": False, "period": {"start": start, "end": end, "prev_start": prev_start, "prev_end": prev_end, "days": days},
            "current": current, "previous": previous, "daily": now, "daily_before": [r for r in daily if r["day"] < start],
            "confirmed_days": confirmed_days(start, end), "status": status, "heat": heat,
            "drivers": insights.drivers(current, previous),
            "attention": insights.attention(current, previous, now, days, stock, until, business_today()),
            "products": top(sold), "movers": movers(sold), "categories": top(merge(sold, "category")),
            "places": top([p for p in places]), "regions": top(merge(places, "region")),
            "inventory": inventory, "freshness": freshness()}


def top(items: list[dict], limit: int = 8) -> list[dict]:
    """Các mục có doanh thu cao nhất (bỏ mục doanh thu 0)."""
    return sorted((i for i in items if i["revenue"] > 0), key=lambda i: -i["revenue"])[:limit]


def movers(items: list[dict], limit: int = 5) -> dict:
    """Sản phẩm làm doanh thu tăng và giảm nhiều nhất so với kỳ trước, tính bằng tiền chứ không bằng phần trăm."""
    ranked = sorted(({**i, "change": i["revenue"] - i["before"]} for i in items), key=lambda i: i["change"])
    return {"up": [i for i in reversed(ranked) if i["change"] > 0][:limit], "down": [i for i in ranked if i["change"] < 0][:limit]}


def merge(items: list[dict], key: str) -> list[dict]:
    """Cộng doanh thu hai kỳ theo một thuộc tính của sản phẩm hoặc địa phương."""
    found: dict = {}
    for item in items:
        total = found.setdefault(item[key], {"label": item[key], "revenue": 0.0, "before": 0.0})
        total["revenue"] += item["revenue"]
        total["before"] += item["before"]
    return list(found.values())


def inventory_summary() -> dict:
    """Trạng thái tồn kho của lần đánh giá gần nhất; công thức nằm ở bi.replenishment_recommendation."""
    found = rows("""
        SELECT action_status AS status, COUNT(*) AS skus, SUM(recommended_order_qty)::FLOAT AS qty
        FROM mart.fact_replenishment_daily
        WHERE evaluation_date_key = (SELECT MAX(evaluation_date_key) FROM mart.fact_replenishment_daily)
        GROUP BY 1""")
    evaluated = one("""SELECT d.full_date AS day FROM mart.dim_date d
                       WHERE d.date_key = (SELECT MAX(evaluation_date_key) FROM mart.fact_replenishment_daily)""")
    return {"evaluated_on": evaluated.get("day"), "by_status": {r["status"]: r for r in found}}


def freshness() -> dict:
    """Độ mới dữ liệu: ngày xác nhận gần nhất, lần ghi đơn gần nhất, lần làm mới data mart gần nhất."""
    return one("""
        SELECT (SELECT MAX(full_date) FROM mart.dim_date WHERE is_data_confirmed) AS last_confirmed_day,
               (SELECT MAX(loaded_at) AT TIME ZONE 'UTC' FROM public.fact_orders) AS last_order_loaded_at,
               (SELECT MAX(finished_at) FROM mart.refresh_log) AS mart_refreshed_at,
               (SELECT COUNT(*) FROM public.fact_orders) AS order_lines""")


def replenishment() -> dict:
    """Đề xuất đặt hàng của lần đánh giá gần nhất cho mọi SKU (lấy từ mart.fact_replenishment_daily)."""
    items = rows("""
        SELECT p.sku, p.product_name, p.category, p.abc_class, p.xyz_class, r.on_hand, r.safety_stock::FLOAT,
               r.reorder_point::FLOAT, r.order_up_to::FLOAT, r.recommended_order_qty::FLOAT, r.lead_time_days,
               r.service_level::FLOAT, r.days_of_cover::FLOAT, r.action_status, r.urgency, r.demand_source,
               r.projected_stockout_date, r.order_by_date, r.order_value_at_selling_price::FLOAT AS order_value,
               r.reason, r.inventory_age_days, p.reference_selling_price::FLOAT AS price, d.full_date AS evaluated_on, m.version_label AS model,
               -- Các thành phần của công thức, để trang Đặt hàng giải thích từng bước vì sao ra điểm đặt và số lượng đề xuất.
               r.demand_lead_time::FLOAT, r.avg_daily_demand::FLOAT, r.sigma_daily::FLOAT, r.forecast_next_7d::FLOAT,
               r.lead_time_defaulted
        FROM mart.fact_replenishment_daily r
        JOIN mart.dim_product p USING (product_key) JOIN mart.dim_date d ON d.date_key = r.evaluation_date_key
        JOIN mart.dim_model m USING (model_key)
        WHERE r.evaluation_date_key = (SELECT MAX(evaluation_date_key) FROM mart.fact_replenishment_daily)
        ORDER BY CASE r.urgency WHEN 'Đặt ngay' THEN 0 WHEN 'Đặt trong tuần' THEN 1 WHEN 'Chưa cần đặt' THEN 2 ELSE 3 END,
                 r.recommended_order_qty DESC, p.sku""")
    return {"items": items, "evaluated_on": items[0]["evaluated_on"] if items else None}


def skus_to_order() -> int:
    """Số SKU cần đặt thêm ở lần đánh giá gần nhất (hiện cạnh tên trang ở menu)."""
    return one("""SELECT COUNT(*) AS skus FROM mart.fact_replenishment_daily WHERE recommended_order_qty > 0
                  AND evaluation_date_key = (SELECT MAX(evaluation_date_key) FROM mart.fact_replenishment_daily)""")["skus"]


def replenishment_trend(limit: int = 14) -> list[dict]:
    """Số SKU theo mức khẩn ở các lần đánh giá gần nhất; mỗi ngày một lần, data mart giữ nguyên lịch sử."""
    return rows("""
        SELECT d.full_date AS day, r.urgency, COUNT(*) AS skus, SUM(r.recommended_order_qty)::FLOAT AS qty
        FROM mart.fact_replenishment_daily r JOIN mart.dim_date d ON d.date_key = r.evaluation_date_key
        WHERE r.evaluation_date_key IN (SELECT DISTINCT evaluation_date_key FROM mart.fact_replenishment_daily
                                        ORDER BY evaluation_date_key DESC LIMIT :limit)
        GROUP BY 1, 2 ORDER BY 1, 2""", limit=limit)


def catalog(days: int = 30, platform: str | None = None) -> dict:
    """Mọi sản phẩm với doanh thu hai kỳ, nhịp bán, tồn kho và dự báo, để so sánh cạnh nhau."""
    check_scope(days, platform)
    last = last_order_day() or business_today()
    start, end, prev_start, prev_end = window(days, last)
    step = 1 if days <= 30 else 7
    sales = rows(f"""
        SELECT f.product_key AS key, (d.full_date - :start) / :step AS bucket, d.full_date < :start AS earlier,
               SUM(f.net_quantity) AS units, SUM(f.net_amount)::FLOAT AS revenue,
               COUNT(DISTINCT (f.platform_key, f.order_id)) AS orders,
               COUNT(DISTINCT (f.platform_key, f.order_id)) FILTER (WHERE f.is_cancelled) AS cancelled
        FROM mart.fact_sales_line f JOIN mart.dim_date d ON d.date_key = f.order_date_key JOIN mart.dim_platform p USING (platform_key)
        WHERE d.full_date BETWEEN :prev_start AND :end AND {_PLATFORM_FILTER}
        GROUP BY 1, 2, 3""", start=start, end=end, prev_start=prev_start, step=step, platform=platform)
    ahead = {r["key"]: r["units"] for r in rows("""
        SELECT f.product_key AS key, SUM(f.predicted_quantity)::FLOAT AS units
        FROM mart.fact_demand_forecast f JOIN mart.dim_date d ON d.date_key = f.target_date_key JOIN mart.dim_model m USING (model_key)
        WHERE m.is_serving AND f.is_latest_for_target AND d.full_date BETWEEN :today AND :today + 6 GROUP BY 1""", today=business_today())}
    plans = {i["sku"]: i for i in replenishment()["items"]}
    items = rows("""SELECT product_key AS key, sku, product_name AS name, category, abc_class, xyz_class, reference_selling_price::FLOAT AS price
                    FROM mart.dim_product WHERE product_key > 0""")
    size = (days + step - 1) // step
    for item in items:
        item.update(units=0, revenue=0.0, before=0.0, orders=0, cancelled=0, spark=[0] * size)
    known = {item["key"]: item for item in items}
    for row in sales:
        item = known.get(row["key"])
        if item is None:
            continue
        if row["earlier"]:
            item["before"] += row["revenue"]
            continue
        item["spark"][row["bucket"]] += int(row["units"])
        for field in ("units", "revenue", "orders", "cancelled"):
            item[field] += row[field]
    for item in items:
        plan = plans.get(item["sku"]) or {}
        item.update(forecast=ahead.get(item.pop("key")), on_hand=plan.get("on_hand"), days_of_cover=plan.get("days_of_cover"),
                    urgency=plan.get("urgency"), reorder_point=plan.get("reorder_point"))
    items.sort(key=lambda i: (-i["revenue"], i["sku"]))
    return {"items": items, "period": {"start": start, "end": end, "prev_start": prev_start, "prev_end": prev_end, "days": days}, "bucket_days": step}


def latest_orders(limit: int = 9) -> list[dict]:
    """Các dòng đơn vừa vào kho gần nhất, để thấy dữ liệu đang chảy."""
    return rows("""
        SELECT f.order_id, f.platform, p.sku, p.product_name, f.quantity, f.order_status,
               f.buyer_total_amount::FLOAT AS amount, f.create_time, f.loaded_at AT TIME ZONE 'UTC' AS loaded_at
        FROM public.fact_orders f JOIN public.dim_products p USING (product_key)
        ORDER BY f.loaded_at DESC, f.order_fact_id DESC LIMIT :limit""", limit=limit)


def mart_history(limit: int = 10) -> list[dict]:
    """Các lần làm mới data mart gần nhất và thời gian mỗi lần."""
    return rows("""SELECT refresh_id, mode, started_at, finished_at,
                          EXTRACT(EPOCH FROM finished_at - started_at)::FLOAT AS seconds
                   FROM mart.refresh_log ORDER BY refresh_id DESC LIMIT :limit""", limit=limit)


def products() -> list[dict]:
    """Danh sách sản phẩm cho ô tìm kiếm, bán chạy trong 30 ngày gần nhất đứng trước. Khóa -1 là sản phẩm không xác định."""
    return rows("""
        SELECT p.sku, p.product_name AS name, COUNT(f.product_key) FILTER (WHERE NOT f.is_cancelled) AS lines,
               COALESCE(SUM(f.net_quantity) FILTER (WHERE d.full_date > l.day - 30), 0) AS units
        FROM mart.dim_product p
        LEFT JOIN mart.fact_sales_line f USING (product_key) LEFT JOIN mart.dim_date d ON d.date_key = f.order_date_key
        CROSS JOIN (SELECT MAX(x.full_date) AS day FROM mart.fact_sales_order o JOIN mart.dim_date x ON x.date_key = o.order_date_key) l
        WHERE p.product_key > 0
        GROUP BY p.product_key, p.sku, p.product_name ORDER BY units DESC, lines DESC, p.sku""")


def product(sku: str, days: int = 30, platform: str | None = None) -> dict:
    """Bán, tồn, dự báo và đề xuất đặt hàng của một SKU; cùng kỳ báo cáo với overview()."""
    check_scope(days, platform)
    info = one("""SELECT product_key, sku, product_name AS name, category, abc_class, xyz_class,
                         reference_selling_price::FLOAT AS price
                  FROM mart.dim_product WHERE sku = :sku AND product_key > 0""", sku=sku)
    if not info:
        raise LookupError(f"Không có sản phẩm mang mã {sku}.")
    key = info.pop("product_key")
    start, end, prev_start, prev_end = window(days, last_order_day() or date.today())
    scope = {"key": key, "platform": platform}
    source = f"""FROM mart.fact_sales_line f JOIN mart.dim_date d ON d.date_key = f.order_date_key
                 JOIN mart.dim_platform p USING (platform_key) JOIN mart.dim_order_status s USING (status_key)
                 WHERE f.product_key = :key AND {_PLATFORM_FILTER}"""
    totals_sql = f"""
        SELECT COALESCE(SUM(f.net_amount), 0)::FLOAT AS revenue, COALESCE(SUM(f.net_quantity), 0) AS units,
               COUNT(DISTINCT (f.platform_key, f.order_id)) AS orders,
               COUNT(DISTINCT (f.platform_key, f.order_id)) FILTER (WHERE f.is_cancelled) AS cancelled
        {source} AND d.full_date BETWEEN :start AND :end"""
    period = {"start": start, "end": end}
    daily = rows(f"""SELECT d.full_date AS day, p.platform_code AS platform, SUM(f.net_quantity) AS units,
                            COUNT(DISTINCT f.order_id) AS orders
                     {source} AND d.full_date BETWEEN :start AND :end GROUP BY 1, 2 ORDER BY 1, 2""", **scope, **period)
    # Chỉ lấy lần phát dự báo gần nhất của SKU, không ghép nhiều phiên bản mô hình vào một đường.
    forecast = rows("""
        SELECT d.full_date AS day, f.predicted_quantity::FLOAT AS units, m.model_version AS version
        FROM mart.fact_demand_forecast f JOIN mart.dim_date d ON d.date_key = f.target_date_key JOIN mart.dim_model m USING (model_key)
        WHERE f.product_key = :key AND f.is_latest_for_target AND d.full_date >= :today
          AND (f.model_key, f.issued_date_key) = (SELECT x.model_key, x.issued_date_key FROM mart.fact_demand_forecast x
                                                  WHERE x.product_key = :key ORDER BY x.forecast_generated_at DESC LIMIT 1)
        ORDER BY 1""", key=key, today=business_today())
    stock = rows("""SELECT d.full_date AS day, i.on_hand FROM mart.fact_inventory_daily i
                    JOIN mart.dim_date d ON d.date_key = i.snapshot_date_key
                    WHERE i.product_key = :key AND d.full_date >= :start ORDER BY 1""", key=key, start=start)
    if not stock:
        stock = rows("""SELECT d.full_date AS day, i.on_hand FROM mart.fact_inventory_daily i
                        JOIN mart.dim_date d ON d.date_key = i.snapshot_date_key
                        WHERE i.product_key = :key ORDER BY 1 DESC LIMIT 1""", key=key)
    orders = rows(f"""SELECT f.order_id, p.platform_code AS platform, f.create_time, f.quantity, s.status_group AS status
                      {source} ORDER BY f.create_time DESC, f.sales_line_key DESC LIMIT 6""", **scope)
    plan = next((item for item in replenishment()["items"] if item["sku"] == sku), None)
    return {"product": info, "period": {**period, "prev_start": prev_start, "prev_end": prev_end, "days": days},
            "current": one(totals_sql, **scope, **period), "previous": one(totals_sql, **scope, start=prev_start, end=prev_end),
            "daily": daily, "confirmed_days": confirmed_days(start, end), "forecast": forecast, "stock": stock,
            "orders": orders, "plan": plan}
