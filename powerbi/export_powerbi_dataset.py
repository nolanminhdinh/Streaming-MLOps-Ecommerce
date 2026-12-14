"""
Xuất dữ liệu cho Power BI từ kho PostgreSQL ra tệp CSV (powerbi/data/*.csv) và cài các view vw_powerbi_*.

Mọi số bán hàng, tồn kho, dự báo trong CSV đều đọc từ dữ liệu đã lưu trong kho. Cố ý không có dữ liệu giả
dự phòng: kho trống thì báo cáo trống hoặc báo lỗi, thay vì hiện số trông hợp lý nhưng sai.
Báo cáo PBIP hiện đọc thẳng schema mart; CSV là bản sao lưu (service csv-backup, profile backup).
"""

from __future__ import annotations

import csv
import logging
import os
import tempfile
from typing import Any, Iterable, Sequence

logger = logging.getLogger("mlops.powerbi.export")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

DATASETS: dict[str, Sequence[str]] = {
    "Dim_Dates.csv": (
        "date_key", "full_date", "day_of_week", "day_name", "month", "month_name",
        "quarter", "year", "is_weekend", "is_mega_sale",
    ),
    "Dim_Products.csv": (
        "product_key", "sku", "product_name", "category", "base_demand", "sigma", "matrix_segment",
    ),
    "Dim_Geography.csv": (
        "geo_key", "state", "region", "total_revenue", "total_units", "total_orders",
    ),
    "Fact_Orders_Summary.csv": (
        "date_key", "order_date", "platform", "total_orders", "units_sold",
        "gross_revenue", "discounts", "net_revenue", "aov",
    ),
    "Forecast_vs_Actual.csv": (
        "date_key", "product_key", "date", "sku", "product_name", "category", "matrix_segment",
        "actual_demand", "forecast_demand", "lower_bound", "upper_bound", "absolute_error",
        "squared_error", "model_name", "model_version", "model_source", "forecast_generated_at",
        "data_origin", "source_datasets", "actual_complete",
    ),
    "Inventory_Health_Alerts.csv": (
        "date_key", "product_key", "sku", "product_name", "category", "matrix_segment",
        "current_stock", "avg_daily_demand", "safety_stock", "reorder_point", "needs_reorder",
        "alert_level", "days_until_stockout", "recommended_reorder_qty",
    ),
    "Historical_Demand_Daily.csv": (
        "date_key", "order_date", "sku", "product_name", "platform", "units_sold", "data_origin", "source_dataset",
    ),
}


DATASET_QUERIES = {
    "Dim_Dates.csv": """
        SELECT date_key, full_date, day_of_week, day_name, month, month_name,
               quarter, year, is_weekend, is_mega_sale
        FROM Dim_Dates
        ORDER BY full_date
    """,
    "Dim_Products.csv": """
        SELECT p.product_key, p.sku, p.product_name, p.category,
               COALESCE(m.avg_daily_demand, 0) AS base_demand,
               COALESCE(m.std_daily_demand, 0) AS sigma,
               COALESCE(m.matrix_segment, 'NA') AS matrix_segment
        FROM Dim_Products p
        LEFT JOIN vw_powerbi_abc_xyz_matrix m ON m.sku = p.sku
        ORDER BY p.product_key
    """,
    "Dim_Geography.csv": """
        SELECT g.geo_key, g.state, g.region,
               COALESCE(SUM(f.buyer_total_amount), 0) AS total_revenue,
               COALESCE(SUM(f.quantity), 0) AS total_units,
               COUNT(DISTINCT (f.platform, f.order_id))
                   FILTER (WHERE f.order_fact_id IS NOT NULL) AS total_orders
        FROM Dim_Geography g
        LEFT JOIN Fact_Orders f
               ON f.geo_key = g.geo_key AND f.is_cancelled = FALSE
        GROUP BY g.geo_key, g.state, g.region
        HAVING COUNT(f.order_fact_id) > 0
        ORDER BY total_revenue DESC
    """,
    "Fact_Orders_Summary.csv": """
        SELECT d.date_key, s.order_date, s.platform, s.total_orders,
               s.total_units_sold AS units_sold, s.gross_revenue, s.discounts,
               s.total_revenue AS net_revenue, s.average_order_value AS aov
        FROM vw_powerbi_executive_summary s
        JOIN Dim_Dates d ON d.full_date = s.order_date
        ORDER BY s.order_date, s.platform
    """,
    "Forecast_vs_Actual.csv": """
        SELECT date_key, product_key, date, sku, product_name, category, matrix_segment,
               actual_demand, forecast_demand, lower_bound, upper_bound,
               absolute_error, squared_error, model_name, model_version,
               model_source, forecast_generated_at, data_origin, source_datasets, actual_complete
        FROM vw_powerbi_forecast_vs_actual
        ORDER BY date, sku
    """,
    "Inventory_Health_Alerts.csv": """
        SELECT date_key, product_key, sku, product_name, category, matrix_segment,
               current_stock, avg_daily_demand, safety_stock, reorder_point,
               needs_reorder, alert_level, days_until_stockout, recommended_reorder_qty
        FROM vw_powerbi_inventory_health
        ORDER BY CASE alert_level WHEN 'CRITICAL' THEN 1 WHEN 'WARNING' THEN 2 ELSE 3 END,
                 days_until_stockout
    """,
    "Historical_Demand_Daily.csv": """
        SELECT d.date_key, h.create_time::DATE AS order_date, h.sku,
               MAX(h.product_name) AS product_name, h.platform, SUM(h.quantity) AS units_sold,
               h.data_origin, h.source_dataset
        FROM Fact_Historical_Order_Lines h
        JOIN Dim_Dates d ON d.full_date = h.create_time::DATE
        WHERE h.is_cancelled = FALSE
        GROUP BY d.date_key, h.create_time::DATE, h.sku, h.platform, h.data_origin, h.source_dataset
        ORDER BY order_date, h.sku
    """,
}


def _database_url() -> str:
    return (
        f"postgresql://{os.getenv('POSTGRES_USER', 'ecom')}:{os.getenv('POSTGRES_PASSWORD', 'ecom_password')}"
        f"@{os.getenv('POSTGRES_HOST', 'localhost')}:{os.getenv('POSTGRES_PORT', '5432')}"
        f"/{os.getenv('POSTGRES_DB', 'ecom_warehouse')}"
    )


def split_sql_statements(script: str) -> list[str]:
    """Tách tệp SQL thành từng câu lệnh theo dấu chấm phẩy.

    Bỏ comment "--" trước khi tách, và không tách ở dấu chấm phẩy nằm trong chuỗi '...'.
    Trước đây tệp bị cắt theo mọi dấu chấm phẩy, nên chỉ cần một comment có dấu này là
    pipeline-worker không khởi động được (lỗi "can't execute an empty query").
    """
    statements: list[str] = []
    current: list[str] = []
    i, n = 0, len(script)
    in_string = False
    while i < n:
        ch = script[i]
        if in_string:
            current.append(ch)
            if ch == "'":
                # Hai dấu nháy liền nhau là dấu nháy thật trong chuỗi, chưa đóng chuỗi.
                if i + 1 < n and script[i + 1] == "'":
                    current.append("'")
                    i += 1
                else:
                    in_string = False
        elif ch == "'":
            in_string = True
            current.append(ch)
        elif ch == "-" and script.startswith("--", i):
            # Bỏ phần comment tới hết dòng, giữ ký tự xuống dòng.
            end = script.find("\n", i)
            i = n if end == -1 else end
            continue
        elif ch == ";":
            statement = "".join(current).strip()
            if statement:
                statements.append(statement)
            current = []
        else:
            current.append(ch)
        i += 1
    tail = "".join(current).strip()
    if tail:
        statements.append(tail)
    return statements


def _install_views(conn: Any) -> None:
    from sqlalchemy import text
    sql_path = os.path.join(os.path.dirname(__file__), "views_for_powerbi.sql")
    with open(sql_path, "r", encoding="utf-8") as sql_file:
        script = sql_file.read()
    # Tệp view chỉ gồm các câu CREATE OR REPLACE VIEW độc lập; chạy từng câu một để chạy được với SQLAlchemy 2.x.
    for statement in split_sql_statements(script):
        conn.execute(text(statement))


def _query(conn: Any, sql: str) -> list[dict[str, Any]]:
    from sqlalchemy import text

    return [dict(row) for row in conn.execute(text(sql)).mappings().all()]


def _write_csv(path: str, columns: Sequence[str], rows: Iterable[dict[str, Any]]) -> int:
    count = 0
    fd, temporary = tempfile.mkstemp(prefix=".powerbi-", suffix=".tmp", dir=os.path.dirname(os.path.abspath(path)))
    try:
        with os.fdopen(fd, "w", newline="", encoding="utf-8-sig") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=columns, extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                writer.writerow(row)
                count += 1
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
    return count


def export_powerbi_data(output_dir: str | None = None, *, install_views: bool = True) -> str:
    """Đọc kho PostgreSQL và ghi lại các tệp CSV cho Power BI."""
    try:
        from dotenv import load_dotenv
        from sqlalchemy import create_engine
    except ImportError as exc:
        raise RuntimeError("Cần cài dependencies của warehouse/serving để xuất dữ liệu Power BI.") from exc

    load_dotenv()
    out_dir = os.path.abspath(output_dir or os.path.join(os.path.dirname(__file__), "data"))
    os.makedirs(out_dir, exist_ok=True)
    engine = create_engine(_database_url(), pool_pre_ping=True, connect_args={"connect_timeout": 3})

    queries = DATASET_QUERIES

    try:
        with engine.begin() as conn:
            if install_views:
                _install_views(conn)
            datasets = {name: _query(conn, sql) for name, sql in queries.items()}
    except Exception as exc:
        raise RuntimeError(
            "Không thể xuất Power BI từ Data Warehouse. Hãy khởi động PostgreSQL, chạy "
            "`python scripts/init_warehouse.py`, nạp dữ liệu ETL/đơn hàng và kiểm tra "
            "Fact_Forecast_Predictions đã được tạo. Không có dữ liệu mô phỏng thay thế."
        ) from exc
    finally:
        engine.dispose()

    if not datasets["Fact_Orders_Summary.csv"] and not datasets["Historical_Demand_Daily.csv"]:
        raise RuntimeError(
            "Data Warehouse chưa có đơn hàng hợp lệ trong Fact_Orders hoặc Fact_Historical_Order_Lines."
        )

    logger.info("Đang ghi dữ liệu Power BI lấy từ PostgreSQL vào %s", out_dir)
    for filename, rows in datasets.items():
        count = _write_csv(os.path.join(out_dir, filename), DATASETS[filename], rows)
        logger.info("Đã xuất %s (%d dòng)", filename, count)

    if not datasets["Forecast_vs_Actual.csv"]:
        logger.warning(
            "Chưa có forecast ML được lưu. Hãy gọi /predict/demand với model thật và lịch sử warehouse; "
            "WAPE/accuracy sẽ có dữ liệu sau khi các ngày mục tiêu kết thúc."
        )
    return out_dir


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Export optional PostgreSQL CSV backups")
    parser.add_argument("--no-install-views", action="store_true",
                        help="Use views already installed by pipeline-worker")
    args = parser.parse_args()
    export_powerbi_data(install_views=not args.no_install_views)
