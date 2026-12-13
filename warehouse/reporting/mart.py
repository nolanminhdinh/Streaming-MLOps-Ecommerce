"""Cài đặt và làm mới data mart star schema (schema `mart`) cho báo cáo quản lý.

Data mart là các bảng thật (không phải view) trong schema `mart`, sao chép và tổng hợp từ kho chính,
dành riêng cho báo cáo Power BI và trang Tổng quan của cổng điều hành.
    python -m warehouse.reporting.mart            # cài đặt (không xóa dữ liệu) + làm mới gia tăng
    python -m warehouse.reporting.mart --full     # cài đặt + nạp lại toàn bộ fact (giữ lịch sử đề xuất)

"Làm mới gia tăng" nghĩa là chỉ chép những dòng mới hoặc vừa đổi kể từ lần trước. Worker gọi làm mới
sau mỗi chu kỳ ETL; batch-forecaster gọi sau mỗi lượt dự báo. Hàm SQL mart.refresh() tự lấy khóa
advisory nên hai nơi gọi không chạy chồng lên nhau.
"""
import argparse
import json
from pathlib import Path
import sys

from sqlalchemy import text

ROOT = Path(__file__).resolve().parents[2]
DDL = ROOT / "warehouse/ddl/05_mart_star_schema.sql"
FUNCTION = Path(__file__).with_name("mart_refresh.sql")
REFRESH_LOCK = 2026111601   # cùng số khóa mà hàm mart.refresh() lấy


def install_mart(conn):
    """Tạo schema mart, các bảng, dòng "Không xác định" và hàm làm mới; chạy lại nhiều lần vẫn an toàn.

    Lấy khóa làm mới TRƯỚC khi chạy lệnh tạo bảng: lệnh tạo bảng/chỉ mục (kể cả CREATE INDEX IF NOT EXISTS)
    khóa bảng; nếu cùng lúc một lượt làm mới khác đang giữ khóa advisory và chờ ghi bảng đó thì hai bên
    chờ nhau mãi (deadlock, đã gặp ngày 16/11/2026).
    """
    conn.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": REFRESH_LOCK})
    conn.exec_driver_sql(DDL.read_text(encoding="utf-8"))
    conn.exec_driver_sql(FUNCTION.read_text(encoding="utf-8"))


def refresh_mart(conn, full: bool = False) -> dict:
    """Gọi hàm SQL mart.refresh(); full=True thì nạp lại toàn bộ. Trả về số dòng đã làm mới của từng bảng."""
    stats = conn.execute(text("SELECT mart.refresh(:full)"), {"full": full}).scalar_one()
    return stats if isinstance(stats, dict) else json.loads(stats)


def main():
    """Chạy từ dòng lệnh: cài đặt mart rồi làm mới (gia tăng, hoặc toàn bộ nếu có --full)."""
    sys.path.insert(0, str(ROOT))
    from warehouse.etl.load import get_engine
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--full", action="store_true", help="Nạp lại toàn bộ fact (giữ fact_replenishment_daily)")
    args = parser.parse_args()
    engine = get_engine()
    try:
        with engine.begin() as conn:
            install_mart(conn)
        with engine.begin() as conn:
            print(json.dumps(refresh_mart(conn, args.full), ensure_ascii=False))
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
