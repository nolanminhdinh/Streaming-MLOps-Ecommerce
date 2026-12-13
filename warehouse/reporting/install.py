"""Cài lớp view báo cáo (schema `bi`) bằng cách chạy tệp bi_schema.sql.

Phải chạy sau khi các view nguồn ở schema public đã được cài (powerbi/export_powerbi_dataset.py).
"""
from pathlib import Path


def install_bi_schema(conn):
    """Chạy toàn bộ bi_schema.sql trên kết nối đang mở (tạo lại các view, không xóa dữ liệu)."""
    conn.exec_driver_sql(Path(__file__).with_name('bi_schema.sql').read_text(encoding='utf-8'))
