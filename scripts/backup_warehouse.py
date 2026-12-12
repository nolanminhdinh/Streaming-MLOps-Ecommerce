"""Sao lưu PostgreSQL (kho dữ liệu và danh mục mô hình MLflow) ra thư mục backups/ (không đưa lên Git) và kiểm tra bản sao khôi phục được.

    python scripts/backup_warehouse.py                    # sao lưu, đọc lại mục lục bản sao
    python scripts/backup_warehouse.py --verify           # thêm: khôi phục vào CSDL tạm, so số dòng, rồi xóa CSDL tạm

Không gồm tệp trong MinIO (tệp thô và tệp mô hình).
Chạy được khi hệ thống đang hoạt động: pg_dump đọc một ảnh chụp nhất quán và không khóa ghi. Script không tự
khôi phục đè lên kho đang dùng; cách khôi phục nằm ở docs/05-how-to-run/core-pipeline.md.
"""
import argparse
from datetime import datetime
import os
from pathlib import Path
import subprocess
import sys

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
CONTAINER = "postgres"
CHECK_DATABASE = "restore_check"
WAREHOUSE_TABLES = ("public.fact_orders", "public.fact_inventory_daily", "public.fact_forecast_predictions",
                    "public.fact_historical_order_lines", "public.warehouse_daily_coverage",
                    "mart.fact_sales_line", "mart.fact_replenishment_daily")
MLFLOW_TABLES = ("public.runs", "public.metrics", "public.model_versions")


def docker(*args, **kwargs):
    return subprocess.run(["docker", "exec", *args], check=True, **kwargs)


def psql(user, database, sql):
    return docker(CONTAINER, "psql", "-U", user, "-d", database, "-v", "ON_ERROR_STOP=1", "-At", "-c", sql,
                  capture_output=True, text=True, encoding="utf-8").stdout.strip()


def counts(user, database, tables):
    return {table: int(psql(user, database, f"SELECT COUNT(*) FROM {table}")) for table in tables}


def verify(user, path, before):
    """Khôi phục vào CSDL tạm có tên riêng; chỉ xóa đúng CSDL do lượt này tạo ra."""
    temporary = f"{CHECK_DATABASE}_{datetime.now():%Y%m%d%H%M%S}"
    psql(user, "postgres", f'CREATE DATABASE "{temporary}"')
    try:
        with open(path, "rb") as handle:
            docker("-i", CONTAINER, "pg_restore", "-U", user, "-d", temporary, "--exit-on-error", "--no-owner", stdin=handle)
        restored = counts(user, temporary, before)
    finally:
        psql(user, "postgres", f'DROP DATABASE "{temporary}"')
    # Kho có thể nhận thêm dòng giữa lúc đếm và lúc dump, nên bản sao chỉ được phép bằng hoặc nhiều hơn.
    short = {t: (before[t], restored[t]) for t in before if restored[t] < before[t]}
    if short:
        raise SystemExit(f"Bản sao thiếu dòng (trước, khôi phục): {short}")
    return restored


def backup(user, database, tables, folder, stamp, check):
    path = folder / f"{database}-{stamp}.dump"
    partial = path.with_suffix(".partial")
    before = counts(user, database, tables)
    try:
        with open(partial, "wb") as handle:
            docker(CONTAINER, "pg_dump", "-U", user, "-d", database, "-Fc", stdout=handle)
        with open(partial, "rb") as handle:
            docker("-i", CONTAINER, "pg_restore", "--list", stdin=handle, stdout=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        partial.unlink(missing_ok=True)
        raise
    partial.replace(path)
    print(f"Đã sao lưu: {path} ({path.stat().st_size / 1e6:.1f} MB)")
    if check:
        for table, rows in verify(user, path, before).items():
            print(f"  {table}: {rows} dòng khôi phục, {before[table]} dòng trước khi sao lưu")
        print("  Khôi phục thử: ĐẠT")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default=str(ROOT / "backups"), help="Thư mục lưu bản sao")
    parser.add_argument("--verify", action="store_true", help="Khôi phục thử vào CSDL tạm rồi so số dòng")
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    load_dotenv(ROOT / ".env")
    user, folder, stamp = os.getenv("POSTGRES_USER", "ecom"), Path(args.out), f"{datetime.now():%Y%m%d-%H%M%S}"
    folder.mkdir(parents=True, exist_ok=True)
    backup(user, os.getenv("POSTGRES_DB", "ecom_warehouse"), WAREHOUSE_TABLES, folder, stamp, args.verify)
    backup(user, "mlflow", MLFLOW_TABLES, folder, stamp, args.verify)
    return 0


if __name__ == "__main__":
    sys.exit(main())
