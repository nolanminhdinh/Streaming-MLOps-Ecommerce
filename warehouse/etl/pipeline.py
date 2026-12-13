"""Điều phối một mẻ ETL: kho thô MinIO -> chuẩn hóa -> kiểm định -> kho dữ liệu PostgreSQL.

Bốn bước của một mẻ:
  1. EXTRACT    đọc các tệp Parquet đơn hàng từ MinIO (extract.py).
  2. TRANSFORM  đưa đơn Shopee và TikTok về cùng cấu trúc, đổi kiểu và giờ (transform.py).
  3. VALIDATE   kiểm định từng dòng (data_validation.py), tách đơn trùng mã (identity.py), bỏ dòng
                trùng, lưu dòng bị từ chối vào khu cách ly (quarantine.py), rồi kiểm tra đối soát:
                số dòng thô = số dòng hợp lệ + số dòng trùng + số dòng bị cách ly.
  4. LOAD       ghi dòng hợp lệ vào bảng chiều và Fact_Orders (load.py).
Kết quả là một dict thống kê (mã mẻ, số dòng từng bước, mã lỗi, độ trễ...); worker lưu dict này
thành tệp data/pipeline/runs/<mã mẻ>.json để cổng điều hành và báo cáo dùng lại.

Bình thường hàm run_etl_pipeline được scripts/run_pipeline_worker.py gọi cho các tệp mới. Chạy tay
(chỉ khi pipeline-worker KHÔNG chạy, nếu không sẽ làm hỏng đối soát):
  python warehouse/etl/pipeline.py --date 2026-09-24   # chỉ các tệp của một ngày
  python warehouse/etl/pipeline.py --dry-run           # chạy thử, không ghi vào kho
  python warehouse/etl/pipeline.py --all-dates         # mọi tệp trên MinIO
"""

import argparse
import logging
import os
import sys
import time
import uuid
from datetime import datetime
from typing import Optional

import pandas as pd

# Thêm thư mục gốc dự án vào đường dẫn tìm module để import được gói warehouse khi chạy trực tiếp.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from warehouse.etl.extract import build_minio_client, extract_orders
from warehouse.etl.transform import BUSINESS_TZ, unify_schema, clean_data, deduplicate_lines
from warehouse.etl.quarantine import persist_quarantine
from warehouse.etl.data_validation import DataValidator
from warehouse.etl.identity import CONFLICT_REASON, split_identity_conflicts, stored_create_times
from warehouse.etl.load import get_engine, load
from warehouse.etl.observability import latency_summary, object_accounting

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("etl.pipeline")


def run_etl_pipeline(
    target_date: Optional[datetime] = None,
    dry_run: bool = False,
    batch_size: int = 1000,
    object_names: Optional[list[str]] = None,
) -> dict:
    """Chạy trọn một mẻ ETL và trả về dict thống kê.

    Tham số:
        target_date: chỉ xử lý tệp của ngày này (None = mọi tệp tìm thấy).
        dry_run: True thì dừng sau bước kiểm định, không ghi gì vào kho và khu cách ly.
        batch_size: số dòng mỗi lượt ghi vào PostgreSQL.
        object_names: danh sách tệp cụ thể cần xử lý (worker truyền các tệp mới); có thì bỏ qua target_date.
    Trạng thái trả về: SUCCESS, NO_DATA (không có tệp), EMPTY_CLEAN_DATA (không có dòng hợp lệ),
    DRY_RUN_SUCCESS. Lỗi đọc/ghi thì báo lỗi ra ngoài để worker không đánh dấu tệp là đã xong.
    """
    start_time = time.time()
    logger.info("╔" + "═" * 58 + "╗")
    logger.info("║         BẮT ĐẦU CHU TRÌNH ETL: DATA LAKE → STAR SCHEMA    ║")
    logger.info("╚" + "═" * 58 + "╝")
    date_str = target_date.strftime("%Y-%m-%d") if target_date else "ALL AVAILABLE"
    logger.info("Target Date: %s | Dry Run: %s | Batch Size: %d", date_str, dry_run, batch_size)

    # Mã mẻ = thời điểm bắt đầu (giờ Việt Nam) + chuỗi ngẫu nhiên, ví dụ 20261213T140405-3a31...
    stats = {
        "run_id": pd.Timestamp.now(tz=BUSINESS_TZ).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex,
        "status": "FAILED",
        "target_date": date_str,
        "raw_records": 0,
        "unified_records": 0,
        "clean_records": 0,
        "quarantined_records": 0,
        "loaded_records": 0,
        "elapsed_seconds": 0.0,
    }

    # ─────────────────────────────────────────────────────────
    # BƯỚC 1: EXTRACT TỪ MINIO
    # ─────────────────────────────────────────────────────────
    logger.info("─── BƯỚC 1/4: EXTRACT ───")
    try:
        minio_client = build_minio_client()
        raw_df = extract_orders(minio_client, target_date=target_date, **({"object_names": object_names} if object_names is not None else {}))
        stats["raw_records"] = len(raw_df)
    except Exception as e:
        logger.error("Lỗi khi kết nối hoặc trích xuất từ MinIO: %s", e)
        raise

    if raw_df.empty:
        logger.warning("Không tìm thấy dữ liệu Parquet nào trên MinIO cho ngày: %s", date_str)
        stats["status"] = "NO_DATA"
        stats["elapsed_seconds"] = round(time.time() - start_time, 2)
        return stats

    logger.info("✓ Extract thành công: %d records thô", len(raw_df))

    # ─────────────────────────────────────────────────────────
    # BƯỚC 2: TRANSFORM & CLEAN
    # ─────────────────────────────────────────────────────────
    logger.info("─── BƯỚC 2/4: TRANSFORM ───")
    unified_df = unify_schema(raw_df)
    stats["unified_records"] = len(unified_df)
    logger.info("✓ Unify schema (Shopee + TikTok): %d records", len(unified_df))

    # Chỉ chuẩn hóa, chưa bỏ dòng nào: mọi dòng phải qua kiểm định trước để dòng sai được cách ly kèm lý do.
    transformed_df, quality_report = clean_data(unified_df, return_report=True, preserve_invalid=True)
    logger.info(
        "✓ Clean data hoàn tất: %d records giữ lại (%d duplicate bị loại)",
        len(transformed_df), quality_report.get("duplicates_removed", 0),
    )

    # ─────────────────────────────────────────────────────────
    # BƯỚC 3: DATA VALIDATION & QUALITY ASSURANCE
    # ─────────────────────────────────────────────────────────
    logger.info("─── BƯỚC 3/4: VALIDATE ───")
    validator = DataValidator()
    clean_df, quarantine_df, val_report = validator.validate(transformed_df)
    val_report.print_summary()
    # Hai đơn khác nhau dùng chung mã (khác create_time) bị cách ly, thay vì bị gộp làm một khi ghi.
    clean_df, conflict_df = split_identity_conflicts(clean_df, lookup=stored_create_times)
    if not conflict_df.empty:
        quarantine_df = pd.concat([quarantine_df, conflict_df], ignore_index=True)
        val_report.error_counts[CONFLICT_REASON] = len(conflict_df)
        logger.warning("Cách ly %d dòng: mã đơn đã thuộc về đơn khác (%s).", len(conflict_df), CONFLICT_REASON)
    # Sau kiểm định mới bỏ dòng trùng (giữ bản cập nhật mới nhất của mỗi dòng hàng).
    valid_before_dedupe = clean_df
    clean_df, duplicates = deduplicate_lines(clean_df)
    stats["duplicates_removed"] = duplicates
    stats["validation_errors"] = val_report.error_counts
    stats["quarantine_object"] = None
    if not dry_run:
        # Lưu dòng bị từ chối lên MinIO. Lưu lỗi thì báo lỗi ra ngoài: không được báo SUCCESS khi chưa lưu
        # được bằng chứng của các dòng bị từ chối.
        stats["quarantine_object"] = persist_quarantine(minio_client, quarantine_df, stats["run_id"])

    stats["clean_records"] = len(clean_df)
    stats["quarantined_records"] = len(quarantine_df)
    stats["contract"] = "ecommerce.orders/1.0"
    stats["object_accounting"] = object_accounting(raw_df, valid_before_dedupe, clean_df, quarantine_df)
    # Đối soát: mọi dòng thô phải nằm ở đúng một trong ba nhóm (hợp lệ, trùng, bị cách ly); lệch là lỗi.
    stats["accounted_records"] = len(clean_df) + duplicates + len(quarantine_df)
    if stats["accounted_records"] != stats["raw_records"]:
        raise RuntimeError("ETL accounting mismatch: raw != valid + duplicates + rejected")

    if not quarantine_df.empty:
        logger.warning(
            "CẢNH BÁO: Đã cách ly %d bản ghi không đạt chuẩn chất lượng dữ liệu.",
            len(quarantine_df),
        )

    # ─────────────────────────────────────────────────────────
    # BƯỚC 4: LOAD VÀO POSTGRESQL (STAR SCHEMA)
    # ─────────────────────────────────────────────────────────
    logger.info("─── BƯỚC 4/4: LOAD ───")
    if dry_run:
        logger.info("DRY-RUN: Bỏ qua nạp vào PostgreSQL. Dữ liệu sạch: %d records.", len(clean_df))
        stats["loaded_records"] = 0
        stats["status"] = "DRY_RUN_SUCCESS"
    else:
        if clean_df.empty:
            logger.warning("Không có bản ghi hợp lệ nào để nạp vào PostgreSQL.")
            stats["status"] = "EMPTY_CLEAN_DATA"
        else:
            try:
                load_result = load(clean_df, batch_size=batch_size)
                loaded_count = load_result.get("rows_loaded", 0)
                stats["loaded_records"] = loaded_count
                stats["status"] = "SUCCESS"
                logger.info("✓ Nạp thành công %d Fact_Orders vào PostgreSQL", loaded_count)
            except Exception as e:
                logger.error("Lỗi nạp dữ liệu vào PostgreSQL: %s", e)
                stats["status"] = "LOAD_ERROR"
                raise

    # Độ trễ của mẻ: từ lúc consumer nhận bản tin đến bây giờ (lúc mẻ ghi xong).
    finished_at = pd.Timestamp.now(tz="UTC")
    stats["completed_at"] = finished_at.isoformat()
    stats["ingest_to_warehouse_seconds"] = latency_summary(raw_df, finished_at) if not dry_run else None
    stats["elapsed_seconds"] = round(time.time() - start_time, 2)
    logger.info("═" * 60)
    logger.info("  KẾT THÚC CHU TRÌNH ETL — Trạng thái: %s", stats["status"])
    logger.info("  Thời gian thực thi: %.2f giây", stats["elapsed_seconds"])
    logger.info("  Thống kê: Raw=%d → Clean=%d → Loaded=%d | Quarantined=%d",
                stats["raw_records"], stats["clean_records"],
                stats["loaded_records"], stats["quarantined_records"])
    logger.info("═" * 60)

    return stats


def main():
    """Chạy tay một mẻ ETL từ dòng lệnh, có giữ khóa pipeline_lock để không chạy chồng với tác vụ khác."""
    parser = argparse.ArgumentParser(description="ETL Pipeline: MinIO → PostgreSQL")
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Ngày cần xử lý định dạng YYYY-MM-DD (Mặc định: hôm nay theo BUSINESS_TZ)",
    )
    parser.add_argument(
        "--all-dates",
        action="store_true",
        help="Xử lý toàn bộ các ngày có trong Data Lake",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Chạy Extract, Transform, Validate mà không nạp vào PostgreSQL",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Kích thước batch khi insert vào Fact_Orders (mặc định 1000)",
    )

    args = parser.parse_args()

    target_date = None
    if args.date:
        try:
            target_date = datetime.strptime(args.date, "%Y-%m-%d")
        except ValueError:
            logger.error("Định dạng ngày không hợp lệ. Vui lòng dùng YYYY-MM-DD")
            sys.exit(1)
    elif not args.all_dates:
        # Không chọn ngày thì lấy hôm nay theo giờ Việt Nam (khớp cách consumer chia thư mục trên MinIO).
        target_date = pd.Timestamp.now(tz=BUSINESS_TZ).to_pydatetime()

    try:
        from warehouse.etl.coordination import pipeline_lock
        engine = get_engine()
        try:
            with pipeline_lock(engine):
                stats = run_etl_pipeline(target_date=target_date, dry_run=args.dry_run, batch_size=args.batch_size)
        finally:
            engine.dispose()
        if stats["status"] in ("SUCCESS", "DRY_RUN_SUCCESS"):
            sys.exit(0)
        else:
            sys.exit(0 if stats["status"] == "NO_DATA" else 1)
    except Exception as exc:
        logger.exception("Pipeline thất bại với ngoại lệ: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
