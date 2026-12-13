"""Consumer tồn kho: đọc ảnh chụp tồn kho từ Kafka và ghi thẳng vào kho dữ liệu PostgreSQL.

Vị trí trong luồng: producer.py (hoặc cổng điều hành) -> Kafka topic `inventory.logs` -> tệp này
-> bảng `Fact_Inventory_Daily`. Khác với đơn hàng, tồn kho không đi qua MinIO vì mỗi bản tin
đã là trạng thái cuối cùng của một SKU, chỉ cần kiểm tra rồi ghi.

Quy tắc ghi:
  - Mỗi SKU chỉ có 1 dòng cho mỗi ngày. Ảnh chụp mới hơn trong cùng ngày ghi đè ảnh cũ,
    nên bảng luôn là tồn kho mới nhất; ảnh chụp CŨ HƠN đến muộn thì bị bỏ qua.
    Bảng này là nguồn "tồn kho hiện tại" cho API /inventory/reorder-alert và đề xuất đặt hàng.
  - Bản tin sai (thiếu SKU, số âm, thời gian không đọc được...) được đưa vào khu cách ly trên
    MinIO (quarantine/inventory) kèm lý do, không ghi vào kho.
  - Chỉ báo Kafka "đã đọc xong" sau khi giao dịch PostgreSQL thành công. Nếu đọc lại một bản tin
    thì kết quả vẫn như cũ (ghi lại cùng giá trị), nên không sinh dòng trùng.

Chạy riêng: python ingestion/consumer_inventory_to_postgres.py (thường do pipeline-worker khởi động).
"""

import json
import logging
import os
import signal
import sys
import time
import uuid

import pandas as pd
from dotenv import load_dotenv
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from sqlalchemy import text

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from warehouse.etl.load import get_engine, ensure_dim_dates, _clean_val  # noqa: E402
from warehouse.etl.extract import build_minio_client  # noqa: E402
from warehouse.etl.quarantine import persist_quarantine  # noqa: E402
from ingestion.consumer_to_minio import decode_event  # noqa: E402

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS_HOST", "localhost:29092")
TOPIC_INVENTORY = os.getenv("KAFKA_TOPIC_INVENTORY", "inventory.logs")
BUSINESS_TZ = os.getenv("BUSINESS_TZ", "Asia/Ho_Chi_Minh")
# Ghi một lượt khi gom đủ 200 bản tin hoặc sau 10 giây.
BATCH_SIZE = int(os.getenv("INVENTORY_CONSUMER_BATCH_SIZE", "200"))
BATCH_TIMEOUT_SEC = int(os.getenv("INVENTORY_CONSUMER_BATCH_TIMEOUT", "10"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("kafka-consumer-inventory")

_running = True


def _signal_handler(sig, frame):
    """Được gọi khi nhận tín hiệu dừng: hạ cờ _running để vòng lặp ghi nốt rồi thoát."""
    global _running
    logger.info("Nhận tín hiệu dừng (%s), đang ghi batch cuối...", sig)
    _running = False


def build_consumer(retries: int = 5, retry_delay: float = 3.0) -> KafkaConsumer:
    """Kết nối Kafka để đọc topic tồn kho (nhóm đọc inventory-postgres-writer-group, tự commit sau khi ghi DB)."""
    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                TOPIC_INVENTORY,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_deserializer=decode_event,
                auto_offset_reset="earliest",
                group_id="inventory-postgres-writer-group",
                enable_auto_commit=False,
                consumer_timeout_ms=1000,
            )
            logger.info("Kết nối Kafka Consumer thành công: %s", KAFKA_BOOTSTRAP_SERVERS)
            return consumer
        except KafkaError as e:
            logger.warning("Kafka chưa sẵn sàng (lần %d/%d): %s", attempt, retries, e)
            time.sleep(retry_delay)
    raise ConnectionError(f"Không thể kết nối Kafka sau {retries} lần thử: {KAFKA_BOOTSTRAP_SERVERS}")


def prepare_snapshots(records: list[dict]) -> pd.DataFrame:
    """Kiểm tra và chuẩn hóa một nhóm ảnh chụp tồn kho trước khi ghi.

    - Bắt buộc có sku, loaded_at (lúc chụp) và stock_on_hand; chuỗi không được dài hơn cột trong kho.
    - Các cột số lượng phải là số nguyên không âm; lead_time_days tối thiểu 1 ngày.
    - Đổi lúc chụp sang giờ Việt Nam để lấy ngày; trong cùng một (SKU, ngày) chỉ giữ ảnh chụp mới nhất.
    Dữ liệu sai thì báo ValueError (nơi gọi sẽ đưa bản tin vào khu cách ly).
    """
    df = pd.DataFrame(records)
    if df.empty:
        return pd.DataFrame()
    if not {"sku", "loaded_at", "stock_on_hand"}.issubset(df.columns):
        raise ValueError("Inventory snapshot requires sku, loaded_at and stock_on_hand")
    # Độ dài tối đa theo cột trong bảng của kho.
    for column, limit in (("sku", 50), ("product_name", 500), ("category", 100)):
        if column in df and df[column].dropna().astype(str).str.len().gt(limit).any():
            raise ValueError(f"Inventory field exceeds warehouse limit: {column}")

    ts = pd.to_datetime(df["loaded_at"], format="mixed", errors="coerce", utc=True)
    if ts.isna().any() or df["sku"].isna().any() or df["sku"].astype(str).str.strip().eq("").any():
        raise ValueError("Inventory snapshot has invalid sku or loaded_at; offset must not be committed")
    # stock_on_hand luôn phải hợp lệ; các cột còn lại được phép bỏ trống, nhưng nếu có thì phải hợp lệ.
    for column in ("stock_on_hand", "safety_stock", "reorder_point", "incoming_stock", "lead_time_days"):
        if column in df:
            numbers = pd.to_numeric(df[column], errors="coerce")
            supplied = df[column].notna() if column != "stock_on_hand" else pd.Series(True, index=df.index)
            invalid = numbers.isna() | (numbers < 0) | (numbers > 2_147_483_647) | (numbers % 1 != 0)
            if column == "lead_time_days":
                invalid = invalid | (numbers < 1)
            if (supplied & invalid).any():
                raise ValueError(f"Invalid nonnegative integer inventory field: {column}")
            df[column] = numbers
    if "restock_eta" in df:
        eta = pd.to_datetime(df["restock_eta"], format="mixed", errors="coerce", utc=True)
        if (df["restock_eta"].notna() & eta.isna()).any():
            raise ValueError("Invalid inventory restock_eta")
        df["restock_eta"] = eta
    df["snapshot_ts"] = ts.dt.tz_convert(BUSINESS_TZ)
    df["snapshot_date"] = df["snapshot_ts"].dt.date

    df = (
        df.dropna(subset=["sku"])
        .sort_values("snapshot_ts")
        .drop_duplicates(subset=["sku", "snapshot_date"], keep="last")
    )
    return df


def upsert_inventory(engine, df: pd.DataFrame) -> int:
    """Ghi các ảnh chụp đã kiểm tra vào kho trong một giao dịch; trả về số dòng thực sự được ghi.

    Thêm SKU mới vào Dim_Products nếu chưa có, rồi chèn hoặc cập nhật Fact_Inventory_Daily theo
    (sản phẩm, ngày). Chỉ cập nhật khi ảnh chụp mới có thời điểm chụp không cũ hơn dòng đang có.
    """
    if df.empty:
        return 0

    products = [
        {
            "sku": str(r["sku"]),
            "name": _clean_val(r.get("product_name"), str(r["sku"])),
            "cat": _clean_val(r.get("category"), "Chung"),
        }
        for r in df[["sku", "product_name", "category"]].to_dict(orient="records")
    ] if {"product_name", "category"}.issubset(df.columns) else [
        {"sku": str(s), "name": str(s), "cat": "Chung"} for s in df["sku"].unique()
    ]

    rows = [
        {
            "sku": str(r["sku"]),
            "full_date": r["snapshot_date"],
            "snapshot_at": r["snapshot_ts"].to_pydatetime(),
            "stock": int(r.get("stock_on_hand") or 0),
            "ss": int(r["safety_stock"]) if pd.notna(r.get("safety_stock")) else None,
            "rop": int(r["reorder_point"]) if pd.notna(r.get("reorder_point")) else None,
            "lead": int(r["lead_time_days"]) if pd.notna(r.get("lead_time_days")) else None,
            "incoming": int(r["incoming_stock"]) if pd.notna(r.get("incoming_stock")) else None,
            "eta": r["restock_eta"].to_pydatetime() if pd.notna(r.get("restock_eta")) else None,
        }
        for r in df.to_dict(orient="records")
    ]

    with engine.begin() as conn:
        ensure_dim_dates(conn, df["snapshot_date"].tolist())
        # SKU chưa từng có đơn hàng vẫn cần một dòng trong Dim_Products (để có product_key) mới lưu được tồn kho.
        conn.execute(text("""
            INSERT INTO Dim_Products (sku, product_name, category)
            VALUES (:sku, :name, :cat)
            ON CONFLICT (sku) DO NOTHING
        """), products)

        # Chèn mới, hoặc nếu (sản phẩm, ngày) đã có thì cập nhật. Điều kiện WHERE ở cuối ngăn ảnh chụp cũ
        # đến muộn ghi đè ảnh chụp mới hơn.
        result = conn.execute(text("""
            INSERT INTO Fact_Inventory_Daily (product_key, date_key, stock_on_hand, safety_stock, reorder_point, snapshot_at,
                                              lead_time_days, incoming_stock, restock_eta)
            SELECT p.product_key, d.date_key, v.stock, v.ss, v.rop, v.snapshot_at, v.lead, v.incoming, v.eta
            FROM (VALUES (:sku, CAST(:full_date AS DATE), :stock, CAST(:ss AS INTEGER), CAST(:rop AS INTEGER), CAST(:snapshot_at AS TIMESTAMPTZ),
                          CAST(:lead AS INTEGER), CAST(:incoming AS INTEGER), CAST(:eta AS TIMESTAMPTZ)))
                 AS v(sku, full_date, stock, ss, rop, snapshot_at, lead, incoming, eta)
            JOIN Dim_Products p ON p.sku = v.sku
            JOIN Dim_Dates d ON d.full_date = v.full_date
            ON CONFLICT (product_key, date_key) DO UPDATE SET
                stock_on_hand = EXCLUDED.stock_on_hand,
                safety_stock  = EXCLUDED.safety_stock,
                reorder_point = EXCLUDED.reorder_point,
                lead_time_days = EXCLUDED.lead_time_days,
                incoming_stock = EXCLUDED.incoming_stock,
                restock_eta    = EXCLUDED.restock_eta,
                loaded_at     = NOW(),
                snapshot_at   = EXCLUDED.snapshot_at
            WHERE EXCLUDED.snapshot_at >= COALESCE(Fact_Inventory_Daily.snapshot_at,
                Fact_Inventory_Daily.loaded_at AT TIME ZONE 'UTC')
        """), rows)

    logger.info("Fact_Inventory_Daily: upsert %d snapshot (rowcount=%s)", len(rows), result.rowcount)
    return result.rowcount


def flush_inventory_batch(engine, records, quarantine_client=None):
    """Ghi một lượt bản tin tồn kho: kiểm tra từng bản tin, bản tin sai vào khu cách ly, bản tin đúng vào kho.

    Bản tin sai được lưu vào MinIO trước, rồi mới ghi phần đúng; nhờ vậy khi offset Kafka được commit
    thì không bản tin nào bị mất (hoặc đã vào kho, hoặc đã nằm trong khu cách ly kèm lý do).
    """
    accepted, rejected = [], []
    for record in records:
        try:
            prepare_snapshots([record])
            accepted.append(record)
        except (ValueError, TypeError, OverflowError) as exc:
            rejected.append({"raw_payload": record, "rejection_reasons": str(exc)})
    if rejected:
        persist_quarantine(quarantine_client or build_minio_client(), pd.DataFrame(rejected),
                           uuid.uuid4().hex, stream="inventory")
        logger.warning("Quarantined %d invalid inventory snapshots", len(rejected))
    return upsert_inventory(engine, prepare_snapshots(accepted))


def main():
    """Đọc Kafka liên tục, gom bản tin, ghi vào kho rồi mới commit offset; khi dừng thì ghi nốt."""
    # Đăng ký bắt tín hiệu dừng ở đây (không phải lúc import), vì cổng điều hành import prepare_snapshots
    # để dùng trong luồng phụ.
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)
    logger.info("═" * 60)
    logger.info("  Kafka Consumer → PostgreSQL (Fact_Inventory_Daily)")
    logger.info("  Topic: %s | Batch: %d msg hoặc %ds", TOPIC_INVENTORY, BATCH_SIZE, BATCH_TIMEOUT_SEC)
    logger.info("═" * 60)

    consumer = build_consumer()
    engine = get_engine()

    buffer: list[dict] = []
    last_flush = time.time()
    total = 0

    def flush():
        """Ghi bộ đệm hiện có vào kho và commit offset Kafka."""
        nonlocal buffer, last_flush, total
        if buffer:
            n = flush_inventory_batch(engine, buffer)
            consumer.commit()  # chỉ commit offset sau khi DB commit thành công
            total += n
            buffer = []
        last_flush = time.time()

    try:
        while _running:
            for message in consumer:
                buffer.append(message.value)
                if len(buffer) >= BATCH_SIZE or time.time() - last_flush >= BATCH_TIMEOUT_SEC:
                    flush()
                if not _running:
                    break
            if time.time() - last_flush >= BATCH_TIMEOUT_SEC:
                flush()
    except KeyboardInterrupt:
        logger.info("Nhận Ctrl+C, đang dừng...")
    finally:
        try:
            flush()
        except Exception as e:
            logger.error("Lỗi ghi batch cuối: %s", e)
        consumer.close()
        logger.info("Consumer tồn kho đã dừng. Tổng snapshot đã upsert: %d", total)


if __name__ == "__main__":
    main()
