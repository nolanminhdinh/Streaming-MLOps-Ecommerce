"""Bộ phát dữ liệu (Kafka producer): sinh đơn hàng giả lập liên tục và gửi vào Kafka.

Đây là điểm bắt đầu của luồng dữ liệu khi chạy demo:
  data_simulator (sinh đơn) -> producer.py -> Kafka topic `ecom.orders.raw` (đơn hàng)
                                            -> Kafka topic `inventory.logs` (ảnh chụp tồn kho mỗi 60 giây)
Phía sau Kafka, các consumer trong service pipeline-worker sẽ đọc và đưa dữ liệu vào kho.

Chạy: python ingestion/producer.py (dừng bằng Ctrl+C). Mỗi đơn được gửi xong và Kafka xác nhận
rồi mới gửi đơn tiếp, nên tốc độ thực tế khoảng 7 đơn/giây; muốn thử tải cao hơn dùng
scripts/peak_load_producer.py.

Cấu hình đọc từ tệp `.env` ở thư mục gốc (mẫu trong `.env.example`); không có tệp thì dùng
giá trị mặc định khớp với docker-compose.yml.
"""

from datetime import datetime, timezone
import json
import logging
import os
import signal
import sys
import time

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Thêm thư mục gốc dự án vào đường dẫn tìm module để import được data_simulator.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from data_simulator.data_simulator import ECommerceSimulator

load_dotenv()  # đọc file .env nếu có, không lỗi nếu file không tồn tại

# ─── Cấu hình ───
# Địa chỉ Kafka nhìn từ máy thật (localhost:29092), vì producer thường chạy ngoài Docker;
# các container bên trong Docker dùng địa chỉ khác (kafka:9092).
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS_HOST", "localhost:29092")
TOPIC_ORDERS = os.getenv("KAFKA_TOPIC_ORDERS", "ecom.orders.raw")
TOPIC_INVENTORY = os.getenv("KAFKA_TOPIC_INVENTORY", "inventory.logs")
# Chu kỳ (giây) gửi ảnh chụp tồn kho của toàn bộ SKU lên topic inventory.logs.
# Bộ sinh dữ liệu giữ tồn kho trong bộ nhớ của chính tiến trình này, nên chỉ producer mới gửi được
# tồn kho khớp với các đơn nó vừa sinh ra.
INVENTORY_SNAPSHOT_INTERVAL_SEC = float(os.getenv("INVENTORY_SNAPSHOT_INTERVAL", "60"))

# ─── Logging ───
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("kafka-producer")

# ─── Dừng an toàn: khi nhận Ctrl+C hoặc lệnh dừng, đặt cờ để vòng lặp gửi nốt dữ liệu rồi thoát ───
_running = True


def _signal_handler(sig, frame):
    """Được gọi khi nhận tín hiệu dừng: chỉ hạ cờ _running, vòng lặp chính tự kết thúc."""
    global _running
    logger.info("Nhận tín hiệu dừng (%s), đang flush và đóng producer...", sig)
    _running = False


signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)


# ─── Kết nối và gửi vào Kafka ───

def build_producer(retries: int = 5, retry_delay: float = 3.0) -> KafkaProducer:
    """Kết nối tới Kafka; nếu Kafka chưa sẵn sàng thì thử lại tối đa `retries` lần, mỗi lần cách `retry_delay` giây."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                acks="all",                  # chỉ coi là gửi xong khi Kafka đã ghi bản tin vào mọi bản sao
                retries=3,                   # lỗi mạng tạm thời thì tự gửi lại tối đa 3 lần
                linger_ms=50,                # chờ tối đa 50 ms để gom nhiều bản tin gửi một lượt
                batch_size=32 * 1024,        # mỗi lượt gửi tối đa 32 KB
                compression_type="lz4",      # nén dữ liệu cho nhẹ đường truyền
            )
            logger.info("Kết nối Kafka thành công: %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except KafkaError as e:
            logger.warning(
                "Kafka chưa sẵn sàng (lần %d/%d): %s — thử lại sau %.0fs...",
                attempt, retries, e, retry_delay,
            )
            time.sleep(retry_delay)

    raise ConnectionError(
        f"Không thể kết nối Kafka sau {retries} lần thử: {KAFKA_BOOTSTRAP_SERVERS}"
    )


def send_event(producer: KafkaProducer, event: dict, topic: str = TOPIC_ORDERS):
    """Gửi một bản tin vào Kafka và chờ Kafka xác nhận đã nhận (tối đa 30 giây).

    Khóa (key) của bản tin là mã đơn, hoặc mã SKU với bản tin tồn kho. Kafka đưa mọi bản tin
    cùng khóa vào cùng một phân vùng, nên các lần cập nhật của cùng một đơn giữ đúng thứ tự.
    """

    def on_success(metadata):
        logger.debug(
            "Gửi OK: topic=%s partition=%d offset=%d",
            metadata.topic, metadata.partition, metadata.offset,
        )

    def on_error(exc):
        logger.error("Gửi THẤT BẠI: %s", exc)

    # Lấy khóa theo thứ tự ưu tiên: mã đơn Shopee, mã đơn TikTok, rồi tới mã SKU.
    key_str = str(
        event.get("order_sn")
        or event.get("order_id")
        or event.get("item_sku")
        or event.get("seller_sku")
        or event.get("sku")
        or ""
    )
    key_bytes = key_str.encode("utf-8") if key_str else None

    future = producer.send(topic, key=key_bytes, value=event)
    future.add_callback(on_success)
    future.add_errback(on_error)
    # Chờ Kafka xác nhận rồi mới coi là đã gửi. Nếu Kafka từ chối thì báo lỗi và dừng,
    # thay vì lặng lẽ chạy tiếp và để lại một khoảng trống trong dòng dữ liệu.
    return future.get(timeout=30)


def send_inventory_snapshot(producer: KafkaProducer, simulator: ECommerceSimulator) -> int:
    """Gửi ảnh chụp tồn kho hiện tại lên topic inventory.logs: mỗi SKU một bản tin, khóa là mã SKU."""
    rows = simulator.get_inventory_snapshot()
    for row in rows:
        send_event(producer, row, topic=TOPIC_INVENTORY)
    logger.info("Đã gửi snapshot tồn kho: %d SKU → %s", len(rows), TOPIC_INVENTORY)
    return len(rows)


def run_producer(
    base_events_per_second: float = 3.0,
    shopee_ratio: float = 0.55,
    cancel_rate: float = 0.12,
):
    """Vòng lặp chính: sinh đơn và gửi vào Kafka liên tục; cứ 60 giây gửi thêm một ảnh chụp tồn kho.

    base_events_per_second: số đơn mỗi giây trước khi nhân hệ số mùa vụ; shopee_ratio: tỷ lệ đơn
    Shopee; cancel_rate: tỷ lệ đơn bị khách hủy.
    """
    global _running

    logger.info("═" * 60)
    logger.info("  Kafka Producer — E-Commerce Order Streaming")
    logger.info("  Topic: %s (+ snapshot tồn kho → %s mỗi %.0fs)", TOPIC_ORDERS, TOPIC_INVENTORY, INVENTORY_SNAPSHOT_INTERVAL_SEC)
    logger.info("  Bootstrap: %s", KAFKA_BOOTSTRAP_SERVERS)
    logger.info("  Base rate: %.1f events/s (trước hệ số mùa vụ)", base_events_per_second)
    logger.info("═" * 60)

    producer = build_producer()
    # Mã lượt chạy "R" + giờ khởi động (UTC, HHMMSS): mỗi lần chạy lại producer trong ngày có mã đơn riêng,
    # không trùng/ghi đè đơn của lượt trước (ví dụ SPE261117R083015000001).
    run_tag = "R" + datetime.now(timezone.utc).strftime("%H%M%S")
    simulator = ECommerceSimulator(
        shopee_ratio=shopee_ratio,
        cancel_rate=cancel_rate,
        order_id_tag=run_tag,
    )
    logger.info("  Mã lượt chạy trong mã đơn: %s", run_tag)

    total_sent = 0
    start_time = time.time()
    try:
        # Gửi một ảnh chụp tồn kho ngay khi bắt đầu; để trong khối try để vẫn đóng kết nối nếu Kafka lỗi.
        send_inventory_snapshot(producer, simulator)
        last_snapshot = time.time()
        for event in simulator.stream(base_events_per_second=base_events_per_second):
            if not _running:
                break

            send_event(producer, event)
            total_sent += 1

            if time.time() - last_snapshot >= INVENTORY_SNAPSHOT_INTERVAL_SEC:
                send_inventory_snapshot(producer, simulator)
                last_snapshot = time.time()

            # Cứ 100 đơn thì ghi log tiến độ một lần.
            if total_sent % 100 == 0:
                elapsed = time.time() - start_time
                rate = total_sent / elapsed if elapsed > 0 else 0
                platform = event.get("_platform", "?")
                status = event.get("order_status", "?")
                logger.info(
                    "Đã gửi %d events (%.1f evt/s) | Cuối: [%s] %s",
                    total_sent, rate, platform.upper(), status,
                )
    except KeyboardInterrupt:
        logger.info("Nhận Ctrl+C, đang dừng...")
    finally:
        logger.info("Flushing %d message còn trong buffer...", total_sent)
        try:
            producer.flush(timeout=10)
        finally:
            producer.close(timeout=5)
        elapsed = time.time() - start_time
        logger.info(
            "Producer đã dừng. Tổng: %d events trong %.1f giây (%.1f evt/s)",
            total_sent, elapsed, total_sent / elapsed if elapsed > 0 else 0,
        )


if __name__ == "__main__":
    run_producer(
        base_events_per_second=3.0,
        shopee_ratio=0.55,
        cancel_rate=0.12,
    )
