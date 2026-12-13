"""Consumer ghi kho thô: đọc đơn hàng từ Kafka và lưu nguyên bản vào MinIO (Data Lake) dạng tệp Parquet.

Vị trí trong luồng: Kafka topic `ecom.orders.raw` -> tệp này -> MinIO (lớp Bronze, dữ liệu thô)
-> bước ETL (warehouse/etl) đọc các tệp mới để đưa vào kho dữ liệu PostgreSQL.

Cách làm:
  - Gom bản tin vào bộ đệm; đủ 500 bản tin hoặc sau một khoảng thời gian (mặc định trong mã là
    60 giây, docker-compose đặt 10 giây qua CONSUMER_BATCH_TIMEOUT) thì ghi một lượt ra MinIO.
  - Mỗi lượt ghi tách theo sàn và theo ngày tạo đơn (giờ Việt Nam), mỗi nhóm thành một tệp:
      raw/orders/platform={shopee|tiktok|unknown}/year=YYYY/month=MM/day=DD/part-<giờ ghi>-<mã lượt>-<số dòng>.parquet
  - Chỉ báo cho Kafka "đã đọc xong" (commit offset) SAU KHI ghi MinIO thành công. Nếu tiến trình chết
    giữa chừng, Kafka sẽ gửi lại các bản tin chưa commit, nên không mất dữ liệu (có thể ghi trùng,
    bước ETL xử lý trùng sau).

Thường chạy bên trong service pipeline-worker (scripts/run_pipeline_worker.py khởi động tệp này).
Cấu hình đọc từ `.env` (mẫu `.env.example`); không có thì dùng mặc định khớp docker-compose.yml.
"""

import io
import json
import logging
import os
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from minio import Minio
from minio.error import S3Error

# Thêm thư mục gốc dự án vào đường dẫn tìm module, để chạy trực tiếp tệp này vẫn import được warehouse.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from warehouse.etl.quarantine import json_value

load_dotenv()  # đọc file .env nếu có

# ─── Cấu hình ───
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS_HOST", "localhost:29092")
TOPIC_ORDERS = os.getenv("KAFKA_TOPIC_ORDERS", "ecom.orders.raw")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT_HOST", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET_RAW", "ecom-raw-lake")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"

# Điều kiện ghi một lượt ra MinIO: đủ BATCH_SIZE bản tin, hoặc đã gom BATCH_TIMEOUT_SEC giây.
BATCH_SIZE = int(os.getenv("CONSUMER_BATCH_SIZE", "500"))
BATCH_TIMEOUT_SEC = int(os.getenv("CONSUMER_BATCH_TIMEOUT", "60"))

# Ngày dùng để chia thư mục tính theo giờ Việt Nam (giống warehouse/etl/transform.py). Nếu tính theo
# giờ UTC thì đơn đặt lúc 0h-7h sáng ở Việt Nam sẽ bị xếp nhầm vào thư mục của ngày hôm trước.
BUSINESS_TZ = os.getenv("BUSINESS_TZ", "Asia/Ho_Chi_Minh")

# ─── Logging ───
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("kafka-consumer-minio")

# ─── Dừng an toàn: khi nhận lệnh dừng, hạ cờ để vòng lặp ghi nốt bộ đệm rồi thoát ───
_running = True


def _signal_handler(sig, frame):
    """Được gọi khi nhận tín hiệu dừng: hạ cờ _running, vòng lặp chính tự ghi nốt rồi thoát."""
    global _running
    logger.info("Nhận tín hiệu dừng (%s), đang flush batch cuối...", sig)
    _running = False


# ─── Đọc từ Kafka ───

def decode_event(payload):
    """Giải mã một bản tin Kafka thành dict.

    Bản tin hỏng (không phải JSON, hoặc JSON nhưng không phải object) không làm dừng việc đọc:
    nó được bọc lại kèm mã lỗi INVALID_JSON_OBJECT và nội dung gốc, để bước ETL đưa vào khu cách ly
    và người vận hành vẫn xem lại được.
    """
    try:
        value = json.loads(payload.decode("utf-8"))
        if isinstance(value, dict):
            return value
    except (ValueError, UnicodeError):
        pass
    return {"_ingest_error": "INVALID_JSON_OBJECT", "_raw_message": payload.decode("utf-8", errors="replace")}

def build_consumer(retries: int = 5, retry_delay: float = 3.0) -> KafkaConsumer:
    """Kết nối tới Kafka để đọc topic đơn hàng; Kafka chưa sẵn sàng thì thử lại tối đa `retries` lần."""
    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                TOPIC_ORDERS,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_deserializer=decode_event,
                auto_offset_reset="earliest",  # nhóm đọc mới thì đọc từ bản tin cũ nhất còn lưu
                group_id="minio-writer-group",  # tên nhóm đọc; Kafka nhớ vị trí đã đọc theo tên này
                enable_auto_commit=False,  # tự báo "đã đọc xong" sau khi ghi MinIO, không để Kafka tự báo
                consumer_timeout_ms=1000,  # không có bản tin mới trong 1 giây thì thoát vòng đọc để kiểm tra cờ dừng
            )
            logger.info("Kết nối Kafka Consumer thành công: %s", KAFKA_BOOTSTRAP_SERVERS)
            return consumer
        except KafkaError as e:
            logger.warning(
                "Kafka chưa sẵn sàng (lần %d/%d): %s — thử lại sau %.0fs...",
                attempt, retries, e, retry_delay,
            )
            time.sleep(retry_delay)

    raise ConnectionError(
        f"Không thể kết nối Kafka sau {retries} lần thử: {KAFKA_BOOTSTRAP_SERVERS}"
    )


# ─── Kết nối MinIO ───

def build_minio_client() -> Minio:
    """Tạo kết nối tới MinIO (kho lưu tệp tương thích Amazon S3)."""
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE,
    )
    logger.info("MinIO client khởi tạo: %s (secure=%s)", MINIO_ENDPOINT, MINIO_SECURE)
    return client


def ensure_bucket(client: Minio, bucket: str = MINIO_BUCKET):
    """Tạo bucket (thư mục gốc trên MinIO) nếu chưa có."""
    try:
        if not client.bucket_exists(bucket):
            client.make_bucket(bucket)
            logger.info("Đã tạo bucket: %s", bucket)
        else:
            logger.info("Bucket đã tồn tại: %s", bucket)
    except S3Error as e:
        logger.error("Lỗi kiểm tra/tạo bucket: %s", e)
        raise


# ─── Ghi một lượt ra MinIO ───

def flush_batch_to_minio(
    batch: list[dict],
    minio_client: Minio,
    bucket: str = MINIO_BUCKET,
) -> int:
    """Ghi các bản tin trong bộ đệm ra MinIO dưới dạng tệp Parquet, tách theo sàn và ngày tạo đơn.

    Ví dụ một lượt có đơn Shopee ngày 12 và 13 cùng đơn TikTok ngày 13 sẽ thành 3 tệp:
      raw/orders/platform=shopee/year=2026/month=12/day=12/part-....parquet
      raw/orders/platform=shopee/year=2026/month=12/day=13/part-....parquet
      raw/orders/platform=tiktok/year=2026/month=12/day=13/part-....parquet
    Trả về số tệp đã ghi. Ghi lỗi thì báo lỗi ra ngoài (không nuốt lỗi) để offset Kafka không bị commit.
    """
    if not batch:
        return 0

    df = pd.DataFrame(batch)

    # Xác định sàn của từng dòng từ cột _platform (shopee hoặc tiktok).
    if "_platform" not in df.columns:
        df["_platform"] = "unknown"
    # Giữ giá trị sàn gốc ở cột _source_platform để kiểm tra về sau. Giá trị lạ hoặc rỗng được gom về
    # "unknown": không để mất dòng khi nhóm theo sàn, cũng không dùng chữ tùy ý làm tên thư mục.
    df["_source_platform"] = df["_platform"].map(lambda value: None if pd.isna(value) else str(value))
    df["_platform"] = df["_platform"].astype("string").str.strip().str.lower()
    df["_platform"] = df["_platform"].where(df["_platform"].isin(["shopee", "tiktok"]), "unknown")

    # Thời điểm ghi lượt này (giờ Việt Nam), dùng trong tên tệp.
    now = pd.Timestamp.now(tz=BUSINESS_TZ)
    ts_str = now.strftime("%Y%m%dT%H%M%S")
    # Mã ngẫu nhiên của lượt ghi: hai lượt trong cùng một giây (hoặc hai consumer chạy song song) không ghi đè tệp của nhau.
    batch_id = uuid.uuid4().hex[:8]

    # Lấy ngày tạo đơn của từng dòng. Đơn Shopee ghi ở cột create_time, đơn TikTok ở cột created_time,
    # và một lượt có thể trộn cả hai sàn, nên đọc cả hai cột rồi lấy cột nào có giá trị.
    # format="mixed" chấp nhận nhiều kiểu viết thời gian; thời gian không ghi múi giờ được coi là UTC (giống bước ETL).
    parsed_dates = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns, UTC]")
    for time_col in ("create_time", "created_time"):
        if time_col in df.columns:
            parsed_dates = parsed_dates.combine_first(
                pd.to_datetime(df[time_col], format="mixed", errors="coerce", utc=True)
            )
    # Đổi sang giờ Việt Nam rồi mới lấy năm/tháng/ngày, kể cả với đơn đến muộn hoặc được gửi lại.
    # Dòng không đọc được thời gian tạo thì dùng thời điểm ghi.
    parsed_dates = parsed_dates.dt.tz_convert(BUSINESS_TZ).fillna(now)
    df["_year"] = parsed_dates.dt.year.astype(int)
    df["_month"] = parsed_dates.dt.month.astype(int)
    df["_day"] = parsed_dates.dt.day.astype(int)

    files_uploaded = 0

    # Mỗi nhóm (sàn, năm, tháng, ngày) thành một tệp.
    for (platform, yr, mo, dy), group_df in df.groupby(["_platform", "_year", "_month", "_day"]):
        write_df = group_df.drop(columns=["_platform", "_year", "_month", "_day"], errors="ignore")

        # Chuyển bảng dữ liệu sang định dạng Parquet (nén snappy) trong bộ nhớ.
        try:
            table = pa.Table.from_pandas(write_df, preserve_index=False)
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            # Một cột có kiểu lẫn lộn (ví dụ quantity=2 ở dòng này, quantity="bad" ở dòng khác) thì không
            # ghi Parquet theo cột được. Khi đó lưu mỗi dòng thành một chuỗi JSON ở cột _raw_payload_json,
            # để dòng lỗi đi tiếp tới bước kiểm định và bị cách ly, thay vì làm kẹt mãi phân vùng Kafka.
            table = pa.Table.from_pydict({"_raw_payload_json": [
                json.dumps(json_value(row), ensure_ascii=False, allow_nan=False)
                for row in write_df.to_dict("records")]})
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        parquet_bytes = buf.getvalue()
        buf.seek(0)

        # Đường dẫn tệp trên MinIO; tên tệp có số dòng để tiện đối soát.
        object_name = (
            f"raw/orders/"
            f"platform={platform}/"
            f"year={yr:04d}/month={mo:02d}/day={dy:02d}/"
            f"part-{ts_str}-{batch_id}-{len(group_df)}.parquet"
        )

        # Tải lên MinIO. Lỗi thì báo ra ngoài, để nơi gọi không commit offset Kafka và dữ liệu không bị mất.
        try:
            minio_client.put_object(
                bucket_name=bucket,
                object_name=object_name,
                data=buf,
                length=len(parquet_bytes),
                content_type="application/octet-stream",
            )
            files_uploaded += 1
            logger.info(
                "✓ Upload: %s (%d rows, %.1f KB)",
                object_name, len(group_df), len(parquet_bytes) / 1024,
            )
        except S3Error as e:
            logger.error("✗ Upload thất bại %s: %s", object_name, e)
            raise

    return files_uploaded


# ─── Vòng lặp chính ───

def main():
    """Đọc Kafka liên tục, gom bộ đệm, ghi MinIO rồi mới commit offset; khi dừng thì ghi nốt bộ đệm."""
    # Đăng ký bắt tín hiệu dừng ở đây (không phải lúc import), để module khác import hàm của tệp này
    # trong luồng phụ mà không bị lỗi.
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)
    global _running

    logger.info("═" * 60)
    logger.info("  Kafka Consumer → MinIO (Parquet)")
    logger.info("  Topic: %s", TOPIC_ORDERS)
    logger.info("  Bucket: %s", MINIO_BUCKET)
    logger.info("  Batch: %d messages hoặc %d giây", BATCH_SIZE, BATCH_TIMEOUT_SEC)
    logger.info("═" * 60)

    consumer = build_consumer()
    minio_client = build_minio_client()
    ensure_bucket(minio_client)

    buffer: list[dict] = []
    last_flush_time = time.time()
    total_messages = 0
    total_files = 0

    try:
        while _running:
            # Đọc bản tin; nếu 1 giây không có bản tin mới thì vòng for tự kết thúc (consumer_timeout_ms).
            try:
                for message in consumer:
                    if not _running:
                        break

                    # Gắn thêm thông tin truy vết: lúc nhận, topic, phân vùng và vị trí (offset) của bản tin trong Kafka.
                    # _pipeline_ingested_at được dùng để đo độ trễ từ lúc nhận đến lúc vào kho.
                    record = dict(message.value)
                    record.update(_pipeline_ingested_at=datetime.now(timezone.utc).isoformat(),
                                  _pipeline_kafka_topic=getattr(message, "topic", None),
                                  _pipeline_kafka_partition=getattr(message, "partition", None),
                                  _pipeline_kafka_offset=getattr(message, "offset", None))
                    buffer.append(record)
                    total_messages += 1

                    # Đủ số bản tin hoặc đủ thời gian thì ghi một lượt.
                    elapsed = time.time() - last_flush_time
                    if len(buffer) >= BATCH_SIZE or elapsed >= BATCH_TIMEOUT_SEC:
                        n_files = flush_batch_to_minio(buffer, minio_client)
                        consumer.commit()  # chỉ báo Kafka "đã đọc xong" sau khi ghi MinIO thành công
                        total_files += n_files
                        logger.info(
                            "Batch flushed: %d messages → %d files | "
                            "Tổng: %d messages, %d files",
                            len(buffer), n_files, total_messages, total_files,
                        )
                        buffer.clear()
                        last_flush_time = time.time()

            except StopIteration:
                # Hết 1 giây không có bản tin: chuyển xuống kiểm tra ghi theo thời gian.
                pass

            # Lúc ít đơn: đã gom đủ thời gian thì ghi luôn dù chưa đủ BATCH_SIZE bản tin.
            elapsed = time.time() - last_flush_time
            if buffer and elapsed >= BATCH_TIMEOUT_SEC:
                n_files = flush_batch_to_minio(buffer, minio_client)
                consumer.commit()
                total_files += n_files
                logger.info(
                    "Timeout flush: %d messages → %d files | "
                    "Tổng: %d messages, %d files",
                    len(buffer), n_files, total_messages, total_files,
                )
                buffer.clear()
                last_flush_time = time.time()

    except KeyboardInterrupt:
        logger.info("Nhận Ctrl+C, đang dừng...")
    finally:
        # Trước khi thoát, ghi nốt phần còn trong bộ đệm.
        if buffer:
            try:
                n_files = flush_batch_to_minio(buffer, minio_client)
                consumer.commit()
                total_files += n_files
                logger.info("Final flush: %d messages → %d files", len(buffer), n_files)
            except Exception as e:
                logger.error("Lỗi flush cuối: %s", e)

        consumer.close()
        logger.info(
            "Consumer đã dừng. Tổng: %d messages → %d Parquet files",
            total_messages, total_files,
        )


if __name__ == "__main__":
    main()
