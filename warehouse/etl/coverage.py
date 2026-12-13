"""Tự xác nhận một ngày đã có đủ dữ liệu ("coverage") để mô hình được phép học từ ngày đó.

Vì sao cần: mô hình dự báo chỉ nên học trên những ngày chắc chắn đã nạp đủ đơn. Nếu học cả ngày
dữ liệu còn đang về dở, mô hình sẽ tưởng ngày đó bán ít.

Một ngày (tính theo giờ Việt Nam) được ghi vào bảng Warehouse_Daily_Coverage với
data_origin='warehouse_live' khi đủ cả bốn điều kiện:
  1. ngày đó đã qua (trước hôm nay);
  2. worker không còn tệp nào trong kho thô chờ ETL;
  3. Kafka không còn bản tin nào chưa đọc (lag = 0) ở mọi nhóm đọc;
  4. số dòng đơn của ngày không thấp bất thường: tối thiểu bằng 20% trung vị số dòng của các ngày
     có đơn trong 28 ngày trước (chỉ áp dụng khi đã có ít nhất 7 ngày để so sánh).
Điều kiện 1-3 chỉ cho biết pipeline không còn tồn đọng, nhưng không phân biệt được "nguồn ngừng gửi"
với "hôm đó không có đơn". Điều kiện 4 (thêm ngày 16/11/2026, sau khi 14 ngày tắt producer từng bị
xác nhận nhầm là đủ) giữ lại ngày nghi thiếu để người vận hành kiểm tra rồi xác nhận tay bằng
scripts/confirm_daily_coverage.py.
Đơn đến muộn sau khi đã xác nhận vẫn được nạp bình thường; ngày đó vẫn giữ trạng thái đã xác nhận.
Nếu không kiểm tra được lag Kafka thì không xác nhận ngày nào.
"""
from datetime import date, timedelta
import logging
import statistics

from sqlalchemy import text

# Nhãn nguồn dữ liệu: dữ liệu đi qua pipeline trực tiếp (khác với dữ liệu lịch sử nạp riêng).
ORIGIN = "warehouse_live"
CONSUMER_GROUPS = ("minio-writer-group", "inventory-postgres-writer-group")
# Ngưỡng của điều kiện 4: >= 20% trung vị của 28 ngày trước, cần ít nhất 7 ngày tham chiếu.
MIN_VOLUME_RATIO = 0.2
REFERENCE_DAYS = 28
MIN_REFERENCE_DAYS = 7
logger = logging.getLogger("etl.coverage")


def daily_volumes(conn, start: date, end: date) -> dict:
    """Số dòng đơn theo từng ngày tạo đơn trong khoảng [start, end]: {ngày: số dòng}."""
    return {row[0]: int(row[1]) for row in conn.execute(text("""
        SELECT create_time::date, COUNT(*) FROM Fact_Orders
        WHERE create_time >= :start AND create_time < CAST(:end AS DATE) + 1 GROUP BY 1"""),
        {"start": start, "end": end})}


def volume_plausible(day: date, volumes: dict) -> bool:
    """Điều kiện 4: số dòng của ngày có đạt 20% trung vị 28 ngày trước không; chưa đủ 7 ngày tham chiếu thì coi là đạt."""
    reference = [volumes[d] for d in (day - timedelta(days=i) for i in range(1, REFERENCE_DAYS + 1)) if volumes.get(d, 0) > 0]
    if len(reference) < MIN_REFERENCE_DAYS:
        return True
    return volumes.get(day, 0) >= MIN_VOLUME_RATIO * statistics.median(reference)


def unconfirmed_days(conn, today: date, origin: str = ORIGIN) -> list[date]:
    """Danh sách các ngày, từ ngày có đơn đầu tiên tới hôm qua, chưa được xác nhận."""
    return list(conn.execute(text("""
        SELECT d::date FROM generate_series(
            (SELECT MIN(create_time)::date FROM Fact_Orders), CAST(:today AS DATE) - 1, INTERVAL '1 day') d
        WHERE NOT EXISTS (SELECT 1 FROM Warehouse_Daily_Coverage c
                          WHERE c.data_origin = :origin AND c.source_dataset = '' AND c.full_date = d::date)
        ORDER BY 1"""), {"today": today, "origin": origin}).scalars())


def kafka_lag(bootstrap: str, groups=CONSUMER_GROUPS) -> int:
    """Tổng số bản tin Kafka chưa được đọc ở các nhóm đọc (lag).

    lag của một phân vùng = vị trí cuối cùng của phân vùng - vị trí nhóm đọc đã commit.
    Không đọc được thì báo lỗi (không trả 0), để không xác nhận nhầm một ngày còn dữ liệu chưa về.
    """
    from kafka import KafkaAdminClient, KafkaConsumer
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=10000)
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, request_timeout_ms=10000)
    try:
        total = 0
        for group in groups:
            committed = {tp: meta.offset for tp, meta in admin.list_consumer_group_offsets(group).items()}
            if not committed:
                raise RuntimeError(f"Consumer group {group} chưa có offset đã commit")
            ends = consumer.end_offsets(list(committed))
            total += sum(max(0, ends[tp] - offset) for tp, offset in committed.items())
        return total
    finally:
        admin.close()
        consumer.close()


def confirm_completed_days(conn, today: date, pending_objects, lag_reader, origin: str = ORIGIN) -> list[date]:
    """Kiểm tra bốn điều kiện và ghi xác nhận cho các ngày đạt; trả về danh sách ngày vừa được xác nhận.

    pending_objects: số tệp trong kho thô còn chờ ETL; lag_reader: hàm trả về lag Kafka (chỉ gọi khi cần).
    """
    if pending_objects:
        return []
    days = unconfirmed_days(conn, today, origin)
    if not days:
        return []
    lag = lag_reader()
    if lag != 0:
        logger.info("Chưa xác nhận coverage: lag Kafka còn %s bản tin", lag)
        return []
    volumes = daily_volumes(conn, days[0] - timedelta(days=REFERENCE_DAYS), days[-1])
    # Ngày có khối lượng thấp bất thường bị giữ lại, chờ người vận hành kiểm tra.
    held = [day for day in days if not volume_plausible(day, volumes)]
    if held:
        logger.warning("Giữ lại %d ngày có khối lượng thấp bất thường, cần kiểm tra trước khi xác nhận tay: %s",
                       len(held), ", ".join(str(d) for d in held[:10]))
    days = [day for day in days if day not in held]
    if not days:
        return []
    conn.execute(text("""INSERT INTO Warehouse_Daily_Coverage (data_origin, source_dataset, full_date)
        VALUES (:origin, '', :day) ON CONFLICT (data_origin, source_dataset, full_date) DO NOTHING"""),
        [{"origin": origin, "day": day} for day in days])
    logger.info("Đã xác nhận coverage %s cho %d ngày (%s → %s)", origin, len(days), days[0], days[-1])
    return days
