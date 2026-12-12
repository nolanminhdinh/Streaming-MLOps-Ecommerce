"""Bù các ngày thiếu dữ liệu bằng đơn và tồn kho mô phỏng, gửi qua Kafka để đi đúng đường của pipeline.

Nguồn mô phỏng ngừng chạy ngày nào thì ngày đó trống. Script chạy lại bộ sinh lịch sử với đúng tham số đã dùng để tạo
đơn 01–15/11/2026 (seed 20261116, 300 đơn cơ bản/ngày) rồi kéo dài đến ngày cần bù, nên phần bù nối liền với phần đã có.

- Ngày thiếu đơn: không có đơn, hoặc ít hơn 20% trung vị 28 ngày trước (cùng ngưỡng với warehouse/etl/coverage.py).
- Tồn kho: chỉ gửi cặp SKU–ngày chưa có bản ghi, không ghi đè số tồn mà pipeline đã nhận.
- Không bù hôm nay vì ngày chưa kết thúc. Không sửa hay xóa dòng có sẵn.
- Đơn được bù mang tiền tố SIM26GAP- để truy vết. Mã đơn cố định theo seed nên gửi lại không sinh bản trùng.

    python scripts/fill_missing_days.py            # diễn tập: chỉ in ngày thiếu và số lượng sẽ gửi
    python scripts/fill_missing_days.py --apply    # gửi thật; pipeline-worker phải đang chạy
"""
import argparse
from datetime import date, datetime, timedelta
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "ingestion"), str(ROOT)]
from sqlalchemy import text  # noqa: E402

from data_simulator.history import BUSINESS_ZONE, iter_historical_days  # noqa: E402
from warehouse.etl.coverage import REFERENCE_DAYS, daily_volumes, volume_plausible  # noqa: E402

START, SEED, BASE, PREFIX = date(2026, 11, 1), 20261116, 300, "SIM26GAP-"


def missing_days(volumes: dict, start: date, end: date) -> list[date]:
    """Ngày không có đơn hoặc ít đơn bất thường; ngày thiếu không được tính vào trung vị tham chiếu."""
    known, found, day = dict(volumes), [], start
    while day <= end:
        if not known.get(day) or not volume_plausible(day, known):
            found.append(day)
            known.pop(day, None)
        day += timedelta(days=1)
    return found


def build(gaps: set, stocked: set, start: date, end: date, now: datetime):
    """Trả về (đơn, tồn kho) cần gửi. Trạng thái đơn dừng ở thời điểm hiện tại, không có mốc tương lai."""
    orders, stock = [], []
    for day, events, inventory, _ in iter_historical_days(datetime.combine(start, datetime.min.time()), now, BASE, SEED, PREFIX):
        if day > end:
            break
        if day in gaps:
            orders += events
        stock += [row for row in inventory if (row["sku"], day) not in stocked]
    return orders, stock


def publish(orders, stock):
    from producer import TOPIC_INVENTORY, TOPIC_ORDERS, build_producer
    producer = build_producer()
    sent = []
    try:
        for topic, rows in ((TOPIC_ORDERS, orders), (TOPIC_INVENTORY, stock)):
            for row in rows:
                key = row.get("order_sn") or row.get("order_id") or row["sku"]
                sent.append(producer.send(topic, key=key.encode(), value=row))
        producer.flush(timeout=120)
        for future in sent:  # chỉ coi là đã gửi khi Kafka xác nhận từng bản tin
            future.get(timeout=30)
    finally:
        producer.close(timeout=10)


def main():
    from warehouse.etl.load import get_engine
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="gửi thật vào Kafka (mặc định chỉ diễn tập)")
    parser.add_argument("--out", type=Path, help="ghi kế hoạch ra tệp JSON")
    args = parser.parse_args()
    now = datetime.now(BUSINESS_ZONE)
    end = now.date() - timedelta(days=1)
    with get_engine().connect() as conn:
        gaps = missing_days(daily_volumes(conn, START - timedelta(days=REFERENCE_DAYS), end), START, end)
        stocked = {tuple(row) for row in conn.execute(text("""SELECT p.sku, d.full_date FROM Fact_Inventory_Daily i
            JOIN Dim_Products p USING(product_key) JOIN Dim_Dates d USING(date_key) WHERE d.full_date >= :start"""), {"start": START})}
    orders, stock = build(set(gaps), stocked, START, end, now)
    per_day = {}
    for row in orders:
        stamp = datetime.fromisoformat(row.get("create_time") or row["created_time"]).astimezone(BUSINESS_ZONE)
        per_day[str(stamp.date())] = per_day.get(str(stamp.date()), 0) + 1
    plan = {"run_at": now.isoformat(), "seed": SEED, "base_orders_per_day": BASE, "order_prefix": PREFIX,
            "days": [str(d) for d in gaps], "orders": len(orders), "orders_per_day": per_day, "inventory_rows": len(stock), "applied": args.apply}
    print(json.dumps(plan, ensure_ascii=False, indent=2))
    if args.apply and (orders or stock):
        publish(orders, stock)
        print(f"Kafka đã xác nhận {len(orders)} đơn và {len(stock)} dòng tồn kho. Worker nạp vào kho trong vài phút.")
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(plan, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
