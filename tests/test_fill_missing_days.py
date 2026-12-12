"""Bù ngày thiếu: chọn đúng ngày, không đụng phần đã có, cho kết quả lặp lại được."""
from datetime import date, datetime, timedelta

from data_simulator.history import BUSINESS_ZONE
from scripts.fill_missing_days import PREFIX, START, build, missing_days


def test_only_empty_and_abnormally_low_days_are_missing():
    first = date(2026, 11, 1)
    volumes = {first + timedelta(days=i): 600 for i in range(20)}
    volumes[date(2026, 11, 12)] = 0
    volumes[date(2026, 11, 15)] = 100   # dưới 20% trung vị
    volumes[date(2026, 11, 16)] = 200   # thấp nhưng vẫn hợp lý
    del volumes[date(2026, 11, 18)]
    assert missing_days(volumes, date(2026, 11, 10), date(2026, 11, 20)) == [date(2026, 11, d) for d in (12, 15, 18)]


def test_fill_stays_inside_the_gaps_and_never_reaches_the_future():
    gap, end = date(2026, 11, 3), date(2026, 11, 4)
    now = datetime(2026, 11, 5, 1, 30, tzinfo=BUSINESS_ZONE)
    stocked = {("OMO-6KG", gap)}
    orders, stock = build({gap}, stocked, START, end, now)
    stamps = [datetime.fromisoformat(o.get("create_time") or o["created_time"]).astimezone(BUSINESS_ZONE) for o in orders]
    ids = [o.get("order_sn") or o["order_id"] for o in orders]
    assert orders and {s.date() for s in stamps} == {gap}
    assert len(set(ids)) == len(ids) and all(i.startswith(PREFIX) for i in ids)
    for order in orders:
        for field in ("pay_time", "paid_time", "shipped_time", "completed_time", "cancel_time", "cancelled_time"):
            assert not order.get(field) or datetime.fromisoformat(order[field]) <= now
    pairs = {(row["sku"], datetime.fromisoformat(row["loaded_at"]).astimezone(BUSINESS_ZONE).date()) for row in stock}
    assert not pairs & stocked and max(d for _, d in pairs) == end
    again = build({gap}, stocked, START, end, now)[0]
    assert [(o.get("order_sn") or o["order_id"], o["quantity"]) for o in again] == [(i, o["quantity"]) for i, o in zip(ids, orders)]
