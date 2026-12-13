"""Sinh dữ liệu lịch sử theo đúng thứ tự thời gian, dùng chung bộ máy đơn hàng/tồn kho với dữ liệu trực tiếp.

Dùng để tạo dữ liệu quá khứ (ví dụ cả năm 2026) hoặc bù những ngày bị thiếu: mỗi ngày sinh ra
đơn hàng Shopee/TikTok, ảnh chụp tồn kho cuối ngày và số đơn kỳ vọng của từng SKU.
"""
from dataclasses import asdict
from datetime import datetime, timedelta
from collections import deque
import math
import random
from zoneinfo import ZoneInfo

from data_simulator.data_simulator import ECommerceSimulator, PRODUCT_CATALOG
from data_simulator.demand import ProductDemandModel, expected_multiplier

BUSINESS_ZONE = ZoneInfo('Asia/Ho_Chi_Minh')
# Tỷ trọng đơn theo giờ trong ngày (0h đến 23h): ít đơn lúc đêm, đông vào trưa (12h) và tối (20-21h).
HOUR_WEIGHTS = (.01,.01,.005,.005,.005,.01,.02,.04,.06,.07,.08,.09,.12,.06,.05,.05,.05,.05,.06,.07,.12,.11,.06,.03)


def local_time(value):
    """Đưa thời điểm về giờ Việt Nam; thời điểm không ghi múi giờ được coi là giờ Việt Nam."""
    return value.replace(tzinfo=BUSINESS_ZONE) if value.tzinfo is None else value.astimezone(BUSINESS_ZONE)


def event_as_of(row, cutoff):
    """Cắt bỏ các bước trạng thái xảy ra sau mốc cutoff và đặt lại trạng thái đơn cho đúng.

    Ví dụ: đơn tạo lúc 22h, dự kiến giao ngày mai, nhưng cutoff là 23h hôm nay thì thời điểm
    giao/hoàn tất bị xóa và trạng thái lùi về bước cuối cùng đã xảy ra (đã thanh toán, chờ giao...).
    Tên cột và tên trạng thái khác nhau giữa Shopee và TikTok nên xử lý riêng từng sàn.
    """
    shopee = row['_platform'] == 'shopee'
    fields = ('pay_time', 'shipped_time', 'completed_time', 'cancel_time', 'update_time', 'synced_at') if shopee else (
        'paid_time', 'rts_time', 'shipped_time', 'delivered_time', 'completed_time', 'cancelled_time', 'update_time', 'synced_at')
    for field in fields:
        value = row.get(field)
        if value and datetime.fromisoformat(value) > cutoff:
            row[field] = None
    # Chọn trạng thái theo bước xa nhất còn giữ lại: hủy > hoàn tất > đã giao > đang giao > đã trả tiền > chưa trả tiền.
    cancel = 'cancel_time' if shopee else 'cancelled_time'
    pay = 'pay_time' if shopee else 'paid_time'
    if row.get(cancel):
        status = 'CANCELLED'
    elif row.get('completed_time'):
        status = 'COMPLETED'
    elif not shopee and row.get('delivered_time'):
        status = 'DELIVERED'
    elif row.get('shipped_time'):
        status = 'SHIPPED'
    elif row.get(pay):
        status = 'READY_TO_SHIP' if shopee else 'AWAITING_SHIPMENT'
    else:
        status = 'UNPAID'
    row['order_status'] = status
    if shopee:
        row['order_status_raw'] = status
    else:
        row['item_status'] = 'IN_TRANSIT' if status == 'SHIPPED' else status
    # Đơn không bị hủy thì không được mang lý do hủy.
    if status != 'CANCELLED':
        for key in ('cancel_reason', 'item_cancel_reason', 'cancel_by', 'cancel_user'):
            if key in row:
                row[key] = None
    return row


def iter_historical_days(start_date, end_date, base_orders_per_day=300, seed=42, order_prefix=''):
    """Lần lượt trả về từng ngày: (ngày, danh sách đơn thô, tồn kho cuối ngày, nhu cầu kỳ vọng từng SKU).

    Cùng khoảng ngày và cùng seed thì sinh lại đúng số đơn và SKU như lần trước (để bù dữ liệu
    nối liền với các lần chạy cũ); mã định danh nội bộ (UUID) vẫn khác nhau mỗi lần.
    Ngày cuối chưa trọn (ví dụ hôm nay) chỉ sinh đơn đến thời điểm end_date hoặc hiện tại.
    order_prefix: tiền tố gắn vào mã đơn để nhận ra lô dữ liệu (ví dụ "SIM26GAP-").
    """
    start = local_time(start_date)
    end = min(local_time(end_date), datetime.now(BUSINESS_ZONE))
    if start > end:
        raise ValueError('start_date must be on or before end_date and the present')
    if len(order_prefix) > 20:
        raise ValueError('order_prefix must be at most 20 characters')
    # Bộ máy nhu cầu (bao nhiêu đơn mỗi SKU) và bộ máy đơn hàng/tồn kho (nội dung từng đơn).
    model = ProductDemandModel(PRODUCT_CATALOG, base_orders_per_day, seed)
    products = {p['sku']: p for p in PRODUCT_CATALOG}
    weight_sum = sum(p.get('popularity_weight', 1) for p in PRODUCT_CATALOG)
    def planned_units(product, day):
        # Số sản phẩm dự kiến bán trong ngày, tính từ nhu cầu kỳ vọng (giả định khoảng 2,5 sản phẩm/đơn),
        # không nhìn trước số đơn thật sự sẽ rút ngẫu nhiên của ngày đó.
        return base_orders_per_day * product.get('popularity_weight', 1) / weight_sum * expected_multiplier(product['sku'], day) * 2.5
    # Tồn kho ban đầu đủ bán trong thời gian chờ hàng về cộng thêm 4 ngày.
    initial = {p['sku']: max(p['initial_stock'], math.ceil(planned_units(p, start.date()) * (p['lead_time_days'] + 4))) for p in PRODUCT_CATALOG}
    sim = ECommerceSimulator(start_date=start, initial_stock_override=initial)
    observed_units = {p['sku']: deque(maxlen=14) for p in PRODUCT_CATALOG}
    # Cố định bộ sinh ngẫu nhiên để chạy lại cho cùng kết quả; khôi phục trạng thái cũ khi xong.
    previous_state = random.getstate()
    random.seed(seed)
    try:
        day = start.replace(hour=0, minute=0, second=0, microsecond=0)
        while day.date() <= end.date():
            for product in PRODUCT_CATALOG:
                sku = product['sku']
                observed = observed_units[sku]
                planned = planned_units(product, day.date())
                # Mức bán ước tính = 70% trung bình 14 ngày gần nhất + 30% mức kỳ vọng.
                rate = .7 * (sum(observed) / len(observed)) + .3 * planned if observed else planned
                inv = sim.inventory[sku]
                # Tồn kho an toàn, điểm đặt hàng và lượng đặt bám theo mức bán gần đây, như một người
                # quản lý kho thật điều chỉnh dần; khi nhu cầu tăng đột ngột thì vẫn có thể hết hàng.
                inv.safety_stock = max(product['safety_stock'], math.ceil(rate * .8))
                inv.reorder_point = max(product['reorder_point'], math.ceil(rate * (inv.lead_time_days + 1.2)))
                inv.reorder_qty = max(product['reorder_qty'], math.ceil(rate * 7))
            # Rút số đơn của từng SKU cho ngày này, rồi rải mỗi đơn vào một giờ phút giây ngẫu nhiên.
            demand = model.sample_day(day.date())
            scheduled = []
            for record in demand:
                product = products[record['sku']]
                for _ in range(record['sampled_orders']):
                    stamp = day.replace(hour=random.choices(range(24), weights=HOUR_WEIGHTS)[0], minute=random.randrange(60), second=random.randrange(60))
                    if start <= stamp <= end:
                        scheduled.append((stamp, product))
            # Sinh đơn theo đúng thứ tự thời gian để tồn kho bị trừ dần như thực tế.
            scheduled.sort(key=lambda item: item[0])
            events = []
            daily_units = {sku: 0 for sku in products}
            for stamp, product in scheduled:
                # Mỹ phẩm và thời trang bán nhiều trên TikTok hơn; đồ điện tử và nhu yếu phẩm nghiêng về Shopee.
                shopee_ratio = .42 if product['category'] in ('Mỹ phẩm', 'Thời trang nữ', 'Thời trang nam') else .65
                if random.random() < shopee_ratio:
                    row = asdict(sim._generate_shopee_event(stamp, product=product))
                    row['_platform'] = 'shopee'
                    row['order_sn'] = order_prefix + row['order_sn']
                else:
                    row = asdict(sim._generate_tiktok_event(stamp, product=product))
                    row['_platform'] = 'tiktok'
                    row['order_id'] = order_prefix + row['order_id']
                events.append(event_as_of(row, end))
                daily_units[product['sku']] += row['quantity']
            for sku, units in daily_units.items():
                observed_units[sku].append(units)
            # Chụp tồn kho lúc 23:59:59 (hoặc lúc cutoff nếu là ngày cuối chưa trọn).
            snapshot_at = min(day + timedelta(days=1) - timedelta(seconds=1), end)
            inventory = sim.get_inventory_snapshot(snapshot_at)
            for record in demand:
                record['date'] = day.date().isoformat()
            yield day.date(), events, inventory, demand
            # Xóa lịch sử biến động kho của ngày đã xong để bộ nhớ không phình ra khi sinh nhiều ngày.
            sim.movement_history.clear()
            day += timedelta(days=1)
    finally:
        random.setstate(previous_state)
