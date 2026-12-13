"""Rút kết luận từ số liệu tổng quan: doanh thu đổi vì đâu và việc gì cần xử lý trước.

Chỉ gồm hàm thuần, nhận số đã đọc từ schema mart, nên kiểm thử được mà không cần cơ sở dữ liệu.
"""
from __future__ import annotations

import math
from datetime import date


def vn(value: float, digits: int = 0) -> str:
    """Số theo kiểu Việt Nam: 12345.6 → 12.345,6 (bỏ phần thập phân bằng 0)."""
    text = f"{value:,.{digits}f}"
    if digits:
        text = text.rstrip("0").rstrip(".")
    return text.replace(",", "_").replace(".", ",").replace("_", ".")


def money(value: float) -> str:
    """Số tiền dạng ngắn: 1,25 tỷ ₫, 603 triệu ₫, 12 nghìn ₫."""
    for size, unit, digits in ((1e9, "tỷ", 2), (1e6, "triệu", 1), (1e3, "nghìn", 0)):
        if abs(value) >= size:
            return f"{vn(value / size, digits)} {unit} ₫"
    return f"{vn(value)} ₫"


def short_day(value: date) -> str:
    """Ngày dạng ngày/tháng."""
    return value.strftime("%d/%m")


def drivers(now: dict, before: dict) -> list[dict] | None:
    """Tách mức thay đổi doanh thu theo ba yếu tố: số đơn, tỷ lệ đơn không hủy, giá trị mỗi đơn không hủy.

    Doanh thu bằng tích ba yếu tố nên dùng phân rã theo trung bình logarit (LMDI): ba phần cộng lại đúng bằng mức thay
    đổi, không phụ thuộc thứ tự thay yếu tố và không còn phần dư.
    """
    def factors(t):
        kept = t["orders"] - t["cancelled"]
        return (t["orders"], kept / t["orders"], t["revenue"] / kept) if t["orders"] and kept and t["revenue"] > 0 else None

    a, b = factors(now), factors(before)
    if not a or not b:
        return None
    x, y = now["revenue"], before["revenue"]
    weight = x if math.isclose(x, y, rel_tol=1e-12) else (x - y) / math.log(x / y)
    return [{"key": key, "effect": weight * math.log(after / prior), "now": after, "before": prior}
            for key, after, prior in zip(("orders", "kept", "value"), a, b)]


def cancel_rate(total: dict) -> float:
    """Tỷ lệ đơn hủy (đơn vị phần trăm)."""
    return 100 * total["cancelled"] / total["orders"] if total["orders"] else 0.0


def cancel_peak(daily: list[dict], limit: int = 3) -> dict | None:
    """Vài ngày (tối đa `limit`) gom từ một nửa số đơn hủy của kỳ, và tỷ lệ hủy nếu không tính các ngày đó."""
    days: dict = {}
    for row in daily:
        item = days.setdefault(row["day"], {"orders": 0, "cancelled": 0})
        item["orders"] += row["orders"]
        item["cancelled"] += row["cancelled"]
    cancelled, orders = sum(d["cancelled"] for d in days.values()), sum(d["orders"] for d in days.values())
    worst, taken = [], 0
    for day, item in sorted(days.items(), key=lambda d: -d[1]["cancelled"])[:limit]:
        worst.append(day)
        taken += item["cancelled"]
        rest = orders - sum(days[d]["orders"] for d in worst)
        # Kỳ chỉ có vài ngày bán thì ngày nào cũng chiếm tỷ trọng lớn; khi đó không gọi là bất thường.
        if cancelled and taken >= cancelled / 2 and len(days) >= 4 * len(worst) and rest:
            return {"days": sorted(worst), "share": 100 * taken / cancelled, "rate_without": 100 * (cancelled - taken) / rest}
    return None


def attention(current: dict, previous: dict, daily: list[dict], days: int, stock: list[dict], forecast_until: date | None,
              today: date) -> list[dict]:
    """Việc cần chú ý, xếp nặng trước. Mỗi mục nói chuyện gì, vì sao đáng lo, và dẫn tới trang xử lý."""
    found = []

    def add(level, title, detail, link=None, label=None):
        found.append({"level": level, "title": title, "detail": detail, "link": link, "label": label})

    need = [i for i in stock if (i["recommended_order_qty"] or 0) > 0]
    if need:
        now = [i for i in need if i["urgency"] == "Đặt ngay"]
        gone = [i for i in need if (i["on_hand"] or 0) <= 0]
        first = min(need, key=lambda i: (i["order_by_date"] is None, i["order_by_date"] or today))
        parts = [f"{vn(len(gone))} SKU đã hết hàng." if gone else "",
                 f"Gấp nhất: {first['product_name']}" + (f", nên đặt trước {short_day(first['order_by_date'])}." if first["order_by_date"] else ".")]
        add("bad" if now else "warn", f"{vn(len(now))} SKU phải đặt hàng ngay" if now else f"{vn(len(need))} SKU nên đặt hàng trong tuần",
            " ".join(p for p in parts if p), "#/nghiep-vu", "Xem đề xuất")

    rate, rate_before, peak = cancel_rate(current), cancel_rate(previous), cancel_peak(daily)
    if previous["orders"] and rate >= 10 and rate - rate_before >= 5:
        text = f"Kỳ trước {vn(rate_before, 1)}%."
        if peak:
            several = len(peak["days"]) > 1
            text += (f" {vn(peak['share'])}% số đơn hủy rơi vào {'các ngày' if several else 'ngày'} {', '.join(map(short_day, peak['days']))}."
                     f" Không tính {'những' if several else ''} ngày này, tỷ lệ hủy là {vn(peak['rate_without'], 1)}%.").replace("  ", " ")
        add("warn", f"Tỷ lệ hủy lên {vn(rate, 1)}%", text)

    old = sum(1 for i in stock if (i["inventory_age_days"] or 0) > 2)
    if old:
        add("warn", f"{vn(old)} SKU có số tồn cũ hơn 2 ngày", "Đề xuất đặt hàng có thể sai vì dựa trên số tồn này.", "#/nap-du-lieu", "Nạp tồn kho")

    if forecast_until is None or (forecast_until - today).days < 3:
        add("warn", "Dự báo sắp hết hạn" if forecast_until else "Chưa có dự báo nhu cầu",
            f"Ngày dự báo cuối cùng là {short_day(forecast_until)}." if forecast_until else "Trang Mô hình AI cho biết API dự báo đã sẵn sàng chưa.",
            "#/mo-hinh", "Xem mô hình")

    slow = [i for i in stock if (i["days_of_cover"] or 0) > 90 and (i["on_hand"] or 0) > 0]
    if slow:
        value = sum(i["on_hand"] * (i["price"] or 0) for i in slow)
        add("info", f"{vn(len(slow))} SKU đủ bán hơn 90 ngày", f"Lượng tồn trị giá {money(value)} theo giá bán. Nên xả bớt hoặc dừng nhập.", "#/san-pham?tt=ton-nhieu", "Xem sản phẩm")

    quiet = days - current["active_days"]
    if days <= 90 and previous["active_days"] and quiet >= max(2, days * 0.2):
        add("info", f"{vn(quiet)} trong {vn(days)} ngày không có đơn",
            f"Kỳ trước có đơn ở {vn(previous['active_days'])} ngày, nên mức tăng giảm so với kỳ trước chỉ để tham khảo.")
    order = {"bad": 0, "warn": 1, "info": 2}
    return sorted(found, key=lambda item: order[item["level"]])
