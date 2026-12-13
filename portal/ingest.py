"""Nạp dữ liệu từ tệp, API hoặc hệ thống ngoài vào đúng đường của pipeline: Kafka → MinIO → ETL → kho.

Cổng điều hành không ghi thẳng vào kho. Bước "chạy thử" dùng lại chính mã ETL (hợp nhất schema, hợp đồng
orders-v1, kiểm định, xung đột mã đơn, khử trùng) nên số hợp lệ/cách ly báo trước khớp với kết quả thật.
"""
from __future__ import annotations

import csv
import io
import json
import logging
import math
import re
import secrets
import threading
import time
import unicodedata
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from portal import reporting
from portal.settings import (BUCKET, DATA, GROUP_INVENTORY, GROUP_ORDERS, KAFKA, STORE, TOPIC_INVENTORY,
                             TOPIC_ORDERS, read_json, write_json)

LOG = logging.getLogger("portal.ingest")
MAX_BYTES = 10 * 1024 * 1024
MAX_ROWS = 5000
BATCHES = STORE / "batches"

# Trường nguồn mà ETL thật sự dùng. Mọi cột khác trong tệp (tên, số điện thoại, địa chỉ người mua…) bị bỏ
# trước khi gửi, để dữ liệu cá nhân không đi vào Kafka và kho thô.
FIELDS = {
    "shopee": {
        "required": ["order_sn", "item_sku", "quantity", "order_status", "create_time", "original_price",
                     "total_order_value", "buyer_total_amount"],
        "optional": ["order_line_id", "item_name", "model_name", "shop_id", "shop_name", "update_time", "pay_time",
                     "shipped_time", "completed_time", "cancel_time", "cancel_reason", "model_discounted_price",
                     "seller_discount", "shopee_discount", "voucher_from_seller", "voucher_from_shopee",
                     "commission_fee", "service_fee", "transaction_fee", "actual_shipping_fee",
                     "estimated_shipping_fee", "payment_method", "cod", "shipping_carrier", "state", "city", "district",
                     "item_weight"]},
    "tiktok": {
        "required": ["order_id", "seller_sku", "quantity", "order_status", "created_time", "item_original_price",
                     "sub_total", "total_amount"],
        "optional": ["order_line_id", "product_name", "shop_id", "shop_name", "updated_time", "paid_time",
                     "shipped_time", "completed_time", "cancelled_time", "item_cancel_reason", "item_sale_price",
                     "seller_discount", "platform_discount", "shipping_fee", "original_shipping_fee", "tax_amount",
                     "payment_method", "is_cod", "shipping_provider", "region_state", "city_town", "district"]},
    "inventory": {
        "required": ["sku", "stock_on_hand", "loaded_at"],
        "optional": ["product_name", "category", "safety_stock", "reorder_point", "lead_time_days",
                     "incoming_stock", "restock_eta"]},
}
LABELS = {
    "order_sn": "Mã đơn", "order_id": "Mã đơn", "item_sku": "Mã SKU", "seller_sku": "Mã SKU", "sku": "Mã SKU",
    "quantity": "Số lượng", "order_status": "Trạng thái đơn", "create_time": "Thời điểm tạo",
    "created_time": "Thời điểm tạo", "original_price": "Giá niêm yết", "item_original_price": "Giá niêm yết",
    "total_order_value": "Tổng trước giảm", "sub_total": "Tổng trước giảm", "buyer_total_amount": "Người mua trả",
    "total_amount": "Người mua trả", "stock_on_hand": "Tồn hiện có", "loaded_at": "Thời điểm chụp tồn",
}
# Tên cột hay gặp trong tệp xuất tiếng Việt của sàn hoặc tệp tự lập; chỉ dùng để GỢI Ý, người dùng xác nhận.
ALIASES = {
    "order_sn": ["ma don hang", "ma don", "order sn", "order id"],
    "order_id": ["ma don hang", "ma don", "order id", "order sn"],
    "item_sku": ["sku phan loai hang", "sku san pham", "ma sku", "sku", "seller sku", "item sku"],
    "seller_sku": ["seller sku", "sku nguoi ban", "ma sku", "sku", "item sku"],
    "sku": ["ma sku", "sku san pham", "item sku", "seller sku", "ma san pham"],
    "quantity": ["so luong", "sl", "qty", "quantity"],
    "order_status": ["trang thai don hang", "trang thai", "order status", "status"],
    "create_time": ["ngay dat hang", "thoi gian tao don", "ngay tao", "thoi diem tao", "created time", "order date"],
    "created_time": ["ngay dat hang", "thoi gian tao don", "ngay tao", "thoi diem tao", "create time", "order date"],
    "original_price": ["gia goc", "don gia", "gia niem yet", "unit price", "price"],
    "item_original_price": ["gia goc", "don gia", "gia niem yet", "sku unit original price", "unit price", "price"],
    "total_order_value": ["tong gia ban", "tong gia tri don hang", "thanh tien", "subtotal", "sub total"],
    "sub_total": ["tong gia ban", "tong gia tri don hang", "thanh tien", "sku subtotal before discount", "subtotal"],
    "buyer_total_amount": ["tong so tien nguoi mua thanh toan", "nguoi mua tra", "tong thanh toan", "total amount"],
    "total_amount": ["tong so tien nguoi mua thanh toan", "nguoi mua tra", "tong thanh toan", "order amount"],
    "item_name": ["ten san pham", "product name"],
    "product_name": ["ten san pham", "item name"],
    "shop_name": ["ten shop", "gian hang", "ten gian hang"],
    "payment_method": ["phuong thuc thanh toan"],
    "state": ["tinh thanh pho", "tinh", "province"],
    "region_state": ["tinh thanh pho", "tinh", "province"],
    "city": ["quan huyen", "tp quan huyen"],
    "update_time": ["thoi gian cap nhat", "updated time"],
    "updated_time": ["thoi gian cap nhat", "update time"],
    "shipping_carrier": ["don vi van chuyen"],
    "shipping_provider": ["don vi van chuyen"],
    "stock_on_hand": ["ton kho", "ton hien co", "so luong ton", "stock"],
    "loaded_at": ["thoi diem chup", "ngay kiem ke", "thoi gian"],
    "category": ["danh muc", "nganh hang"],
    "lead_time_days": ["thoi gian cho hang", "lead time"],
}
# Trạng thái tiếng Việt → mã của sàn. Giá trị lạ được giữ nguyên để bộ kiểm định cách ly, không đoán.
STATUS_VI = {
    "cho thanh toan": "UNPAID", "chua thanh toan": "UNPAID", "cho lay hang": "READY_TO_SHIP",
    "cho giao hang": "READY_TO_SHIP", "dang giao": "SHIPPED", "da giao": "DELIVERED", "hoan thanh": "COMPLETED",
    "hoan tat": "COMPLETED", "da huy": "CANCELLED", "huy": "CANCELLED", "tra hang": "TO_RETURN",
}
NUMERIC = {
    "quantity", "original_price", "item_original_price", "total_order_value", "sub_total", "buyer_total_amount",
    "total_amount", "model_discounted_price", "item_sale_price", "seller_discount", "shopee_discount",
    "platform_discount", "voucher_from_seller", "voucher_from_shopee", "commission_fee", "service_fee",
    "transaction_fee", "actual_shipping_fee", "estimated_shipping_fee", "shipping_fee", "original_shipping_fee",
    "tax_amount", "item_weight", "stock_on_hand", "safety_stock", "reorder_point", "lead_time_days", "incoming_stock",
}
TIMES = {
    "create_time", "created_time", "update_time", "updated_time", "pay_time", "paid_time", "shipped_time",
    "completed_time", "cancel_time", "cancelled_time", "loaded_at", "restock_eta",
}


def plain(value) -> str:
    """Chuẩn hóa để so tên: bỏ dấu, chữ thường, gộp ký tự đặc biệt thành khoảng trắng."""
    text = unicodedata.normalize("NFD", str(value or "").replace("đ", "d").replace("Đ", "D"))
    text = "".join(c for c in text if unicodedata.category(c) != "Mn").lower()
    return re.sub(r"[^a-z0-9]+", " ", text).strip()


def blank(value) -> bool:
    """Ô trống: None, NaN hoặc chuỗi chỉ có khoảng trắng."""
    return value is None or (isinstance(value, float) and math.isnan(value)) or (isinstance(value, str) and not value.strip())


# ───────────────────────── Đọc tệp ─────────────────────────

def decode_text(payload: bytes) -> str:
    """Giải mã nội dung tệp văn bản: thử UTF-16 (nếu có dấu BOM), UTF-8, rồi bảng mã Windows tiếng Việt (cp1258)."""
    encodings = ["utf-16"] if payload[:2] in (b"\xff\xfe", b"\xfe\xff") else ["utf-8-sig", "cp1258"]
    for encoding in encodings:
        try:
            return payload.decode(encoding)
        except UnicodeDecodeError:
            continue
    raise ValueError("Không đọc được bảng mã của tệp. Hãy lưu lại dạng UTF-8.")


def find_records(value, path: str | None = None) -> list[dict]:
    """Danh sách bản ghi trong JSON: theo đường dẫn người dùng nhập, hoặc danh sách đối tượng đầu tiên gặp."""
    if path:
        for key in path.strip(". ").split("."):
            if isinstance(value, list) and key.isdigit() and int(key) < len(value):
                value = value[int(key)]
            elif isinstance(value, dict) and key in value:
                value = value[key]
            else:
                raise ValueError(f"Không thấy “{key}” trong dữ liệu trả về. Kiểm tra lại đường dẫn tới danh sách.")
    if isinstance(value, list):
        return [item for item in value if isinstance(item, dict)]
    if isinstance(value, dict):
        for item in value.values():
            if isinstance(item, (list, dict)) and item:
                found = find_records(item)
                if found:
                    return found
        if any(key in value for key in ("order_sn", "order_id", "sku")):
            return [value]
    return []


def parse_file(filename: str, payload: bytes) -> list[dict]:
    """Đọc tệp tải lên (CSV, JSON hoặc Excel, tối đa 10 MB) thành danh sách bản ghi."""
    if not payload:
        raise ValueError("Tệp rỗng.")
    if len(payload) > MAX_BYTES:
        raise ValueError("Tệp lớn hơn 10 MB. Hãy chia nhỏ rồi tải lên từng phần.")
    suffix = Path(filename or "").suffix.lower()
    if suffix in {".xlsx", ".xlsm"}:
        records = parse_excel(payload)
    elif suffix in {".jsonl", ".ndjson", ".json"}:
        try:
            content = decode_text(payload)
            records = (find_records(json.loads(content)) if suffix == ".json"
                       else [json.loads(line) for line in content.splitlines() if line.strip()])
        except json.JSONDecodeError as exc:
            raise ValueError(f"Tệp JSON sai cú pháp ở dòng {exc.lineno}.") from exc
    elif suffix in {".csv", ".tsv", ".txt"}:
        content = decode_text(payload)
        first = content.split("\n", 1)[0]
        delimiter = max(",;\t|", key=first.count)
        # Cột raw_payload của bản xuất Shopee dài hơn giới hạn mặc định của mô-đun csv.
        csv.field_size_limit(MAX_BYTES)
        records = [dict(r) for r in csv.DictReader(io.StringIO(content), delimiter=delimiter)]
        for record in records:
            record.pop(None, None)
    else:
        raise ValueError("Chỉ nhận tệp CSV, Excel (.xlsx), JSON hoặc JSONL.")
    records = [r for r in records if isinstance(r, dict) and any(not blank(v) for v in r.values())]
    if not records:
        raise ValueError("Không tìm thấy dòng dữ liệu nào trong tệp.")
    if len(records) > MAX_ROWS:
        raise ValueError(f"Tệp có {len(records):,} dòng; mỗi lần nhận tối đa {MAX_ROWS:,} dòng.".replace(",", "."))
    return records


def parse_excel(payload: bytes) -> list[dict]:
    """Đọc trang tính đầu tiên của tệp Excel; dòng đầu là tên cột, bỏ các dòng trống."""
    from openpyxl import load_workbook
    try:
        sheet = load_workbook(io.BytesIO(payload), read_only=True, data_only=True).active
        table = [row for row in sheet.iter_rows(values_only=True) if any(not blank(c) for c in row)]
    except Exception as exc:
        raise ValueError("Không mở được tệp Excel. Tệp có thể hỏng hoặc được đặt mật khẩu.") from exc
    start = next((i for i, row in enumerate(table) if sum(not blank(c) for c in row) >= 2), None)
    if start is None:
        raise ValueError("Trang tính đầu tiên không có dữ liệu.")
    names = [str(c).strip() if not blank(c) else f"cot_{i + 1}" for i, c in enumerate(table[start])]
    return [dict(zip(names, row)) for row in table[start + 1:]]


# ───────────────────────── Ánh xạ cột ─────────────────────────

def columns_of(records: list[dict]) -> list[str]:
    """Tên các cột xuất hiện trong 200 bản ghi đầu, giữ thứ tự gặp."""
    return list(dict.fromkeys(str(key) for record in records[:200] for key in record))


def detect_kind(columns: list[str]) -> str | None:
    """Đoán loại dữ liệu theo tên cột: đơn Shopee, đơn TikTok hay tồn kho; không đoán được thì trả None."""
    names = set(columns)
    if names & {"order_sn", "item_sku"}:
        return "shopee"
    if "seller_sku" in names or {"order_id", "created_time"} <= names:
        return "tiktok"
    if "stock_on_hand" in names or {plain(c) for c in columns} & set(ALIASES["stock_on_hand"]):
        return "inventory"
    return None


def suggest_mapping(kind: str, columns: list[str]) -> dict[str, str]:
    """Gợi ý ghép cột trong tệp với trường của hợp đồng dữ liệu (trùng tên, hoặc tên tiếng Việt hay gặp); người dùng xác nhận lại."""
    by_name = {plain(c): c for c in reversed(columns)}
    mapping = {}
    for field in FIELDS[kind]["required"] + FIELDS[kind]["optional"]:
        if field in columns:
            mapping[field] = field
            continue
        for alias in [plain(field), *ALIASES.get(field, [])]:
            if alias in by_name:
                mapping[field] = by_name[alias]
                break
    return mapping


def number(value):
    """Số, hoặc giá trị gốc khi không chắc. Không đổi chuỗi sai kiểu thành 0: ETL phải thấy lỗi để cách ly."""
    if not isinstance(value, str):
        return value
    text = re.sub(r"[\s₫]|(?:vnd|đ)$", "", value.strip(), flags=re.I)
    if re.fullmatch(r"-?\d{1,3}(\.\d{3})+(,\d+)?", text):      # 1.250.000 hoặc 1.250.000,5 (kiểu Việt Nam)
        text = text.replace(".", "").replace(",", ".")
    elif re.fullmatch(r"-?\d{1,3}(,\d{3})+(\.\d+)?", text):    # 1,250,000.5
        text = text.replace(",", "")
    elif re.fullmatch(r"-?\d+,\d{1,2}", text):
        text = text.replace(",", ".")
    try:
        parsed = float(text)
    except ValueError:
        return value
    if not math.isfinite(parsed):
        return value
    return int(parsed) if parsed.is_integer() else parsed


def timestamp(value, vietnam_time: bool = True) -> str:
    """ISO có múi giờ. Giờ không kèm múi giờ được hiểu theo lựa chọn của người dùng (mặc định giờ Việt Nam)."""
    text = value.isoformat() if isinstance(value, datetime) else str(value).strip()
    match = re.fullmatch(r"(\d{1,2})[/-](\d{1,2})[/-](\d{4})(?:[ T](\d{1,2}:\d{2}(?::\d{2})?))?", text)
    if match:                                                    # 31/12/2026 14:05 (ngày/tháng/năm)
        clock = match[4] or "00:00"
        text = f"{match[3]}-{int(match[2]):02d}-{int(match[1]):02d}T{'0' + clock if clock[1] == ':' else clock}"
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text
    if parsed.tzinfo is None:
        return parsed.isoformat() + ("+07:00" if vietnam_time else "+00:00")
    return parsed.isoformat()


def to_events(kind: str, records: list[dict], mapping: dict[str, str], batch_id: str, vietnam_time: bool = True) -> list[dict]:
    """Đổi bản ghi trong tệp thành sự kiện đúng định dạng producer gửi lên Kafka (theo bảng ghép cột), gắn mã lô; bỏ mọi cột ngoài hợp đồng."""
    allowed = set(FIELDS[kind]["required"]) | set(FIELDS[kind]["optional"])
    mapping = {field: column for field, column in mapping.items() if field in allowed and column}
    events = []
    for record in records:
        event = {}
        for field, column in mapping.items():
            value = record.get(column)
            if blank(value):
                continue
            if field in NUMERIC:
                value = number(value)
            elif field in TIMES:
                value = timestamp(value, vietnam_time)
            elif field == "order_status":
                value = STATUS_VI.get(plain(value), value)
            elif not isinstance(value, (dict, list)):
                value = str(value).strip()
            event[field] = value
        if kind != "inventory":
            event["_platform"] = kind
        event["_ingest_batch_id"] = batch_id
        events.append(event)
    return events


def order_key(event: dict) -> str:
    """Mã dùng để theo dõi sự kiện trong lô: mã đơn (Shopee/TikTok) hoặc SKU (tồn kho)."""
    return str(event.get("order_sn") or event.get("order_id") or event.get("sku") or "")


# ───────────────────────── Chạy thử bằng mã ETL thật ─────────────────────────

REASONS = {
    "NON_POSITIVE_QUANTITY": "Số lượng không dương", "OUTLIER_QUANTITY": "Số lượng vượt 100",
    "NON_INTEGER_QUANTITY": "Số lượng không nguyên", "INVALID_PLATFORM": "Sàn không hợp lệ",
    "INVALID_ORDER_STATUS": "Trạng thái đơn không nằm trong danh mục",
    "ORDER_IDENTITY_CONFLICT": "Mã đơn đã thuộc về đơn khác",
    "INVALID_CREATE_TIMESTAMP": "Thời điểm tạo không đọc được",
    "PAY_TIME_BEFORE_CREATE_TIME": "Thanh toán trước khi tạo đơn",
    "SHIP_TIME_BEFORE_PAY_TIME": "Giao hàng trước khi thanh toán",
    "COMPLETE_TIME_BEFORE_SHIP_TIME": "Hoàn tất trước khi giao",
    "CANCEL_TIME_BEFORE_CREATE_TIME": "Hủy trước khi tạo đơn",
}
REASON_PREFIXES = (
    ("CONTRACT_MISSING_", "Thiếu trường bắt buộc: "), ("CONTRACT_INVALID_TYPE_", "Sai kiểu dữ liệu: "),
    ("MISSING_", "Thiếu: "), ("NEGATIVE_", "Giá trị âm: "), ("OUTLIER_", "Giá trị bất thường: "),
    ("TOO_LONG_", "Quá dài: "), ("INVALID_", "Không hợp lệ: "),
)


def explain(code: str) -> str:
    """Đổi mã lý do cách ly của ETL thành câu tiếng Việt dễ hiểu."""
    if code in REASONS:
        return REASONS[code]
    for prefix, text in REASON_PREFIXES:
        if code.startswith(prefix):
            field = code[len(prefix):].removesuffix("_TYPE").lower()
            return text + LABELS.get(field, field).lower()
    return code


def dry_run(kind: str, events: list[dict]) -> dict:
    """Kết quả mong đợi nếu gửi: hợp lệ, trùng, bị cách ly kèm lý do; chưa gửi gì vào Kafka."""
    if kind == "inventory":
        return dry_run_inventory(events)
    import pandas as pd
    from warehouse.etl.data_validation import DataValidator
    from warehouse.etl.identity import CONFLICT_REASON, split_identity_conflicts, stored_create_times
    from warehouse.etl.transform import clean_data, deduplicate_lines, unify_schema
    frame = clean_data(unify_schema(pd.DataFrame(events)), preserve_invalid=True)
    frame["_row"] = range(len(frame))
    valid, rejected, _ = DataValidator().validate(frame)
    valid, conflicts = split_identity_conflicts(
        valid, lookup=lambda keys: stored_create_times(keys, engine=reporting.engine()))
    problems = [{"row": int(r["_row"]) + 1, "order_id": r.get("order_id"), "codes": str(r["rejection_reasons"]).split("; ")}
                for r in rejected.to_dict("records")]
    problems += [{"row": int(r["_row"]) + 1, "order_id": r.get("order_id"), "codes": [CONFLICT_REASON]}
                 for r in conflicts.to_dict("records")]
    valid, duplicates = deduplicate_lines(valid)
    existing = existing_lines(valid)
    dates = valid["order_date"].dropna() if len(valid) else []
    counts = Counter(code for p in problems for code in set(p["codes"]))
    labelled = sorted(({**p, "labels": [explain(c) for c in p["codes"]]} for p in problems), key=lambda p: p["row"])
    return {
        "total": len(events), "valid": len(valid), "duplicates": int(duplicates), "rejected": len(problems),
        "updates": existing, "new": len(valid) - existing,
        "reasons": [{"code": c, "label": explain(c), "rows": n} for c, n in counts.most_common()],
        "problems": labelled[:100],
        "skus": int(valid["sku"].nunique()) if len(valid) else 0,
        "orders": int(valid["order_id"].nunique()) if len(valid) else 0,
        "revenue": float(valid.loc[~valid["is_cancelled"], "buyer_total_amount"].sum()) if len(valid) else 0.0,
        "date_from": str(min(dates)) if len(dates) else None, "date_to": str(max(dates)) if len(dates) else None,
        "masked_ids": sum("*" in order_key(e) for e in events)}


def existing_lines(valid) -> int:
    """Đếm số dòng hợp lệ đã có sẵn trong kho (cùng mã đơn, sàn, mã dòng): gửi lại sẽ chỉ cập nhật, không thêm dòng mới."""
    if not len(valid):
        return 0
    stored = reporting.rows("""SELECT order_id, platform, source_line_id FROM public.fact_orders
                               WHERE order_id = ANY(:ids)""", ids=sorted({str(v) for v in valid["order_id"]}))
    known = {(r["order_id"], r["platform"], r["source_line_id"]) for r in stored}
    return sum((str(a), b, str(c)) in known
               for a, b, c in zip(valid["order_id"], valid["platform"], valid["source_line_id"]))


def dry_run_inventory(events: list[dict]) -> dict:
    """Chạy thử dữ liệu tồn kho bằng chính hàm chuẩn bị của consumer tồn kho; báo dòng nào lỗi và vì sao."""
    from ingestion.consumer_inventory_to_postgres import prepare_snapshots
    problems = []
    for index, event in enumerate(events):
        try:
            prepare_snapshots([event])
        except (ValueError, TypeError) as exc:
            problems.append({"row": index + 1, "order_id": event.get("sku"), "codes": ["INVENTORY"], "labels": [str(exc)]})
    good = len(events) - len(problems)
    reasons = [{"code": "INVENTORY", "label": "Snapshot tồn kho không hợp lệ", "rows": len(problems)}] if problems else []
    return {"total": len(events), "valid": good, "duplicates": 0, "rejected": len(problems), "updates": 0, "new": good,
            "reasons": reasons, "problems": problems[:100], "skus": len({e.get("sku") for e in events}), "orders": 0,
            "revenue": 0.0, "date_from": None, "date_to": None, "masked_ids": 0}


# ───────────────────────── Gửi Kafka và theo dõi ─────────────────────────

def make_producer():
    """Tạo Kafka producer: chờ đủ bản sao xác nhận (acks=all), thử lại 3 lần, nén lz4, gửi JSON."""
    from kafka import KafkaProducer
    return KafkaProducer(bootstrap_servers=KAFKA, acks="all", retries=3, linger_ms=50, batch_size=32 * 1024,
                         compression_type="lz4", max_block_ms=10000, request_timeout_ms=15000,
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode("utf-8"))


def committed_offsets(group: str, topic: str) -> dict[int, int]:
    """Offset đã commit của một consumer group trên từng partition (để biết consumer đã đọc tới đâu)."""
    from kafka import KafkaAdminClient
    admin = KafkaAdminClient(bootstrap_servers=KAFKA, request_timeout_ms=8000)
    try:
        return {tp.partition: meta.offset for tp, meta in admin.list_consumer_group_offsets(group).items() if tp.topic == topic}
    finally:
        admin.close()


class Batches:
    """Mỗi lần nạp là một lô có mã riêng; tệp lô chỉ giữ mã đơn và mốc offset, không giữ nội dung đơn."""

    PATTERN = re.compile(r"(UPL|API|PSH)\d{14}[0-9A-F]{4}")

    def __init__(self):
        self.lock = threading.Lock()

    @staticmethod
    def new_id(source: str) -> str:
        """Mã lô mới: UPL (tải tệp) / API (kéo API) / PSH (hệ thống ngoài đẩy) + thời điểm + 4 ký tự ngẫu nhiên."""
        prefix = {"file": "UPL", "connector": "API", "push": "PSH"}[source]
        return prefix + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + secrets.token_hex(2).upper()

    def publish(self, kind: str, events: list[dict], batch_id: str, source: str, label: str, expected: dict | None = None) -> dict:
        """Ghi tệp lô rồi gửi các sự kiện lên Kafka ở luồng nền; trả thông tin lô ngay."""
        batch = {"id": batch_id, "kind": kind, "source": source, "label": label, "created_at": time.time(),
                 "total": len(events), "acked": 0, "status": "sending", "error": None, "offsets": {},
                 "keys": sorted({order_key(e) for e in events}),
                 "expected": {k: expected[k] for k in ("valid", "duplicates", "rejected")} if expected else None}
        self.save(batch)
        answer = self.public(batch)
        threading.Thread(target=self.send, args=(batch, events), daemon=True, name=batch_id).start()
        return answer

    def send(self, batch: dict, events: list[dict], producer=None) -> dict:
        """Gửi từng sự kiện lên đúng topic, chờ Kafka xác nhận, ghi lại offset để theo dõi lô."""
        topic = TOPIC_INVENTORY if batch["kind"] == "inventory" else TOPIC_ORDERS
        try:
            producer = producer or make_producer()
            pending = []
            for event in events:
                key = order_key(event)
                pending.append(producer.send(topic, key=key.encode("utf-8") if key else None, value=event))
            producer.flush(timeout=45)
            for future in pending:
                meta = future.get(timeout=15)
                batch["acked"] += 1
                partition = str(meta.partition)
                batch["offsets"][partition] = max(batch["offsets"].get(partition, -1), meta.offset)
            batch["status"] = "sent"
        except Exception as exc:
            LOG.exception("Gửi lô %s thất bại", batch["id"])
            batch.update(status="error", error=f"Kafka chỉ xác nhận {batch['acked']}/{batch['total']} bản tin "
                                               f"({type(exc).__name__}). Gửi lại cùng dữ liệu là an toàn: dòng đã có "
                                               "được cập nhật, không sinh bản trùng.")
        finally:
            batch["sent_at"] = time.time()
            if producer is not None:
                producer.close(timeout=5)
            self.save(batch)
        return batch

    def save(self, batch: dict):
        """Ghi tệp trạng thái lô vào data/portal/batches/."""
        with self.lock:
            write_json(BATCHES / (batch["id"] + ".json"), batch)

    @staticmethod
    def public(batch: dict) -> dict:
        """Bản lô để trả cho trang (bỏ danh sách mã đơn)."""
        return {k: v for k, v in batch.items() if k != "keys"}

    def list(self, limit: int = 20) -> list[dict]:
        """Các lô gần nhất, mới nhất trước."""
        if not BATCHES.is_dir():
            return []
        found = [b for b in (read_json(p) for p in BATCHES.glob("*.json")) if b]
        found.sort(key=lambda b: b["created_at"], reverse=True)
        return [self.public(b) for b in found[:limit]]

    def track(self, batch_id: str) -> dict:
        """Lô đang ở đâu: Kafka → kho thô → kho dữ liệu; mỗi bước lấy bằng chứng từ chính tầng đó."""
        if not self.PATTERN.fullmatch(batch_id):
            raise ValueError("Mã lô không hợp lệ.")
        batch = read_json(BATCHES / (batch_id + ".json"))
        if not batch:
            raise LookupError("Không tìm thấy lô này.")
        result = self.public(batch)
        result["stages"] = {"kafka": batch["status"] == "sent", "lake": False, "warehouse": False}
        if batch["status"] != "sent":
            return result
        inventory = batch["kind"] == "inventory"
        committed = committed_offsets(GROUP_INVENTORY if inventory else GROUP_ORDERS, TOPIC_INVENTORY if inventory else TOPIC_ORDERS)
        consumed = all(committed.get(int(p), 0) > offset for p, offset in batch["offsets"].items())
        result["stages"]["lake"] = consumed
        since = batch["created_at"] - 5
        if inventory:
            result["in_warehouse"] = reporting.one(
                """SELECT COUNT(*) AS n FROM public.fact_inventory_daily i JOIN public.dim_products p USING (product_key)
                   WHERE p.sku = ANY(:keys) AND i.loaded_at AT TIME ZONE 'UTC' >= to_timestamp(:since)""",
                keys=batch["keys"], since=since)["n"]
            result["stages"]["warehouse"] = consumed and result["in_warehouse"] > 0
            return result
        result["in_warehouse"] = reporting.one(
            """SELECT COUNT(*) AS n FROM public.fact_orders WHERE order_id = ANY(:keys) AND platform = :platform
               AND loaded_at AT TIME ZONE 'UTC' >= to_timestamp(:since)""",
            keys=batch["keys"], platform=batch["kind"], since=since)["n"]
        rejected = quarantined_rows(batch) if consumed else []
        result.update(rejected=len(rejected), rejected_rows=rejected[:50])
        # Worker quét kho thô theo chu kỳ: lô chỉ chắc chắn xong khi có mẻ ETL sau lúc gửi và không còn tệp chờ.
        status = read_json(DATA / "pipeline/status.json", {}) or {}
        checkpoint = read_json(DATA / "pipeline/checkpoint.json", {}) or {}
        result["stages"]["warehouse"] = bool(
            consumed and not status.get("pending_objects") and (checkpoint.get("last_success_at") or 0) > batch["sent_at"]
            and (result["in_warehouse"] or rejected))
        return result


def quarantined_rows(batch: dict) -> list[dict]:
    """Dòng của lô bị cách ly, đọc từ các mẻ ETL chạy sau khi gửi; khớp theo mã lô nằm trong bản tin gốc."""
    from portal.flow import etl_history, minio_client
    found, client = [], None
    for run in etl_history(60):
        if not run["quarantine_object"] or not run["completed_at"]:
            continue
        if datetime.fromisoformat(run["completed_at"]).timestamp() < batch["created_at"]:
            continue
        client = client or minio_client()
        response = client.get_object(BUCKET, run["quarantine_object"])
        try:
            lines = response.read().decode("utf-8").splitlines()
        finally:
            response.close()
            response.release_conn()
        for line in lines:
            if batch["id"] not in line:
                continue
            row = json.loads(line)
            codes = [c for c in str(row.get("rejection_reasons") or "").split("; ") if c]
            found.append({"order_id": row.get("order_id"), "sku": row.get("sku"), "quantity": row.get("quantity"),
                          "codes": codes, "labels": [explain(c) for c in codes]})
    return found


batches = Batches()
