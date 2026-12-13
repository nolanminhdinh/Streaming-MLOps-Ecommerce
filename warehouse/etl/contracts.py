"""Hợp đồng dữ liệu nguồn: kiểm tra mỗi đơn có đủ cột bắt buộc, đúng kiểu, đúng phiên bản.

"Hợp đồng" (warehouse/contracts/orders-v1.json) là bản mô tả mà nguồn dữ liệu cam kết tuân theo:
cột nào bắt buộc, kiểu gì. Quy tắc:
  - Nguồn THÊM cột mới thì vẫn an toàn: cột lạ được giữ lại trong bản gốc, không làm hỏng ETL.
  - Thay đổi PHÁ VỠ (thiếu cột bắt buộc, sai kiểu, phiên bản schema không phải 1.x) thì dòng đó
    bị cách ly kèm mã lỗi CONTRACT_..., không bị ép về giá trị mặc định.
"""
from datetime import date, datetime
from functools import lru_cache
import json
import math
from numbers import Real
from pathlib import Path


@lru_cache(maxsize=1)
def order_contract():
    """Đọc tệp hợp đồng orders-v1.json (chỉ đọc một lần rồi nhớ lại)."""
    return json.loads((Path(__file__).resolve().parents[1] / "contracts/orders-v1.json").read_text(encoding="utf-8"))


def missing(value):
    """Giá trị coi là thiếu: None, NaN, hoặc chuỗi rỗng / chỉ có khoảng trắng."""
    return value is None or (isinstance(value, Real) and math.isnan(float(value))) or (isinstance(value, str) and not value.strip())


def check_order_contract(row, platform):
    """Kiểm tra một dòng đơn theo hợp đồng; trả về danh sách mã lỗi (rỗng nghĩa là đạt).

    Ví dụ mã lỗi: CONTRACT_MISSING_QUANTITY (thiếu cột quantity), CONTRACT_INVALID_TYPE_QUANTITY
    (quantity không phải số), CONTRACT_UNSUPPORTED_VERSION (phiên bản schema không được hỗ trợ).
    """
    spec = order_contract()
    errors = []
    # Phiên bản schema có thể nằm ở cột schema_version hoặc _schema_version. Kiểm tra cả hai: trong một
    # bảng trộn nhiều nguồn, cột không có sẽ mang NaN và không được che mất phiên bản sai ở cột còn lại.
    # Chỉ chấp nhận dạng "1" hoặc "1.x".
    for version in (row.get("schema_version"), row.get("_schema_version")):
        if missing(version):continue
        parts = str(version).split(".")
        if not all(p.isdigit() for p in parts) or len(parts) > 2 or parts[0] != "1":
            if "CONTRACT_UNSUPPORTED_VERSION" not in errors:errors.append("CONTRACT_UNSUPPORTED_VERSION")
    # Cột bắt buộc = cột chung cho mọi sàn + cột riêng của sàn này; mỗi cột có kiểu mong đợi.
    fields = {**spec["common_required"], **spec["platform_required"].get(platform, {})}
    for name, kind in fields.items():
        value = row.get(name)
        if missing(value):
            errors.append("CONTRACT_MISSING_" + name.upper())
            continue
        valid = False
        if kind == "number":
            try:
                valid = not isinstance(value, bool) and math.isfinite(float(value))
            except (TypeError, ValueError, OverflowError):
                pass
        elif kind == "identifier":
            valid = isinstance(value, str) or (isinstance(value, Real) and not isinstance(value, bool) and math.isfinite(float(value)))
        elif kind == "string":
            valid = isinstance(value, str)
        elif kind == "timestamp":
            valid = isinstance(value, (str, datetime, date))
        if not valid:
            errors.append("CONTRACT_INVALID_TYPE_" + name.upper())
    # Cột không bắt buộc nếu có thì phải là một giá trị đơn, không được là danh sách hay object lồng nhau.
    for name in spec["optional_scalar_fields"]:
        if isinstance(row.get(name), (dict, list, tuple, set)):
            errors.append("CONTRACT_INVALID_TYPE_" + name.upper())
    return errors


def safe_scalar_source(row):
    """Bản sao của dòng để chuẩn hóa: cột đã biết mà mang giá trị lồng nhau (dict, list...) được thay bằng None.

    Nhờ vậy một giá trị hỏng không làm sập bước chuẩn hóa của cả lô. Giá trị gốc vẫn được giữ
    trong raw_payload để xem lại; cột lạ (nguồn mới thêm) vẫn giữ nguyên.
    """
    spec = order_contract()
    known = set(spec["common_required"]) | set(spec["optional_scalar_fields"]) | {"sku"}
    for fields in spec["platform_required"].values(): known.update(fields)
    return {k: None if k in known and isinstance(v, (dict, list, tuple, set)) else v for k,v in row.items()}
