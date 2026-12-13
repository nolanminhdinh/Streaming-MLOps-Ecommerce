"""Bước 2 của ETL (Transform): đưa đơn của hai sàn về cùng một cấu trúc và làm sạch.

Hai việc chính:
  1. unify_schema: Shopee và TikTok đặt tên cột khác nhau (ví dụ order_sn / order_id,
     item_sku / seller_sku). Hàm này đổi mỗi dòng sang một bộ cột chung, kèm mã dòng nguồn,
     thời điểm cập nhật ở nguồn, tệp gốc và kết quả kiểm tra hợp đồng dữ liệu.
  2. clean_data: đổi kiểu số và thời gian, đổi giờ về giờ Việt Nam, đánh dấu giá trị sai kiểu
     (cột _invalid_...), chuẩn hóa chữ, và (khi được yêu cầu) bỏ dòng trùng.
Trong pipeline thật (pipeline.py), clean_data chạy với preserve_invalid=True: không bỏ dòng nào
ở bước này, để mọi dòng đều đi qua kiểm định và dòng sai được cách ly kèm lý do.
"""

import logging
import os
from numbers import Real
from datetime import datetime

import numpy as np
import pandas as pd
from warehouse.etl.contracts import check_order_contract, safe_scalar_source

logger = logging.getLogger("etl.transform")

# Múi giờ nghiệp vụ: ngày bán hàng, ngày sale đôi, bảng ngày Dim_Dates đều tính theo giờ Việt Nam.
# Thời gian gốc (có ghi múi giờ, hoặc không ghi thì coi là UTC) được đổi sang giờ Việt Nam rồi bỏ phần
# múi giờ trước khi ghi vào cột TIMESTAMP của PostgreSQL.
BUSINESS_TZ = os.getenv("BUSINESS_TZ", "Asia/Ho_Chi_Minh")


def source_line_key(row):
    """Mã dòng hàng trong đơn (một đơn có thể có nhiều dòng, mỗi dòng một sản phẩm).

    Ưu tiên mã dòng do nguồn cung cấp (order_line_id, line_id, source_line_id). Nguồn cũ không có
    mã dòng thì mỗi SKU là một dòng, nên dùng "sku:<mã SKU>". Không xác định được thì trả về None.
    """
    for field in ("order_line_id", "line_id", "source_line_id"):
        value = row.get(field)
        if value is not None and pd.notna(value) and str(value).strip():
            if isinstance(value, Real) and float(value).is_integer():
                value = str(int(value))
            return str(value) if field == "source_line_id" else "id:" + str(value)
    sku = row.get("sku", row.get("item_sku") if row.get("_platform") == "shopee" else row.get("seller_sku"))
    return "sku:" + str(sku) if sku is not None and pd.notna(sku) and str(sku).strip() else None


def deduplicate_lines(df):
    """Bỏ dòng trùng (cùng mã đơn, mã dòng, sàn), giữ bản cập nhật mới nhất; trả về (bảng, số dòng đã bỏ)."""
    if "source_updated_at" in df:
        df = df.sort_values("source_updated_at", kind="stable", na_position="first")
    keys = ["order_id", "source_line_id"]
    if "platform" in df:
        keys.append("platform")
    # Dòng thiếu mã (đơn, dòng hoặc sàn) không bị coi là trùng nhau: chúng phải đi riêng tới bước kiểm định
    # để bị cách ly kèm lý do, thay vì biến mất như dòng trùng.
    identified = df[keys].notna().all(axis=1)
    duplicate = identified & df.duplicated(subset=keys, keep="last")
    return df.loc[~duplicate].copy(), int(duplicate.sum())


# ─────────────────────────────────────────────────────────────
# 1. ĐƯA HAI SÀN VỀ CÙNG CẤU TRÚC CỘT
# ─────────────────────────────────────────────────────────────

def unify_schema(df: pd.DataFrame) -> pd.DataFrame:
    """Đổi mỗi dòng đơn thô (Shopee hoặc TikTok) sang bộ cột chung dùng cho Fact_Orders.

    Ví dụ ghép cột (Shopee | TikTok -> cột chung):
      order_sn | order_id -> order_id;  item_sku | seller_sku -> sku;
      item_name | product_name -> product_name;  create_time | created_time -> create_time.
    Mỗi dòng kết quả có thêm: source_line_id (mã dòng), source_updated_at (lúc cập nhật ở nguồn),
    source_object / source_row (tệp và dòng gốc), raw_payload (bản gốc) và contract_errors.
    """
    if df.empty:
        return df

    # Xác định sàn. Thường cột _platform đã có (lấy từ đường dẫn tệp); nếu không thì đoán:
    # có cột order_sn là Shopee, chỉ có order_id là TikTok.
    if "_platform" not in df.columns:
        if "order_sn" in df.columns:
            df["_platform"] = "shopee"
        elif "order_id" in df.columns and "order_sn" not in df.columns:
            df["_platform"] = "tiktok"
        else:
            df["_platform"] = "unknown"

    unified_rows = []

    # Duyệt từng dòng dưới dạng dict (nhanh hơn nhiều so với df.iterrows()).
    records = df.to_dict(orient="records")
    for source_row in records:
        row = safe_scalar_source(source_row)
        platform = row.get("_platform", "unknown")
        contract_errors = check_order_contract(source_row, platform)

        # Sàn không xác định: chỉ giữ vài cột cơ bản; dòng này sẽ bị cách ly vì INVALID_PLATFORM.
        if platform == "shopee":
            unified = _unify_shopee_row(row)
        elif platform == "tiktok":
            unified = _unify_tiktok_row(row)
        else:
            unified = {"platform": platform, "order_id": row.get("order_id") or row.get("order_sn"),
                       "sku": row.get("sku"), "create_time": row.get("create_time"),
                       "quantity": row.get("quantity"), "order_status": row.get("order_status")}
        unified.update(source_line_id=source_line_key(row),
                       source_updated_at=next((row.get(key) for key in ("update_time", "updated_time", "updatedAt")
                                               if pd.notna(row.get(key)) and str(row.get(key)).strip()), None),
                       source_object=row.get("_source_object"), source_row=row.get("_source_row"),
                       raw_payload=source_row, contract_errors=contract_errors)
        unified_rows.append(unified)

    if not unified_rows:
        return pd.DataFrame()

    return pd.DataFrame(unified_rows)


def _present_text(value):
    """Chuỗi đã bỏ khoảng trắng hai đầu, hoặc None nếu thiếu.

    Cần hàm này vì trong lô trộn Shopee + TikTok, cột của sàn kia mang giá trị NaN, mà trong Python
    `NaN or x` vẫn trả về NaN (NaN được coi là "đúng"). Lỗi này từng làm mọi đơn TikTok bị gán
    mã cửa hàng rỗng (16/11/2026).
    """
    if value is None or (not isinstance(value, (dict, list, tuple, set)) and pd.isna(value)):
        return None
    text_value = str(value).strip()
    return text_value or None


# Tên phương thức thanh toán được hiểu là thu tiền khi giao hàng (COD).
COD_METHODS = {"cod", "cash on delivery", "thanh toán khi nhận hàng"}


def _is_cod(flag, payment_method) -> bool:
    """Đơn có phải thu tiền khi giao (COD) không: xét cờ của sàn (`cod` ở Shopee, `is_cod` ở TikTok Shop)
    hoặc tên phương thức thanh toán.

    Bộ kiểm định cần cờ này vì đơn COD giao hàng trước rồi mới thu tiền.
    """
    return ((_present_text(flag) or "").lower() in {"true", "1", "1.0", "t"}
            or (_present_text(payment_method) or "").lower() in COD_METHODS)


def _unify_shopee_row(row: dict | pd.Series) -> dict:
    """Đổi một dòng đơn Shopee sang bộ cột chung."""
    return {
        "order_id": row.get("order_sn"),
        "platform": "shopee",
        "sku": row.get("item_sku"),
        "product_name": row.get("item_name"),
        "category": row.get("model_name"),  # bộ sinh dữ liệu ghi ngành hàng vào cột model_name
        "shop_id": _present_text(row.get("shop_id")) or "",
        "shop_name": row.get("shop_name"),
        "order_status": row.get("order_status"),
        "is_cancelled": row.get("order_status") == "CANCELLED",
        "cancel_reason": row.get("cancel_reason"),
        "quantity": row.get("quantity", 0),
        "original_price": row.get("original_price", 0),
        "discounted_price": row.get("model_discounted_price"),
        "subtotal": row.get("total_order_value", 0),
        "buyer_total_amount": row.get("buyer_total_amount", 0),
        "seller_discount": row.get("seller_discount", 0),
        "platform_discount": row.get("shopee_discount", 0),
        "voucher_total": (
            _optional_amount(row.get("voucher_from_seller")) +
            _optional_amount(row.get("voucher_from_shopee"))
        ),
        "commission_fee": row.get("commission_fee", 0),
        "service_fee": row.get("service_fee", 0),
        "transaction_fee": row.get("transaction_fee", 0),
        "shipping_fee": row.get("actual_shipping_fee", 0),
        "original_shipping": row.get("estimated_shipping_fee", 0),
        "tax_amount": 0,  # đơn Shopee không tách riêng tiền thuế
        "payment_method": row.get("payment_method"),
        "is_cod": _is_cod(row.get("cod"), row.get("payment_method")),
        "carrier_name": row.get("shipping_carrier"),
        "shipping_carrier": row.get("shipping_carrier"),
        "state": row.get("state"),
        "city": row.get("city"),
        "district": row.get("district"),
        "country": row.get("country", "VN"),
        "weight_kg": row.get("item_weight"),
        "create_time": row.get("create_time"),
        "pay_time": row.get("pay_time"),
        "shipped_time": row.get("shipped_time"),
        "completed_time": row.get("completed_time"),
        "cancel_time": row.get("cancel_time"),
    }


def _optional_amount(value):
    """Phí không có thì tính là 0; phí có nhưng sai kiểu thì thành NaN để bước kiểm định cách ly dòng đó."""
    if isinstance(value, (dict, list, tuple, set)):
        return float("nan")
    return 0 if value is None or pd.isna(value) else pd.to_numeric(value, errors="coerce")


def _unify_tiktok_row(row: dict | pd.Series) -> dict:
    """Đổi một dòng đơn TikTok Shop sang bộ cột chung."""
    return {
        "order_id": row.get("order_id"),
        "platform": "tiktok",
        "sku": row.get("seller_sku"),
        "product_name": row.get("product_name"),
        "category": None,  # đơn TikTok mô phỏng không có ngành hàng
        # Đơn TikTok có tên cửa hàng nhưng không có mã cửa hàng, nên dùng tên làm mã để nhận diện
        # cửa hàng (khớp với scripts/seed_dim_tables.py và load.py).
        "shop_id": _present_text(row.get("shop_id")) or _present_text(row.get("shop_name")) or "",
        "shop_name": row.get("shop_name"),
        "order_status": row.get("order_status"),
        "is_cancelled": row.get("order_status") == "CANCELLED",
        "cancel_reason": row.get("item_cancel_reason"),
        "quantity": row.get("quantity", 0),
        "original_price": row.get("item_original_price", 0),
        "discounted_price": row.get("item_sale_price"),
        "subtotal": row.get("sub_total", 0),
        "buyer_total_amount": row.get("total_amount", 0),
        "seller_discount": row.get("seller_discount", 0),
        "platform_discount": row.get("platform_discount", 0),
        "voucher_total": 0,  # TikTok ghi giảm giá ở các cột khác, không có voucher riêng
        "commission_fee": 0,
        "service_fee": 0,
        "transaction_fee": 0,
        "shipping_fee": row.get("shipping_fee", 0),
        "original_shipping": row.get("original_shipping_fee", 0),
        "tax_amount": row.get("tax_amount", 0),
        "payment_method": row.get("payment_method"),
        "is_cod": _is_cod(row.get("is_cod"), row.get("payment_method")),
        "carrier_name": row.get("shipping_provider"),
        "shipping_carrier": row.get("shipping_provider"),
        "state": row.get("region_state"),
        "city": row.get("city_town"),
        "district": row.get("district"),
        "country": "VN",
        "weight_kg": None,  # đơn TikTok mô phỏng không có khối lượng
        "create_time": row.get("created_time"),
        "pay_time": row.get("paid_time"),
        "shipped_time": row.get("shipped_time"),
        "completed_time": row.get("completed_time"),
        "cancel_time": row.get("cancelled_time"),
    }


# ─────────────────────────────────────────────────────────────
# 2. LÀM SẠCH DỮ LIỆU
# ─────────────────────────────────────────────────────────────

def clean_data(df: pd.DataFrame, return_report: bool = False, preserve_invalid: bool = False):
    """Làm sạch bảng đơn đã đưa về cấu trúc chung.

    Tham số:
        df: bảng đầu vào (kết quả của unify_schema).
        return_report: True thì trả về (bảng, báo cáo); False thì chỉ trả về bảng.
        preserve_invalid: True thì CHỈ chuẩn hóa, không bỏ dòng nào (cách pipeline thật dùng: mọi dòng
                          đều qua kiểm định trước, sau đó mới bỏ trùng). False thì bỏ luôn dòng trùng,
                          thiếu mã, số lượng ngoài 1-100, giá âm (cách dùng cũ, còn trong vài script và test).
    Báo cáo ghi số dòng ban đầu, số dòng bị bỏ theo từng lý do và tỷ lệ giữ lại.
    """
    if df.empty:
        return (df, {}) if return_report else df

    original_count = len(df)
    df = df.copy()
    if "source_line_id" not in df:
        df["source_line_id"] = [source_line_key(row) for row in df.to_dict("records")]
    report = {"original_rows": original_count, "duplicates_removed": 0,
              "missing_key_removed": 0, "quantity_outliers_removed": 0, "price_outliers_removed": 0}

    # Bỏ dòng trùng theo (mã đơn, mã dòng, sàn). Trong pipeline thật bước này để sau kiểm định.
    if not preserve_invalid:
        df, report["duplicates_removed"] = deduplicate_lines(df)

    # Bỏ dòng thiếu mã đơn hoặc SKU (chỉ khi không giữ dòng sai).
    if not preserve_invalid:
        df = df.dropna(subset=["order_id", "sku"])
        report["missing_key_removed"] = original_count - report["duplicates_removed"] - len(df)

    # Đổi các cột tiền và số lượng sang kiểu số.
    numeric_cols = [
        "quantity", "original_price", "subtotal", "buyer_total_amount",
        "seller_discount", "platform_discount", "voucher_total",
        "commission_fee", "service_fee", "transaction_fee",
        "shipping_fee", "original_shipping", "tax_amount",
    ]
    for col in numeric_cols:
        if col in df.columns:
            converted = pd.to_numeric(df[col], errors="coerce")
            # Phí không bắt buộc mà bỏ trống thì tính là 0; có giá trị nhưng sai kiểu thì giữ NaN để bị cách ly.
            optional = col not in ("quantity", "original_price", "subtotal", "buyer_total_amount")
            df[col] = converted.mask(df[col].isna(), 0) if optional else converted
    # Giá sau giảm được phép bỏ trống, nhưng có giá trị mà không đọc được thành số thì đánh dấu sai kiểu.
    if "discounted_price" in df:
        converted = pd.to_numeric(df["discounted_price"], errors="coerce")
        df["_invalid_discounted_price"] = df["discounted_price"].notna() & converted.isna()
        df["discounted_price"] = converted
    # Tổng voucher = voucher người bán + voucher sàn. Nếu một thành phần sai kiểu, đánh dấu cả tổng là sai
    # để không bị hiểu nhầm thành "không có voucher" (0).
    if "raw_payload" in df:
        df["_invalid_voucher_total"] = df["raw_payload"].map(
            lambda row: any(pd.isna(_optional_amount(row.get(key)))
                            for key in ("voucher_from_seller", "voucher_from_shopee")))

    # Bỏ dòng có số lượng hoặc giá ngoài khoảng hợp lý (chỉ khi không giữ dòng sai).
    if "quantity" in df.columns and not preserve_invalid:
        # Số lượng hợp lý: 1-100
        before_outlier = len(df)
        df = df[(df["quantity"] >= 1) & (df["quantity"] <= 100)]
        report["quantity_outliers_removed"] = before_outlier - len(df)

    if "original_price" in df.columns and not preserve_invalid:
        # Giá phải >= 0
        before_price = len(df)
        df = df[df["original_price"] >= 0]
        report["price_outliers_removed"] = before_price - len(df)

    # Đọc các cột thời gian và đổi sang giờ Việt Nam (bỏ phần múi giờ). Giá trị có mà không đọc được
    # thì đánh dấu ở cột _invalid_<tên cột> để bước kiểm định gắn lỗi.
    timestamp_cols = ["create_time", "pay_time", "shipped_time", "completed_time", "cancel_time", "source_updated_at"]
    for col in timestamp_cols:
        if col in df.columns:
            ts = pd.to_datetime(df[col], format="mixed", errors="coerce", utc=True)
            df["_invalid_" + col] = df[col].notna() & ts.isna()
            df[col] = ts.dt.tz_convert(BUSINESS_TZ).dt.tz_localize(None)
    # Nguồn không gửi lúc cập nhật thì lấy mốc muộn nhất trong vòng đời đơn (tạo, trả tiền, gửi, hoàn tất,
    # hủy) làm thời điểm cập nhật; dùng để chọn bản mới nhất khi một đơn được gửi nhiều lần.
    lifecycle = [col for col in timestamp_cols[:-1] if col in df]
    if lifecycle:
        inferred = df[lifecycle].max(axis=1)
        if "source_updated_at" not in df:
            df["source_updated_at"] = inferred
        else:
            df["source_updated_at"] = df["source_updated_at"].fillna(inferred)

    # Ngày đặt hàng (giờ Việt Nam), dùng để tìm khóa ngày trong Dim_Dates khi ghi vào kho.
    # (Trước đây chỉ transform() thêm cột này, mà pipeline.py gọi thẳng clean_data(), nên khóa ngày
    #  trong Fact_Orders từng luôn rỗng.)
    if "create_time" in df.columns:
        df["order_date"] = df["create_time"].dt.date

    # Chuẩn hóa chữ: trạng thái viết hoa; đánh dấu đơn bị hủy; bỏ khoảng trắng thừa.
    if "order_status" in df.columns:
        df["order_status"] = df["order_status"].astype("string").str.upper().str.strip()
        df["is_cancelled"] = df["order_status"].isin(["CANCELLED", "IN_CANCEL", "CANCEL_REQUESTED"])

    if "payment_method" in df.columns:
        df["payment_method"] = df["payment_method"].astype("string").str.strip()

    if "carrier_name" in df.columns:
        df["carrier_name"] = df["carrier_name"].astype("string").str.strip()

    report["clean_rows"] = len(df)
    report["clean_pct"] = round(len(df) / original_count * 100, 1) if original_count > 0 else 0

    logger.info(
        "Cleaning: %d → %d rows (%.1f%% retained, %d duplicates, %d missing key)",
        original_count, len(df), report["clean_pct"],
        report["duplicates_removed"], report.get("missing_key_removed", 0),
    )

    if return_report:
        df.attrs["quality_report"] = report.copy()
        return df, report
    df.attrs["quality_report"] = report.copy()
    return df


def generate_quality_report(raw_df: pd.DataFrame, clean_df: pd.DataFrame) -> dict:
    """Báo cáo ngắn so sánh trước và sau khi làm sạch: số dòng ban đầu, còn lại, trùng, đã bỏ, tỷ lệ giữ lại."""
    orig_len = len(raw_df) if raw_df is not None else 0
    clean_len = len(clean_df) if clean_df is not None else 0
    dup_removed = clean_df.attrs.get("quality_report", {}).get("duplicates_removed", 0) if clean_df is not None else 0
    clean_pct = round(clean_len / orig_len * 100, 1) if orig_len > 0 else 0.0
    return {
        "original_rows": orig_len,
        "clean_rows": clean_len,
        "duplicates_removed": dup_removed,
        "removed_total": max(0, orig_len - clean_len),
        "clean_pct": clean_pct,
    }


# ─────────────────────────────────────────────────────────────
# 3. GỘP HAI BƯỚC TRÊN
# ─────────────────────────────────────────────────────────────

def transform(raw_df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Chạy unify_schema rồi clean_data (chế độ bỏ dòng sai); trả về (bảng đã làm sạch, báo cáo).

    Dùng cho các script và chạy thử; pipeline thật (pipeline.py) gọi từng bước riêng.
    """
    logger.info("Bắt đầu Transform: %d rows", len(raw_df))

    # Bước 1: đưa về cấu trúc chung
    unified_df = unify_schema(raw_df)
    logger.info("Unify schema: %d rows", len(unified_df))

    # Bước 2: làm sạch
    clean_df, report = clean_data(unified_df, return_report=True)

    logger.info("Transform hoàn tất: %d rows sẵn sàng để load", len(clean_df))
    return clean_df, report


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    # Chạy thử với dữ liệu hôm nay trên MinIO.
    from extract import extract
    from datetime import timezone

    raw = extract(target_date=datetime.now(timezone.utc))
    if not raw.empty:
        clean, report = transform(raw)
        print("Quality report:", report)
        print(clean.head())
    else:
        print("Không có dữ liệu để transform")
