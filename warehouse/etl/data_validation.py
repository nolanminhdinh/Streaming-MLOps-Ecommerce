"""Bước kiểm định chất lượng dữ liệu: quyết định dòng nào được vào kho, dòng nào bị cách ly.

Chạy sau khi đã đưa đơn hai sàn về cùng cấu trúc (transform.unify_schema). Mỗi dòng được kiểm:
  1. Đủ cột bắt buộc (mã đơn, sàn, SKU, thời gian tạo, trạng thái) và có giá trị.
  2. Chuỗi không dài quá độ dài cột trong kho.
  3. Giá trị hợp lệ: sàn là shopee/tiktok, trạng thái thuộc danh sách đã biết, số lượng là số nguyên
     từ 1 đến 100, tiền không âm và không quá 1 tỷ, khối lượng hợp lý.
  4. Thứ tự thời gian hợp lý: thanh toán không trước tạo đơn, gửi hàng không trước thanh toán
     (trừ đơn COD), hoàn tất không trước gửi hàng, hủy không trước tạo đơn.
  5. Cộng thêm các lỗi hợp đồng dữ liệu (contracts.py) và lỗi kiểu đã phát hiện khi chuẩn hóa.
Dòng có ít nhất một lỗi bị đưa vào khu cách ly kèm danh sách mã lỗi (ví dụ "NON_POSITIVE_QUANTITY").
Kết quả còn có một bản báo cáo tóm tắt: số dòng đạt, số dòng lỗi, số lần gặp mỗi loại lỗi.
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

logger = logging.getLogger("etl.validation")


@dataclass
class ValidationReport:
    """Báo cáo tóm tắt của một lần kiểm định: tổng số dòng, số dòng đạt / bị cách ly, tỷ lệ đạt, đếm theo mã lỗi."""
    total_records: int = 0
    valid_records: int = 0
    invalid_records: int = 0
    pass_rate: float = 0.0
    error_counts: Dict[str, int] = field(default_factory=dict)
    warnings: List[str] = field(default_factory=list)

    def print_summary(self):
        """In tóm tắt chất lượng dữ liệu ra logger."""
        logger.info("═" * 60)
        logger.info("  BÁO CÁO KIỂM ĐỊNH CHẤT LƯỢNG DỮ LIỆU (DATA QUALITY)")
        logger.info("  Tổng số bản ghi:     %d", self.total_records)
        logger.info("  Bản ghi hợp lệ:      %d (%.2f%%)", self.valid_records, self.pass_rate * 100)
        logger.info("  Bản ghi bị cách ly:  %d", self.invalid_records)
        if self.error_counts:
            logger.info("  Chi tiết các lỗi phát hiện:")
            for err_type, count in self.error_counts.items():
                logger.info("    - %-35s: %d bản ghi", err_type, count)
        if self.warnings:
            logger.info("  Cảnh báo (Warnings):")
            for w in self.warnings:
                logger.info("    ! %s", w)
        logger.info("═" * 60)


class DataValidator:
    """Bộ kiểm định cho bảng đơn hàng đã được chuẩn hóa (sau unify_schema / clean_data).

    max_reasonable_quantity: số lượng lớn nhất được coi là hợp lý trong một dòng (mặc định 100).
    max_reasonable_amount: số tiền lớn nhất được coi là hợp lý (mặc định 1 tỷ đồng).
    """

    # Các cột bắt buộc không được NULL
    REQUIRED_COLUMNS = ["order_id", "platform", "sku", "create_time", "order_status"]

    # Danh sách sàn hợp lệ
    VALID_PLATFORMS = {"shopee", "tiktok"}

    # Danh sách trạng thái hợp lệ (gộp trạng thái của cả Shopee và TikTok)
    VALID_STATUSES = {
        "UNPAID", "READY_TO_SHIP", "SHIPPED", "COMPLETED", "CANCELLED",
        "IN_CANCEL", "TO_RETURN", "AWAITING_SHIPMENT", "AWAITING_COLLECTION",
        "DELIVERED", "IN_TRANSIT", "CANCEL_REQUESTED",
        "PROCESSED", "TO_CONFIRM_RECEIVE",  # Shopee: chờ lấy hàng; đã giao, chờ người mua xác nhận
    }

    def __init__(
        self,
        max_reasonable_quantity: int = 100,
        max_reasonable_amount: float = 1_000_000_000.0,
    ):
        self.max_qty = max_reasonable_quantity
        self.max_amount = max_reasonable_amount

    def validate(self, df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame, ValidationReport]:
        """Kiểm định mọi dòng; trả về (dòng đạt, dòng bị cách ly, báo cáo).

        - Dòng đạt: sẵn sàng nạp vào Fact_Orders.
        - Dòng bị cách ly: có thêm cột rejection_reasons, các mã lỗi nối bằng dấu "; ".
        - Báo cáo: đối tượng ValidationReport.
        """
        report = ValidationReport(total_records=len(df))

        if df.empty:
            report.pass_rate = 1.0
            return df.copy(), pd.DataFrame(), report

        df_check = df.copy()
        errors_per_row: List[List[str]] = [[] for _ in range(len(df_check))]

        # 1. Thiếu hẳn cột bắt buộc thì thêm cột rỗng, để bước dưới gắn lỗi MISSING_... cho từng dòng.
        missing_cols = [c for c in self.REQUIRED_COLUMNS if c not in df_check.columns]
        if missing_cols:
            report.warnings.append(f"Thiếu các cột bắt buộc trong schema: {missing_cols}")
            for col in missing_cols:
                df_check[col] = None

        # Đọc các cột thời gian một lần cho cả bảng (nhanh hơn đọc từng dòng); giá trị không đọc được thành NaT.
        ts_cols = ["create_time", "pay_time", "shipped_time", "completed_time", "cancel_time"]
        for c in ts_cols:
            if c in df_check.columns:
                df_check[c] = pd.to_datetime(df_check[c], errors="coerce")

        records = df_check.to_dict(orient="records")

        # 2. Kiểm tra từng dòng, gom mọi lỗi của dòng đó vào một danh sách.
        for idx, row in enumerate(records):
            row_errors = errors_per_row[idx]
            contract_errors = row.get("contract_errors")
            if isinstance(contract_errors, list):
                row_errors.extend(contract_errors)
            # Lỗi kiểu đã được bước chuẩn hóa đánh dấu bằng các cột _invalid_<tên cột>.
            for column in ("discounted_price", "voucher_total", "source_updated_at", "pay_time", "shipped_time", "completed_time", "cancel_time"):
                if row.get("_invalid_" + column, False):
                    row_errors.append("INVALID_" + column.upper() + "_TYPE")

            # Cột bắt buộc không được rỗng.
            for col in self.REQUIRED_COLUMNS:
                val = row.get(col)
                if pd.isna(val) or str(val).strip() == "":
                    row_errors.append(f"MISSING_{col.upper()}")

            # Độ dài tối đa của từng cột chuỗi (khớp với khai báo cột trong kho).
            for field, limit in (("order_id", 50), ("sku", 50), ("source_line_id", 128),
                                 ("product_name", 500), ("category", 100), ("shop_id", 50), ("shop_name", 255),
                                 ("state", 100), ("city", 100), ("district", 100), ("country", 10),
                                 ("payment_method", 50), ("carrier_name", 100), ("cancel_reason", 500)):
                value = row.get(field)
                if value is not None and pd.notna(value) and len(str(value)) > limit:
                    row_errors.append(f"TOO_LONG_{field.upper()}")
            # Sàn phải là shopee hoặc tiktok.
            plat = str(row.get("platform", "")).lower()
            if plat not in self.VALID_PLATFORMS:
                row_errors.append("INVALID_PLATFORM")

            # Trạng thái đơn phải thuộc danh sách đã biết.
            status = str(row.get("order_status", "")).upper()
            if status not in self.VALID_STATUSES:
                row_errors.append("INVALID_ORDER_STATUS")

            # Số lượng phải là số nguyên, lớn hơn 0 và không quá max_qty.
            qty = row.get("quantity")
            try:
                qty_val = float(qty)
                if pd.isna(qty_val) or qty_val <= 0:
                    row_errors.append("NON_POSITIVE_QUANTITY")
                elif qty_val > self.max_qty:
                    row_errors.append("OUTLIER_QUANTITY")
                elif not qty_val.is_integer():
                    row_errors.append("NON_INTEGER_QUANTITY")
            except (ValueError, TypeError):
                row_errors.append("INVALID_QUANTITY_TYPE")

            # Các cột tiền: không âm, không vượt trần; riêng giá sau giảm được phép bỏ trống.
            for amount_col in ["original_price", "discounted_price", "subtotal", "buyer_total_amount", "seller_discount",
                               "platform_discount", "voucher_total", "commission_fee", "service_fee",
                               "transaction_fee", "shipping_fee", "original_shipping", "tax_amount"]:
                val = row.get(amount_col)
                if amount_col != "discounted_price" and amount_col in df_check and pd.isna(val):
                    row_errors.append(f"INVALID_{amount_col.upper()}_TYPE")
                if val is not None and not pd.isna(val):
                    try:
                        amt = float(val)
                        if amt < 0:
                            row_errors.append(f"NEGATIVE_{amount_col.upper()}")
                        elif amt > self.max_amount:
                            row_errors.append(f"OUTLIER_{amount_col.upper()}")
                    except (ValueError, TypeError):
                        row_errors.append(f"INVALID_{amount_col.upper()}_TYPE")

            # Khối lượng (nếu có) phải là số hữu hạn, từ 0 đến dưới 100.000 kg.
            weight = row.get("weight_kg")
            if weight is not None and pd.notna(weight):
                try:
                    weight = float(weight)
                    if not np.isfinite(weight) or weight < 0 or weight >= 100000:
                        row_errors.append("INVALID_WEIGHT_KG")
                except (ValueError, TypeError):
                    row_errors.append("INVALID_WEIGHT_KG")

            # Thứ tự các mốc thời gian.
            c_time = row.get("create_time")
            p_time = row.get("pay_time")
            s_time = row.get("shipped_time")
            d_time = row.get("completed_time")
            can_time = row.get("cancel_time")

            if pd.isna(c_time):
                row_errors.append("INVALID_CREATE_TIMESTAMP")
            else:
                if pd.notna(p_time) and p_time < c_time:
                    row_errors.append("PAY_TIME_BEFORE_CREATE_TIME")
                if pd.notna(s_time) and pd.notna(p_time) and s_time < p_time:
                    # Đơn COD trả tiền khi nhận hàng, nên gửi hàng trước "thanh toán" là bình thường.
                    is_cod = str(row.get("is_cod", "false")).lower() in ("true", "1", "t")
                    if not is_cod:
                        row_errors.append("SHIP_TIME_BEFORE_PAY_TIME")
                if pd.notna(d_time) and pd.notna(s_time) and d_time < s_time:
                    row_errors.append("COMPLETE_TIME_BEFORE_SHIP_TIME")
                if pd.notna(can_time) and can_time < c_time:
                    row_errors.append("CANCEL_TIME_BEFORE_CREATE_TIME")

        # 3. Tách dòng đạt và dòng bị cách ly.
        df_check["rejection_reasons"] = errors_per_row
        is_valid_mask = np.array([len(errs) == 0 for errs in errors_per_row], dtype=bool)

        clean_df = df_check[is_valid_mask].drop(columns=["rejection_reasons"]).copy()
        quarantine_df = df_check[~is_valid_mask].copy()
        quarantine_df["rejection_reasons"] = quarantine_df["rejection_reasons"].apply(lambda errs: "; ".join(errs))

        # 4. Lập báo cáo tóm tắt.
        report.valid_records = len(clean_df)
        report.invalid_records = len(quarantine_df)
        report.pass_rate = report.valid_records / report.total_records if report.total_records > 0 else 0.0

        # Đếm số lần xuất hiện của từng mã lỗi.
        error_map: Dict[str, int] = {}
        for err_list in errors_per_row:
            for err in err_list:
                error_map[err] = error_map.get(err, 0) + 1
        report.error_counts = error_map

        return clean_df, quarantine_df, report
