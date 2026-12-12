"""
test_etl.py
-----------
Unit tests cho tầng ETL (Transform & Data Validation):
  1. Kiểm tra chuẩn hóa schema Shopee → Common Schema.
  2. Kiểm tra chuẩn hóa schema TikTok → Common Schema.
  3. Kiểm tra làm sạch dữ liệu (loại bỏ trùng lặp, missing values).
  4. Kiểm tra DataValidator chấp thuận các bản ghi hợp lệ.
  5. Kiểm tra DataValidator cách ly các bản ghi lỗi (missing key, negative price, invalid timeline).
"""

import os
import sys
import unittest
try:
    import pandas as pd
    HAS_PANDAS = True
except ImportError:
    HAS_PANDAS = False

# Cho phép import warehouse/etl
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
if HAS_PANDAS:
    from warehouse.etl.transform import unify_schema, clean_data
    from warehouse.etl.data_validation import DataValidator


@unittest.skipIf(not HAS_PANDAS, "Cần pandas để kiểm thử ETL Pipeline")
class TestETLPipeline(unittest.TestCase):

    def setUp(self):
        self.validator = DataValidator()

    def test_unify_shopee_schema(self):
        """Kiểm tra mapping cột từ Shopee sang Canonical Schema."""
        shopee_raw = pd.DataFrame([{
            "_platform": "shopee",
            "order_sn": "SPE260924000001",
            "item_sku": "OL-IP15PM",
            "item_name": "Ốp lưng iPhone 15 Pro Max",
            "model_name": "Phụ kiện",
            "shop_id": "123456",
            "shop_name": "TechStore",
            "order_status": "COMPLETED",
            "quantity": 2,
            "original_price": 59000,
            "model_discounted_price": 50000,
            "total_order_value": 118000,
            "buyer_total_amount": 100000,
            "seller_discount": 18000,
            "shopee_discount": 0,
            "voucher_from_seller": 0,
            "voucher_from_shopee": 0,
            "actual_shipping_fee": 15000,
            "estimated_shipping_fee": 15000,
            "payment_method": "VNPay",
            "cod": "False",
            "state": "Hà Nội",
            "city": "Hà Nội",
            "district": "Cầu Giấy",
            "shipping_carrier": "SPX Express",
            "create_time": "2026-09-24T10:00:00",
            "pay_time": "2026-09-24T10:05:00",
            "shipped_time": "2026-09-25T08:00:00",
            "completed_time": "2026-09-27T14:00:00",
            "cancel_time": None,
            "cancel_reason": None,
        }])

        unified = unify_schema(shopee_raw)
        self.assertEqual(len(unified), 1)
        row = unified.iloc[0]
        self.assertEqual(row["order_id"], "SPE260924000001")
        self.assertEqual(row["platform"], "shopee")
        self.assertEqual(row["sku"], "OL-IP15PM")
        self.assertEqual(row["quantity"], 2)
        self.assertEqual(row["buyer_total_amount"], 100000)
        self.assertEqual(row["carrier_name"], "SPX Express")
        self.assertEqual(row["shipping_carrier"], "SPX Express")

    def test_unify_tiktok_schema(self):
        """Kiểm tra mapping cột từ TikTok Shop sang Canonical Schema."""
        tiktok_raw = pd.DataFrame([{
            "_platform": "tiktok",
            "order_id": "TT260924000001",
            "seller_sku": "DEN-LED-10",
            "product_name": "Đèn LED dây trang trí",
            "shop_name": "DecorHome",
            "order_status": "COMPLETED",
            "quantity": 1,
            "item_original_price": 89000,
            "item_sale_price": 75000,
            "sub_total": 89000,
            "total_amount": 95000,
            "seller_discount": 14000,
            "platform_discount": 0,
            "tax_amount": 8900,
            "shipping_fee": 15000,
            "original_shipping_fee": 20000,
            "payment_method": "COD",
            "is_cod": "True",
            "region_state": "Hồ Chí Minh",
            "city_town": "Hồ Chí Minh",
            "district": "Quận 1",
            "shipping_provider": "J&T Express",
            "created_time": "2026-09-24T11:00:00",
            "paid_time": "2026-09-24T11:05:00",
            "shipped_time": "2026-09-25T09:00:00",
            "completed_time": "2026-09-27T15:00:00",
            "cancelled_time": None,
        }])

        unified = unify_schema(tiktok_raw)
        self.assertEqual(len(unified), 1)
        row = unified.iloc[0]
        self.assertEqual(row["order_id"], "TT260924000001")
        self.assertEqual(row["platform"], "tiktok")
        self.assertEqual(row["sku"], "DEN-LED-10")
        self.assertEqual(row["buyer_total_amount"], 95000)
        self.assertEqual(row["carrier_name"], "J&T Express")
        self.assertEqual(row["shipping_carrier"], "J&T Express")

    def _cod_order(self, platform, **extra):
        """Đơn giao trước, thu tiền sau: thời điểm giao sớm hơn thời điểm thanh toán 2 ngày."""
        common = {"_platform": platform, "order_status": "COMPLETED", "quantity": 1, "shipped_time": "2026-09-25T09:00:00",
                  "completed_time": "2026-09-27T15:00:00"}
        if platform == "shopee":
            return {**common, "order_sn": "S1", "item_sku": "A", "create_time": "2026-09-24T10:00:00", "pay_time": "2026-09-27T15:00:00",
                    "original_price": 1000, "total_order_value": 1000, "buyer_total_amount": 1000, **extra}
        return {**common, "order_id": "T1", "seller_sku": "B", "created_time": "2026-09-24T10:00:00", "paid_time": "2026-09-27T15:00:00",
                "item_original_price": 1000, "sub_total": 1000, "total_amount": 1000, **extra}

    def _reasons(self, rows):
        """Chạy đúng chuỗi của pipeline: hợp nhất schema → chuẩn hóa → kiểm định, trên một lô trộn hai sàn."""
        _, quarantine, _ = self.validator.validate(clean_data(unify_schema(pd.DataFrame(rows)), preserve_invalid=True))
        return dict(zip(quarantine["order_id"], quarantine["rejection_reasons"])) if len(quarantine) else {}

    def test_cod_order_shipped_before_payment_is_valid(self):
        """Hồi quy 13/12/2026: cờ COD bị rơi khi hợp nhất schema nên 1.924/5.000 dòng mẫu Shopee bị cách ly nhầm."""
        for flag in ({"cod": "true"}, {"cod": True}, {"payment_method": "Cash on Delivery"}, {"payment_method": "COD"}):
            self.assertEqual(self._reasons([self._cod_order("shopee", **flag), self._cod_order("tiktok", is_cod="True")]), {}, flag)

    def test_prepaid_order_shipped_before_payment_is_still_quarantined(self):
        for flag in ({}, {"cod": "False"}, {"cod": None, "payment_method": "VNPay"}):
            reasons = self._reasons([self._cod_order("shopee", **flag), self._cod_order("tiktok", is_cod=None)])
            self.assertEqual(reasons, {"S1": "SHIP_TIME_BEFORE_PAY_TIME", "T1": "SHIP_TIME_BEFORE_PAY_TIME"}, flag)

    def test_shopee_lifecycle_statuses_are_accepted(self):
        for status in ("PROCESSED", "TO_CONFIRM_RECEIVE"):
            self.assertEqual(self._reasons([self._cod_order("shopee", cod="true", order_status=status)]), {}, status)
        self.assertIn("INVALID_ORDER_STATUS", self._reasons([self._cod_order("shopee", cod="true", order_status="LA")])["S1"])

    def test_clean_data_deduplication(self):
        """Kiểm tra loại bỏ trùng lặp (order_id, sku)."""
        df = pd.DataFrame([
            {"order_id": "SPE001", "sku": "SKU-A", "quantity": 1, "original_price": 50000, "create_time": "2026-09-24T10:00:00"},
            {"order_id": "SPE001", "sku": "SKU-A", "quantity": 1, "original_price": 50000, "create_time": "2026-09-24T10:00:00"},  # Trùng lặp
            {"order_id": "SPE002", "sku": "SKU-B", "quantity": 2, "original_price": 80000, "create_time": "2026-09-24T10:05:00"},
        ])
        cleaned = clean_data(df)
        self.assertEqual(len(cleaned), 2)

    def test_clean_data_business_timezone_and_order_date(self):
        """create_time quy đổi về giờ VN và sinh order_date (khóa lookup Dim_Dates.date_key)."""
        df = pd.DataFrame([
            {"order_id": "SPE010", "sku": "SKU-A", "quantity": 1, "original_price": 50000,
             "create_time": "2026-09-24T20:30:00+00:00"},  # 03:30 sáng 25/09 giờ VN
        ])
        cleaned = clean_data(df)
        self.assertIn("order_date", cleaned.columns)
        self.assertEqual(str(cleaned.iloc[0]["order_date"]), "2026-09-25")
        self.assertEqual(str(cleaned.iloc[0]["create_time"]), "2026-09-25 03:30:00")

    def test_data_validator_clean(self):
        """Kiểm tra DataValidator duyệt qua bản ghi sạch."""
        df = pd.DataFrame([{
            "order_id": "SPE001",
            "platform": "shopee",
            "sku": "SKU-A",
            "create_time": "2026-09-24T10:00:00",
            "pay_time": "2026-09-24T10:05:00",
            "shipped_time": "2026-09-25T10:00:00",
            "completed_time": "2026-09-27T10:00:00",
            "order_status": "COMPLETED",
            "quantity": 2,
            "original_price": 100000.0,
            "subtotal": 200000.0,
            "buyer_total_amount": 190000.0,
        }])
        clean_df, quarantine_df, report = self.validator.validate(df)
        self.assertEqual(len(clean_df), 1)
        self.assertEqual(len(quarantine_df), 0)
        self.assertEqual(report.pass_rate, 1.0)

    def test_mixed_iso_formats_preserve_vietnam_dates(self):
        df = pd.DataFrame([
            {"order_id": "A", "sku": "A", "quantity": 1, "original_price": 1, "create_time": "2026-12-31T17:00:00Z"},
            {"order_id": "B", "sku": "B", "quantity": 1, "original_price": 1, "create_time": "2027-01-01T00:00:00.123+07:00"},
        ])
        cleaned = clean_data(df)
        self.assertEqual(len(cleaned), 2)
        self.assertEqual(cleaned["order_date"].astype(str).tolist(), ["2027-01-01", "2027-01-01"])

    def test_data_validator_quarantine_corrupted(self):
        """Kiểm tra DataValidator phát hiện và cách ly các bản ghi sai sót."""
        corrupted = pd.DataFrame([
            # Thiếu SKU
            {"order_id": "ERR01", "platform": "shopee", "sku": None, "create_time": "2026-09-24T10:00:00", "order_status": "COMPLETED", "quantity": 1, "original_price": 50000},
            # Quantity âm
            {"order_id": "ERR02", "platform": "tiktok", "sku": "SKU-B", "create_time": "2026-09-24T10:00:00", "order_status": "COMPLETED", "quantity": -5, "original_price": 50000},
            # Giá âm
            {"order_id": "ERR03", "platform": "shopee", "sku": "SKU-C", "create_time": "2026-09-24T10:00:00", "order_status": "COMPLETED", "quantity": 1, "original_price": -99000},
            # Thời gian đảo ngược (pay_time trước create_time)
            {"order_id": "ERR04", "platform": "shopee", "sku": "SKU-D", "create_time": "2026-09-24T10:00:00", "pay_time": "2026-09-24T08:00:00", "order_status": "COMPLETED", "quantity": 1, "original_price": 50000},
        ])

        clean_df, quarantine_df, report = self.validator.validate(corrupted)
        self.assertEqual(len(clean_df), 0)
        self.assertEqual(len(quarantine_df), 4)
        self.assertEqual(report.pass_rate, 0.0)
        self.assertIn("MISSING_SKU", report.error_counts)
        self.assertIn("NON_POSITIVE_QUANTITY", report.error_counts)
        self.assertIn("NEGATIVE_ORIGINAL_PRICE", report.error_counts)
        self.assertIn("PAY_TIME_BEFORE_CREATE_TIME", report.error_counts)

    def test_mixed_platform_batch_keeps_shop_identity(self):
        """Hồi quy 16/11/2026: lô trộn sàn từng biến shop_id TikTok thành NaN (dồn vào shop rỗng)
        và shop_id Shopee bị thiếu thành chuỗi 'nan'."""
        rows = [
            {"_platform": "shopee", "order_sn": "S1", "item_sku": "A", "shop_id": "10000001",
             "shop_name": "MockStore Official Mall"},
            {"_platform": "shopee", "order_sn": "S2", "item_sku": "A", "shop_name": "Shop thiếu id"},
            {"_platform": "tiktok", "order_id": "T1", "seller_sku": "B", "shop_name": "MockStore Official Shop"},
        ]
        unified = unify_schema(pd.DataFrame(rows)).set_index("order_id")
        self.assertEqual(unified.loc["T1", "shop_id"], "MockStore Official Shop")
        self.assertEqual(unified.loc["S1", "shop_id"], "10000001")
        self.assertEqual(unified.loc["S2", "shop_id"], "")
        # Kết quả không phụ thuộc lô có trộn sàn hay không.
        alone = unify_schema(pd.DataFrame([rows[2]])).iloc[0]
        self.assertEqual(alone["shop_id"], unified.loc["T1", "shop_id"])


if __name__ == "__main__":
    unittest.main()
