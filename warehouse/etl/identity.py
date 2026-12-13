"""Phát hiện hai đơn khác nhau dùng chung một mã đơn, trước khi ghi vào Fact_Orders.

Một mã đơn (order_id + sàn) chỉ thuộc về MỘT đơn hàng. Khi một đơn đổi trạng thái (đã trả tiền,
đã giao...), nguồn gửi lại bản tin cùng mã và cùng thời điểm tạo đơn (create_time); khi đó bản mới
nhất thắng (xem load.py). Nhưng nếu hai bản tin cùng mã mà KHÁC thời điểm tạo, đó là hai đơn khác
nhau bị trùng mã (lỗi ở nguồn). Nếu cứ ghi đè, một đơn sẽ bị mất mà không ai biết.

Quy tắc (sinh viên chọn ngày 17/11/2026): đơn đến trước giữ mã. Mốc so sánh là create_time đã lưu
trong kho; mã chưa có trong kho thì mốc là create_time sớm nhất trong lô. Dòng nào lệch mốc bị đưa
vào khu cách ly với lý do ORDER_IDENTITY_CONFLICT: không ghi đè, cũng không bị bỏ đi trong im lặng.
"""
from __future__ import annotations

import pandas as pd
from sqlalchemy import text

from warehouse.etl import load as loader

CONFLICT_REASON = "ORDER_IDENTITY_CONFLICT"
# Một đơn được nhận diện bằng mã đơn + sàn.
KEYS = ["order_id", "platform"]


def _second(series: pd.Series) -> pd.Series:
    """Đọc cột thời gian và làm tròn xuống tới giây, để sai khác phần lẻ mili giây không bị coi là khác nhau."""
    return pd.to_datetime(series, errors="coerce").dt.floor("s")


def stored_create_times(keys: pd.DataFrame, engine=None) -> pd.DataFrame:
    """Lấy create_time đang lưu trong kho của các mã đơn xuất hiện trong lô (chỉ đọc, không ghi gì)."""
    if keys.empty:
        return pd.DataFrame(columns=[*KEYS, "stored_create_time"])
    engine = engine or loader.get_engine()
    ids = sorted({str(value) for value in keys["order_id"]})
    query = text("""
        SELECT order_id, platform, MIN(create_time) AS stored_create_time
        FROM Fact_Orders WHERE order_id = ANY(:ids)
        GROUP BY order_id, platform
    """)
    with engine.connect() as conn:
        rows = [dict(row) for row in conn.execute(query, {"ids": ids}).mappings()]
    return pd.DataFrame(rows, columns=[*KEYS, "stored_create_time"])


def split_identity_conflicts(valid: pd.DataFrame, lookup=stored_create_times):
    """Tách các dòng hợp lệ thành hai phần: (dòng được ghi tiếp, dòng xung đột mã đơn).

    Dòng xung đột có thêm cột rejection_reasons để đi chung đường với các dòng bị cách ly khác.
    lookup: hàm lấy create_time đã lưu trong kho (thay được bằng hàm giả khi kiểm thử).
    """
    if valid.empty or not set(KEYS + ["create_time"]).issubset(valid.columns):
        return valid, valid.iloc[0:0].assign(rejection_reasons=pd.Series(dtype="object"))
    frame = valid.copy()
    # Bước 1: mốc tạm của mỗi mã đơn = create_time sớm nhất trong lô.
    created = _second(frame["create_time"])
    keyed = frame[KEYS].notna().all(axis=1) & created.notna()
    anchors = (
        pd.DataFrame({"order_id": frame.loc[keyed, "order_id"].astype(str),
                      "platform": frame.loc[keyed, "platform"].astype(str),
                      "batch_create_time": created[keyed]})
        .groupby(KEYS, as_index=False)["batch_create_time"].min()
    )
    # Bước 2: nếu mã đã có trong kho thì mốc là create_time trong kho (đơn đến trước giữ mã).
    stored = lookup(anchors[KEYS])
    if not stored.empty:
        stored = stored.assign(order_id=stored["order_id"].astype(str), platform=stored["platform"].astype(str),
                               stored_create_time=_second(stored["stored_create_time"]))
        anchors = anchors.merge(stored, on=KEYS, how="left")
        anchors["anchor"] = anchors["stored_create_time"].fillna(anchors["batch_create_time"])
    else:
        anchors["anchor"] = anchors["batch_create_time"]
    # Bước 3: gắn mốc vào từng dòng; dòng có create_time khác mốc là xung đột.
    probe = pd.DataFrame({"order_id": frame["order_id"].astype(str), "platform": frame["platform"].astype(str)},
                         index=frame.index)
    anchor = pd.to_datetime(probe.merge(anchors[[*KEYS, "anchor"]], on=KEYS, how="left")["anchor"])
    anchor.index = frame.index
    conflict = keyed & anchor.notna() & (created != anchor)
    rejected = frame[conflict].copy()
    rejected["rejection_reasons"] = CONFLICT_REASON
    return frame[~conflict].copy(), rejected
