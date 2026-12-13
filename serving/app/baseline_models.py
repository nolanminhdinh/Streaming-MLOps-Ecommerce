"""Các mô hình dự báo đơn giản (baseline), dùng chung cho huấn luyện và dịch vụ dự báo.

Baseline là cách dự báo "ngây thơ" để làm mốc so sánh: mô hình học máy chỉ đáng dùng
khi sai số thấp hơn các cách này.
  - NaiveModel: ngày mai bán bằng hôm nay.
  - SeasonalNaiveModel: ngày mai bán bằng cùng thứ tuần trước.
  - MovingAverageModel: ngày mai bán bằng trung bình 7 ngày gần nhất.

Các lớp nằm trong một module import được (không viết trong script huấn luyện) để tệp
mô hình lưu bằng joblib luôn tìm lại được lớp theo đường dẫn cố định
``serving.app.baseline_models.<Tên lớp>``, thay vì ``__main__`` của script đã tạo ra nó.

Quy ước chung: dòng đặc trưng của ngày t dùng để dự báo ngày t+1.
alignment_version = 2 là quy ước đã sửa; tệp mô hình cũ (không có thuộc tính này)
vẫn chạy theo cách cũ để kết quả cũ tái lập được.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def _required(X, columns):
    # Báo lỗi rõ ràng nếu bảng đặc trưng thiếu cột mà mô hình cần.
    missing = [column for column in columns if column not in X.columns]
    if missing:
        raise ValueError(f"Baseline origin-aligned requires features: {', '.join(missing)}")


class NaiveModel:
    """Dự báo ngày mai bằng đúng số bán của ngày gần nhất đã biết (ngày t)."""

    def __init__(self, lag_col: str = "daily_demand", alignment_version: int = 2):
        self.lag_col = lag_col
        self.alignment_version = alignment_version

    def fit(self, X, y):
        # Baseline không cần học gì; có hàm fit chỉ để dùng chung giao diện với mô hình học máy.
        return self

    def predict(self, X: pd.DataFrame) -> np.ndarray:
        # Tệp mô hình lưu trước khi sửa quy ước không có alignment_version: giữ cách tính cũ
        # để kết quả cũ tái lập được; chỉ mô hình tạo mới (phiên bản 2) dùng quy ước đã sửa.
        if getattr(self, "alignment_version", 1) >= 2:
            _required(X, [self.lag_col])
            return X[self.lag_col].fillna(0).values
        if "lag_1" in X.columns:
            return X["lag_1"].fillna(0).values
        if self.lag_col in X.columns:
            return X[self.lag_col].fillna(0).values
        return np.zeros(len(X))


class SeasonalNaiveModel:
    """Dự báo ngày mai bằng số bán của cùng thứ trong tuần trước."""

    def __init__(self, alignment_version: int = 2):
        self.alignment_version = alignment_version

    def fit(self, X, y):
        return self

    def predict(self, X: pd.DataFrame) -> np.ndarray:
        if getattr(self, "alignment_version", 1) >= 2:
            # Dòng đặc trưng là ngày t, cần dự báo ngày t+1. Cùng thứ tuần trước của ngày t+1
            # là (t+1)-7 = t-6, nên dùng lag_6 chứ không phải lag_7.
            _required(X, ["lag_6"])
            return X["lag_6"].fillna(0).values
        if "lag_7" in X.columns:
            return X["lag_7"].fillna(0).values
        return np.zeros(len(X))


class MovingAverageModel:
    """Dự báo ngày mai bằng trung bình số bán của 7 ngày gần nhất (t-6 .. t)."""

    def __init__(self, alignment_version: int = 2):
        self.alignment_version = alignment_version

    def fit(self, X, y):
        return self

    def predict(self, X: pd.DataFrame) -> np.ndarray:
        if getattr(self, "alignment_version", 1) >= 2:
            _required(X, ["daily_demand", "rolling_mean_7", "lag_7"])
            # Đặc trưng rolling_mean_7 là trung bình của y[t-7 .. t-1] (đã lùi một ngày).
            # Muốn trung bình y[t-6 .. t] thì bỏ y[t-7] và thêm y[t]: cộng (y[t] - y[t-7]) / 7.
            # Huấn luyện bỏ 28 ngày đầu mỗi SKU, nên cửa sổ 7 ngày luôn đủ.
            return (X["rolling_mean_7"] + (X["daily_demand"] - X["lag_7"]) / 7).values
        if "rolling_mean_7" in X.columns:
            return X["rolling_mean_7"].fillna(0).values
        return np.zeros(len(X))

    def predict_from_history(self, history, feature_columns):
        """Cho cùng kết quả như predict() nhưng tính thẳng từ lịch sử, không cần dựng bảng một dòng (nhanh hơn khi phục vụ)."""
        if getattr(self, "alignment_version", 1) >= 2:
            missing = set(["daily_demand", "rolling_mean_7", "lag_7"]) - set(feature_columns)
            if missing:
                raise ValueError(f"Missing baseline features: {sorted(missing)}")
        if "rolling_mean_7" not in feature_columns:
            return 0.0
        window = (history[-7:] if getattr(self, "alignment_version", 1) >= 2
                  else history[:-1][-7:])
        if getattr(self, "alignment_version", 1) >= 2 and len(history) < 8:
            raise ValueError("MovingAverageModel requires eight daily observations for feature parity.")
        if not window:
            return 0.0
        value = sum(float(row.get("daily_demand", 0.0) or 0.0) for row in window) / len(window)
        return 0.0 if np.isnan(value) else value
