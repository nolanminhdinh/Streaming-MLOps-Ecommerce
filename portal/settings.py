"""Cấu hình lấy từ biến môi trường; giá trị mặc định khớp .env.example để chạy được ngoài Docker."""
from __future__ import annotations

import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.getenv("PORTAL_DATA_ROOT", ROOT / "data"))
STORE = DATA / "portal"
STATIC = Path(__file__).resolve().parent / "static"

SERVING_URL = os.getenv("PORTAL_SERVING_URL", "http://127.0.0.1:8000").rstrip("/")
PROMETHEUS_URL = os.getenv("PORTAL_PROMETHEUS_URL", "http://127.0.0.1:9090").rstrip("/")
ALERTMANAGER_URL = os.getenv("PORTAL_ALERTMANAGER_URL", "http://127.0.0.1:9093").rstrip("/")
MLFLOW_URL = os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000").rstrip("/")
GRAFANA_PUBLIC_URL = os.getenv("PORTAL_GRAFANA_PUBLIC_URL", "http://localhost:3000").rstrip("/")
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS_HOST", "localhost:29092")
TOPIC_ORDERS = os.getenv("KAFKA_TOPIC_ORDERS", "ecom.orders.raw")
TOPIC_INVENTORY = os.getenv("KAFKA_TOPIC_INVENTORY", "inventory.logs")
GROUP_ORDERS = "minio-writer-group"
GROUP_INVENTORY = "inventory-postgres-writer-group"
BUCKET = os.getenv("MINIO_BUCKET_RAW", "ecom-raw-lake")
PORT = int(os.getenv("PORTAL_PORT", "8060"))

MODEL_NAME = "ECommerceDemandForecastModel"
EXPERIMENT_BASELINE = "demand-forecasting-baseline"
EXPERIMENT_PORTAL = "demand-forecasting-portal"


def read_json(path: Path, default=None):
    """Đọc tệp JSON; tệp không có hoặc hỏng thì trả `default`."""
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def write_json(path: Path, value) -> None:
    """Ghi nguyên tử: tệp tạm rồi thay thế, không để lại tệp dở khi tiến trình dừng giữa chừng."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with open(temporary, "w", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2, default=str)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
