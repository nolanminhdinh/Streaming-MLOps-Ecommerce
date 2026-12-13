"""Trạng thái luồng dữ liệu: Kafka → MinIO → ETL → kho. Chỉ đọc, không tham gia consumer group nào."""
from __future__ import annotations

import io
import json
import logging
import os
import re
import threading
import time
from collections import deque

from portal import reporting
from portal.settings import (BUCKET, DATA, GROUP_INVENTORY, GROUP_ORDERS, KAFKA, TOPIC_INVENTORY, TOPIC_ORDERS,
                             read_json)

LOG = logging.getLogger("portal.flow")
CHECKPOINT = DATA / "pipeline/checkpoint.json"
STATUS = DATA / "pipeline/status.json"
RUNS = DATA / "pipeline/runs"
# part-20261202T124942-616e0fd2-6.parquet → thời điểm ghi và số dòng do consumer đặt trong tên tệp.
OBJECT_NAME = re.compile(r"platform=(\w+)/year=(\d+)/month=(\d+)/day=(\d+)/part-(\d{8}T\d{6})-\w+-(\d+)\.parquet$")


_clients: dict = {}


def _kafka_clients():
    """Giữ kết nối giữa các lần lấy mẫu; chỉ luồng lấy mẫu dùng nên không cần khóa."""
    from kafka import KafkaAdminClient, KafkaConsumer
    if not _clients:
        _clients["admin"] = KafkaAdminClient(bootstrap_servers=KAFKA, request_timeout_ms=8000)
        _clients["consumer"] = KafkaConsumer(bootstrap_servers=KAFKA)
    return _clients["admin"], _clients["consumer"]


def _close_kafka_clients():
    """Đóng các kết nối Kafka đang giữ khi tiến trình kết thúc."""
    for client in _clients.values():
        try:
            client.close()
        except Exception:
            LOG.debug("Đóng kết nối Kafka lỗi", exc_info=True)
    _clients.clear()


def kafka_offsets() -> dict:
    """Offset cuối, offset đã commit và lag theo từng nhóm; chỉ hỏi broker nên không gây rebalance."""
    from kafka import TopicPartition
    try:
        admin, consumer = _kafka_clients()
        result = {}
        for topic, group in ((TOPIC_ORDERS, GROUP_ORDERS), (TOPIC_INVENTORY, GROUP_INVENTORY)):
            partitions = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or [])]
            ends = consumer.end_offsets(partitions) if partitions else {}
            committed = {tp.partition: meta.offset for tp, meta in admin.list_consumer_group_offsets(group).items()
                         if tp.topic == topic}
            result[topic] = {
                "group": group, "total": sum(ends.values()),
                "lag": sum(max(0, ends[tp] - committed.get(tp.partition, 0)) for tp in partitions),
                "partitions": [{"partition": tp.partition, "end": ends[tp], "committed": committed.get(tp.partition)}
                               for tp in partitions]}
        return result
    except Exception:
        _close_kafka_clients()
        raise


def worker_state() -> dict:
    """Trạng thái pipeline-worker từ status.json và checkpoint.json: còn khỏe không, số tệp chờ, các tệp vừa xử lý."""
    status = read_json(STATUS, {}) or {}
    checkpoint = read_json(CHECKPOINT, {}) or {}
    age = time.time() - status["checked_at"] if status.get("checked_at") else None
    objects = checkpoint.get("completed_objects") or []
    recent = []
    for name in objects:
        match = OBJECT_NAME.search(name)
        if match:
            recent.append((match[5], name, match[1], int(match[6])))
    recent.sort(reverse=True)
    return {"status": status.get("status", "unknown"), "heartbeat_age": age,
            "healthy": status.get("status") == "healthy" and age is not None and age < 180,
            "pending_objects": status.get("pending_objects"), "last_success_at": checkpoint.get("last_success_at"),
            "last_etl": checkpoint.get("last_etl"), "objects_total": len(objects),
            "rows_total": sum(item[3] for item in recent),
            "recent_objects": [{"name": n, "platform": p, "rows": r, "written_at": t} for t, n, p, r in recent[:12]]}


def etl_history(limit: int = 30) -> list[dict]:
    """Các mẻ ETL có dữ liệu gần nhất, đọc từ tệp lineage mà worker ghi sau mỗi mẻ."""
    if not RUNS.is_dir():
        return []
    names = sorted((p.name for p in RUNS.glob("*.json")), reverse=True)[:limit]
    from portal.ingest import explain
    history = []
    for name in reversed(names):
        run = read_json(RUNS / name)
        if not run:
            continue
        latency = run.get("ingest_to_warehouse_seconds") or {}
        history.append({"run_id": run.get("run_id"), "completed_at": run.get("completed_at"), "status": run.get("status"),
                        "raw": run.get("raw_records", 0), "valid": run.get("clean_records", 0),
                        "duplicates": run.get("duplicates_removed", 0), "rejected": run.get("quarantined_records", 0),
                        "errors": [{"code": c, "label": explain(c), "rows": n} for c, n in (run.get("validation_errors") or {}).items()], "p95": latency.get("p95"), "p50": latency.get("p50"),
                        "seconds": run.get("elapsed_seconds"), "quarantine_object": run.get("quarantine_object")})
    return history


class FlowSampler:
    """Lấy mẫu mỗi 3 giây khi có người xem; không ai xem trong 60 giây thì nghỉ để không tốn tài nguyên."""

    def __init__(self):
        self.lock = threading.Lock()
        self.samples: deque = deque(maxlen=400)
        self.latest: dict = {"loading": True}
        self.last_viewed = 0.0
        self.wake = threading.Event()
        self.started = False

    def ensure_started(self):
        """Khởi động luồng lấy mẫu chạy nền ở lần xem đầu tiên."""
        with self.lock:
            if not self.started:
                threading.Thread(target=self._loop, daemon=True, name="flow-sampler").start()
                self.started = True

    def view(self) -> dict:
        """Trả mẫu mới nhất cho trang Luồng dữ liệu và đánh thức luồng lấy mẫu nếu đang nghỉ."""
        self.last_viewed = time.time()
        self.ensure_started()
        self.wake.set()
        with self.lock:
            return {**self.latest, "throughput": throughput(list(self.samples))}

    def _loop(self):
        while True:
            if time.time() - self.last_viewed > 60:
                self.wake.clear()
                self.wake.wait()
            self.sample()
            time.sleep(3)

    def sample(self):
        """Lấy một mẫu: offset Kafka, trạng thái worker, các mẻ ETL, đơn mới nhất, độ mới dữ liệu. Nguồn nào lỗi thì ghi lỗi cho nguồn đó."""
        state = {"checked_at": time.time(), "loading": False}
        for name, reader in (("kafka", kafka_offsets), ("worker", worker_state), ("etl", etl_history),
                             ("orders", reporting.latest_orders), ("freshness", reporting.freshness)):
            try:
                state[name] = reader()
            except Exception as exc:
                LOG.warning("Không đọc được %s: %s", name, type(exc).__name__)
                state[name] = None
                state.setdefault("errors", {})[name] = type(exc).__name__
        with self.lock:
            self.latest = state
            if state.get("kafka"):
                self.samples.append((state["checked_at"], state["kafka"][TOPIC_ORDERS]["total"],
                                     state["kafka"][TOPIC_ORDERS]["lag"]))


def throughput(samples: list[tuple], bucket: float = 15.0, span: float = 600.0) -> list[dict]:
    """Bản tin/giây theo từng khoảng 15 giây, tính từ chênh lệch offset nên không phụ thuộc nguồn gửi."""
    if len(samples) < 2:
        return []
    end = samples[-1][0]
    points, edge = [], max(samples[0][0], end - span)
    while edge + bucket <= end + 0.5:
        inside = [s for s in samples if edge <= s[0] <= edge + bucket]
        if len(inside) >= 2 and inside[-1][0] > inside[0][0]:
            rate = (inside[-1][1] - inside[0][1]) / (inside[-1][0] - inside[0][0])
            points.append({"at": edge + bucket, "rate": round(max(0.0, rate), 2), "lag": inside[-1][2]})
        edge += bucket
    return points


def minio_client():
    """Tạo kết nối tới MinIO (kho thô) theo biến môi trường."""
    import urllib3
    from minio import Minio
    return Minio(os.getenv("MINIO_ENDPOINT_HOST", "localhost:9000"),
                 access_key=os.getenv("MINIO_ROOT_USER", "minioadmin"),
                 secret_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
                 secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
                 http_client=urllib3.PoolManager(timeout=urllib3.Timeout(connect=3, read=10), retries=False))


# Chỉ hiện cột cần cho việc đối chiếu; không đưa tên, số điện thoại, địa chỉ người mua lên màn hình.
SAFE_COLUMNS = ("_platform", "order_sn", "order_id", "item_sku", "seller_sku", "quantity", "order_status",
                "create_time", "created_time", "update_time", "updated_time", "buyer_total_amount", "total_amount",
                "_pipeline_kafka_partition", "_pipeline_kafka_offset", "_pipeline_ingested_at")


def preview_object(name: str, limit: int = 50) -> dict:
    """Đọc thử một tệp Parquet trong kho thô hoặc vùng cách ly để xem trên trang (tối đa `limit` dòng, đã bỏ cột thông tin cá nhân)."""
    if not name.startswith(("raw/orders/", "quarantine/orders/")) or ".." in name:
        raise ValueError("Chỉ xem được tệp trong raw/orders và quarantine/orders.")
    response = minio_client().get_object(BUCKET, name)
    try:
        payload = response.read()
    finally:
        response.close()
        response.release_conn()
    if name.endswith(".parquet"):
        import pyarrow.parquet as pq
        records = pq.read_table(io.BytesIO(payload)).to_pylist()
        if records and "_raw_payload_json" in records[0]:
            records = [json.loads(r["_raw_payload_json"]) for r in records]
        shown = [{c: r.get(c) for c in SAFE_COLUMNS if r.get(c) is not None} for r in records[:limit]]
    else:
        records = [json.loads(line) for line in payload.decode("utf-8").splitlines() if line.strip()]
        shown = [{"order_id": r.get("order_id"), "platform": r.get("platform"), "sku": r.get("sku"),
                  "quantity": r.get("quantity"), "rejection_reasons": r.get("rejection_reasons")} for r in records[:limit]]
    columns = list(dict.fromkeys(key for row in shown for key in row))
    return {"name": name, "bytes": len(payload), "total_rows": len(records), "columns": columns, "rows": shown}
