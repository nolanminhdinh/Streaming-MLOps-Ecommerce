"""Thu dữ liệu trực tiếp: kéo định kỳ từ API bên ngoài, nhận đẩy qua khóa API, và bộ phát đơn mô phỏng."""
from __future__ import annotations

import hashlib
import json
import logging
import random
import re
import secrets
import threading
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit

import requests

from portal import ingest
from portal.settings import STORE, TOPIC_INVENTORY, TOPIC_ORDERS, read_json, write_json

LOG = logging.getLogger("portal.connectors")
CONFIG = STORE / "connectors.json"
KEY_FILE = STORE / "api_key.json"
KINDS = set(ingest.FIELDS)


def fetch(config: dict) -> list[dict]:
    """Gọi API một lần; lỗi trả về bằng câu người dùng sửa được."""
    headers = {"Accept": "application/json", "User-Agent": "streaming-mlops-portal"}
    if config.get("auth_header") and config.get("auth_value"):
        headers[config["auth_header"]] = config["auth_value"]
    params = {config["since_param"]: config["last_success_iso"]} if config.get("since_param") and config.get("last_success_iso") else None
    try:
        with requests.get(config["url"], headers=headers, params=params, timeout=15, stream=True) as response:
            if response.status_code in (401, 403):
                raise ValueError(f"API từ chối truy cập (mã {response.status_code}). Kiểm tra lại tên và giá trị header xác thực.")
            if response.status_code >= 400:
                raise ValueError(f"API trả mã lỗi {response.status_code}.")
            payload = response.raw.read(ingest.MAX_BYTES + 1, decode_content=True)
    except requests.Timeout as exc:
        raise ValueError("API không trả lời trong 15 giây.") from exc
    except requests.RequestException as exc:
        raise ValueError("Không kết nối được tới địa chỉ này. Kiểm tra lại URL và mạng.") from exc
    if len(payload) > ingest.MAX_BYTES:
        raise ValueError("Dữ liệu trả về lớn hơn 10 MB. Hãy giới hạn số bản ghi trong URL.")
    try:
        records = ingest.find_records(json.loads(payload), config.get("records_path") or None)
    except json.JSONDecodeError as exc:
        raise ValueError("API không trả về JSON.") from exc
    if len(records) > ingest.MAX_ROWS:
        raise ValueError(f"API trả {len(records)} bản ghi; mỗi lần nhận tối đa {ingest.MAX_ROWS}.")
    return records


def validate(body: dict) -> dict:
    """Kiểm tra cấu hình kết nối người dùng nhập (URL http/https, không chứa mật khẩu trong URL, chu kỳ hợp lệ...)."""
    url = str(body.get("url") or "").strip()
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        raise ValueError("URL phải bắt đầu bằng http:// hoặc https://.")
    if parts.username or parts.password:
        raise ValueError("Không đặt tài khoản trong URL. Dùng ô header xác thực.")
    kind = body.get("kind")
    if kind not in KINDS:
        raise ValueError("Hãy chọn loại dữ liệu: Shopee, TikTok Shop hoặc tồn kho.")
    interval = body.get("interval", 60)
    if type(interval) is not int or not 10 <= interval <= 86400:
        raise ValueError("Chu kỳ lấy dữ liệu từ 10 giây đến 24 giờ.")
    header = str(body.get("auth_header") or "").strip()
    value = str(body.get("auth_value") or "").strip()
    if header and not re.fullmatch(r"[A-Za-z0-9-]{1,64}", header):
        raise ValueError("Tên header xác thực không hợp lệ.")
    if "\n" in value or "\r" in value:
        raise ValueError("Giá trị xác thực không được xuống dòng.")
    name = str(body.get("name") or parts.hostname).strip()[:80]
    return {"name": name, "url": url, "kind": kind, "interval": interval, "auth_header": header, "auth_value": value,
            "records_path": str(body.get("records_path") or "").strip()[:200],
            "since_param": str(body.get("since_param") or "").strip()[:60]}


class Connectors:
    """Kết nối kéo. Cấu hình giữ trên máy (data/ bị .gitignore); mở lại cổng thì mọi kết nối ở trạng thái tạm dừng."""

    def __init__(self):
        self.lock = threading.RLock()
        self.items: dict[str, dict] = {}
        self.threads: dict[str, threading.Event] = {}
        for item in read_json(CONFIG, []) or []:
            item["enabled"] = False
            self.items[item["id"]] = item

    def _save(self):
        write_json(CONFIG, list(self.items.values()))

    @staticmethod
    def public(item: dict) -> dict:
        """Cấu hình kết nối để hiện trên trang: ẩn giá trị xác thực, chỉ báo có hay không."""
        shown = {k: v for k, v in item.items() if k not in {"auth_value", "seen"}}
        shown["has_auth"] = bool(item.get("auth_value"))
        return shown

    def list(self) -> list[dict]:
        """Danh sách kết nối kéo đã tạo."""
        with self.lock:
            return [self.public(i) for i in self.items.values()]

    def test(self, body: dict) -> dict:
        """Gọi thử API một lần, trả số bản ghi, tên cột và gợi ý ghép cột; chưa gửi gì vào Kafka."""
        config = validate(body)
        records = fetch(config)
        if not records:
            raise ValueError("API trả lời nhưng không có danh sách bản ghi. Điền “Đường dẫn tới danh sách”, ví dụ data.orders.")
        columns = ingest.columns_of(records)
        mapping = ingest.suggest_mapping(config["kind"], columns)
        missing = [f for f in ingest.FIELDS[config["kind"]]["required"] if f not in mapping]
        events = ingest.to_events(config["kind"], records, mapping, "TEST", vietnam_time=False)
        return {"records": len(records), "columns": columns[:60], "mapping": mapping,
                "missing": [{"field": f, "label": ingest.LABELS.get(f, f)} for f in missing],
                "sample": [{c: r.get(c) for c in list(mapping.values())[:8]} for r in records[:5]],
                "check": None if missing else ingest.dry_run(config["kind"], events)}

    def create(self, body: dict) -> dict:
        """Tạo kết nối mới (tối đa 20), ở trạng thái tạm dừng."""
        config = validate(body)
        with self.lock:
            if len(self.items) >= 20:
                raise ValueError("Tối đa 20 kết nối. Hãy xóa bớt kết nối không dùng.")
            item = {"id": secrets.token_hex(4), **config, "enabled": False, "created_at": time.time(), "last_run_at": None,
                    "last_success_iso": None, "last_message": "Chưa chạy", "last_ok": None, "fetched": 0, "published": 0, "seen": []}
            self.items[item["id"]] = item
            self._save()
        return self.public(item)

    def _get(self, connector_id: str) -> dict:
        if connector_id not in self.items:
            raise LookupError("Không tìm thấy kết nối này.")
        return self.items[connector_id]

    def set_enabled(self, connector_id: str, enabled: bool) -> dict:
        """Bật (chạy luồng kéo định kỳ) hoặc tạm dừng một kết nối."""
        with self.lock:
            item = self._get(connector_id)
            if connector_id in self.threads:
                self.threads.pop(connector_id).set()
            item["enabled"] = enabled
            if enabled:
                stop = self.threads[connector_id] = threading.Event()
                threading.Thread(target=self._loop, args=(item, stop), daemon=True, name="api-" + connector_id).start()
            self._save()
            return self.public(item)

    def delete(self, connector_id: str):
        """Dừng và xóa một kết nối."""
        with self.lock:
            self.set_enabled(connector_id, False)
            self.items.pop(connector_id)
            self._save()

    def _loop(self, item: dict, stop: threading.Event):
        while not stop.is_set():
            self.run_once(item)
            stop.wait(item["interval"])

    def run_once(self, item: dict) -> dict:
        """Một lượt kéo: chỉ gửi bản ghi mới hoặc có nội dung thay đổi so với các lượt trước."""
        started = datetime.now(timezone.utc).isoformat(timespec="seconds")
        try:
            records = fetch(item)
            mapping = ingest.suggest_mapping(item["kind"], ingest.columns_of(records)) if records else {}
            batch_id = ingest.Batches.new_id("connector")
            events = ingest.to_events(item["kind"], records, mapping, batch_id, vietnam_time=False)
            seen, fresh = set(item["seen"]), []
            for event in events:
                content = {k: v for k, v in event.items() if k != "_ingest_batch_id"}
                mark = hashlib.sha256(json.dumps(content, sort_keys=True, default=str).encode()).hexdigest()[:20]
                if mark not in seen:
                    seen.add(mark)
                    item["seen"].append(mark)
                    fresh.append(event)
            if fresh:
                ingest.batches.publish(item["kind"], fresh, batch_id, "connector", item["name"])
            with self.lock:
                item["seen"] = item["seen"][-5000:]
                item.update(last_ok=True, last_success_iso=started, fetched=item["fetched"] + len(records),
                            published=item["published"] + len(fresh),
                            last_message=f"Nhận {len(records)} bản ghi, gửi {len(fresh)} bản ghi mới")
        except ValueError as exc:
            item.update(last_ok=False, last_message=str(exc))
        except Exception as exc:
            LOG.exception("Kết nối %s lỗi", item["id"])
            item.update(last_ok=False, last_message=f"Lỗi khi xử lý ({type(exc).__name__}). Sẽ thử lại ở chu kỳ sau.")
        with self.lock:
            item["last_run_at"] = time.time()
            if item["id"] in self.items:
                self._save()
        return self.public(item)


def api_key(rotate: bool = False) -> str:
    """Khóa API cho hệ thống ngoài đẩy dữ liệu; tạo mới khi chưa có hoặc khi người vận hành yêu cầu đổi khóa."""
    stored = read_json(KEY_FILE, {}) or {}
    if rotate or not stored.get("key"):
        stored = {"key": "smp_" + secrets.token_urlsafe(24), "created_at": time.time()}
        write_json(KEY_FILE, stored)
    return stored["key"]


# ───────────────────────── Bộ phát đơn mô phỏng ─────────────────────────

class Simulator:
    """Cùng bộ sinh dữ liệu với ingestion/producer.py, thêm điều khiển tốc độ và tỷ lệ lỗi cố ý."""

    def __init__(self):
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.thread = None
        self.state = {"running": False, "sent": 0}

    def view(self) -> dict:
        """Trạng thái bộ phát mô phỏng: đang chạy không, đã gửi bao nhiêu đơn."""
        with self.lock:
            return dict(self.state)

    def start(self, body: dict) -> dict:
        """Bắt đầu phát đơn mô phỏng: tốc độ 0,5-12 đơn/giây, 1-60 phút, có thể kèm đơn lỗi cố ý để thử cách ly."""
        rate, minutes, faults = body.get("rate", 3), body.get("minutes", 5), body.get("faults", False)
        if type(rate) not in (int, float) or not 0.5 <= rate <= 12:
            raise ValueError("Tốc độ từ 0,5 đến 12 đơn mỗi giây.")
        if type(minutes) is not int or not 1 <= minutes <= 60:
            raise ValueError("Thời gian phát từ 1 đến 60 phút.")
        if type(faults) is not bool:
            raise ValueError("Tùy chọn chèn lỗi phải là đúng hoặc sai.")
        with self.lock:
            if self.state["running"]:
                raise ValueError("Đang phát rồi. Dừng lượt hiện tại trước khi bắt đầu lượt mới.")
            self.stop_event.clear()
            tag = "R" + datetime.now(timezone.utc).strftime("%H%M%S")
            self.state = {"running": True, "tag": tag, "rate": rate, "minutes": minutes, "faults": faults,
                          "started_at": time.time(), "ends_at": time.time() + minutes * 60, "sent": 0, "invalid": 0,
                          "resent": 0, "inventory": 0, "message": "Đang kết nối Kafka…", "error": None}
            self.thread = threading.Thread(target=self._run, args=(tag, rate, minutes * 60, faults), daemon=True, name="simulator")
            self.thread.start()
            return dict(self.state)

    def stop(self) -> dict:
        """Dừng bộ phát mô phỏng."""
        self.stop_event.set()
        return self.view()

    def _add(self, **counts):
        with self.lock:
            for key, value in counts.items():
                self.state[key] = self.state.get(key, 0) + value

    def _run(self, tag: str, rate: float, seconds: float, faults: bool):
        producer, error = None, None
        try:
            from data_simulator.data_simulator import ECommerceSimulator
            source = ECommerceSimulator(shopee_ratio=0.55, cancel_rate=0.12, order_id_tag=tag)
            producer = ingest.make_producer()
            with self.lock:
                self.state["message"] = "Đang phát đơn vào Kafka"
            begin = time.monotonic()
            last_snapshot, sent = -1e9, 0
            while not self.stop_event.is_set() and time.monotonic() - begin < seconds:
                elapsed = time.monotonic() - begin
                if elapsed - last_snapshot >= 60:
                    snapshot = source.get_inventory_snapshot()
                    for row in snapshot:
                        producer.send(TOPIC_INVENTORY, key=row["sku"].encode(), value=row)
                    last_snapshot = elapsed
                    self._add(inventory=len(snapshot))
                # Gửi đúng số đơn mà tốc độ yêu cầu tính tới lúc này, nên nhịp không trôi khi một vòng bị chậm.
                due = int(elapsed * rate) - sent
                futures, invalid, resent = [], 0, 0
                for _ in range(max(0, due)):
                    event = source.generate_event()
                    roll = random.random() if faults else 1.0
                    if roll < 0.04:
                        event["quantity"] = -1
                        invalid += 1
                    key = ingest.order_key(event).encode()
                    futures.append(producer.send(TOPIC_ORDERS, key=key, value=event))
                    if 0.04 <= roll < 0.08:
                        futures.append(producer.send(TOPIC_ORDERS, key=key, value=event))
                        resent += 1
                producer.flush(timeout=20)
                for future in futures:
                    future.get(timeout=15)
                sent += max(0, due)
                self._add(sent=max(0, due), invalid=invalid, resent=resent)
                self.stop_event.wait(0.5)
        except Exception as exc:
            LOG.exception("Bộ phát mô phỏng dừng vì lỗi")
            error = f"Dừng vì lỗi Kafka ({type(exc).__name__}). Số đơn đã xác nhận được giữ nguyên."
        finally:
            if producer is not None:
                producer.close(timeout=5)
            with self.lock:
                self.state.update(running=False, finished_at=time.time(), error=error,
                                  message=error or "Đã dừng phát. Worker tiếp tục xử lý phần Kafka đã nhận.")


def mock_orders(platform: str, limit: int) -> dict:
    """API mẫu ngay trong cổng, trả đơn mô phỏng đúng cấu trúc sàn, để thử kết nối khi chưa có API thật."""
    from dataclasses import asdict
    from data_simulator.data_simulator import ECommerceSimulator
    now = datetime.now(timezone.utc)
    source = ECommerceSimulator(cancel_rate=0.1, order_id_tag="M" + now.strftime("%H%M%S") + secrets.token_hex(1).upper())
    make = source._generate_shopee_event if platform == "shopee" else source._generate_tiktok_event
    orders = [{k: v for k, v in asdict(make(now)).items() if v is not None and not k.startswith("_")} for _ in range(limit)]
    return {"source": "simulated", "generated_at": now.isoformat(), "data": {"orders": orders, "count": len(orders)}}


connectors = Connectors()
simulator = Simulator()
