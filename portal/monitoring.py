"""Giám sát: truy vấn Prometheus, trạng thái dịch vụ, luật cảnh báo. Tất cả chỉ đọc."""
from __future__ import annotations

import json
import os
import re
import socket
import time
from concurrent.futures import ThreadPoolExecutor

import requests

from portal import reporting
from portal.settings import (ALERTMANAGER_URL, DATA, GRAFANA_PUBLIC_URL, KAFKA, MLFLOW_URL, PROMETHEUS_URL, ROOT,
                             SERVING_URL)

GRAFANA_DASHBOARD = ROOT / "monitoring/grafana/provisioning/dashboards/ecommerce_mlops_dashboard.json"
RANGES = {"15m": (900, 15), "1h": (3600, 30), "6h": (21600, 120), "24h": (86400, 600), "7d": (604800, 3600)}

# Biểu đồ dựng sẵn. Giá trị -1 của gauge nghĩa là "chưa đo được", nên lọc >= 0 để không vẽ số giả.
PANELS = [
    {"id": "latency", "title": "Độ trễ từ lúc nhận đến lúc vào kho (p95)", "unit": "s", "threshold": 60,
     "threshold_label": "Yêu cầu dưới 60 giây", "note": "Mẻ ETL gần nhất",
     "series": [{"name": "p95", "query": "ecommerce_pipeline_ingest_to_warehouse_p95_seconds >= 0"}]},
    {"id": "pending", "title": "Tệp thô chờ xử lý", "unit": "", "note": "Object Parquet chưa qua ETL",
     "series": [{"name": "Tệp chờ", "query": "ecommerce_pipeline_pending_objects >= 0"}]},
    {"id": "heartbeat", "title": "Nhịp tim của pipeline", "unit": "s", "threshold": 180,
     "threshold_label": "Quá 180 giây là mất tín hiệu", "note": "Số giây từ lần báo gần nhất, vẽ tối đa 600",
     # Máy tắt nhiều ngày làm tuổi nhịp tim lên hàng trăm nghìn giây và ép phẳng phần còn lại của biểu đồ.
     "series": [{"name": "Tuổi nhịp tim", "query": "clamp_max(ecommerce_pipeline_heartbeat_age_seconds >= 0, 600)"}]},
    {"id": "requests", "title": "Yêu cầu tới API dự báo", "unit": "/s", "note": "Trung bình trượt 5 phút",
     "series": [{"name": "Yêu cầu", "query": "sum(rate(ecommerce_api_requests_total[5m]))"}]},
    {"id": "apilatency", "title": "Thời gian trả lời của API (p95)", "unit": "s", "note": "Trung bình trượt 5 phút",
     "series": [{"name": "p95", "query": "histogram_quantile(0.95, sum by (le) (rate(ecommerce_api_request_duration_seconds_bucket[5m])))"}]},
    {"id": "source", "title": "Dự báo theo nguồn", "unit": "/s", "note": "Mô hình thật so với công thức dự phòng",
     "series": [{"name": "Mô hình trong Registry", "query": 'sum(rate(ecommerce_predictions_total{model_source="mlflow_registry"}[5m]))'},
                {"name": "Công thức dự phòng", "query": 'sum(rate(ecommerce_predictions_total{model_source=~"heuristic.*"}[5m]))'}]},
]


# Tên hiển thị tiếng Việt cho dashboard Grafana, tra theo tên gốc trong tệp provisioning. Chỉ đổi cách hiện trên cổng:
# tệp dashboard giữ nguyên, panel chưa có trong bảng này thì hiện tên gốc.
_NOT_MEASURED = {"-1": "Chưa đo"}
_READY = {"0": "Chưa sẵn sàng", "1": "Sẵn sàng"}
DISPLAY = {
    "HỆ THỐNG PHỤC VỤ MÔ HÌNH (MODEL SERVING STATUS)": {"title": "Phục vụ mô hình"},
    "Model Registry Status": {"title": "Mô hình đang phục vụ"},
    "Service Uptime": {"title": "API dự báo đã chạy liên tục"},
    "Total API Requests": {"title": "Yêu cầu dự báo đã nhận", "note": "Từ khi API khởi động"},
    "Data Drift Status": {"title": "Đặc trưng đổi phân phối", "note": "Lần kiểm tra drift gần nhất", "mappings": {"-1": "Chưa kiểm tra"}},
    "QUẢN TRỊ TỒN KHO & CẢNH BÁO NHẬP HÀNG (INVENTORY ALERTS)": {
        "title": "Tồn kho và cảnh báo nhập hàng",
        "note": "API dự báo tính nhanh cho cả danh mục với thời gian chờ 3 ngày và mức phục vụ 95%. "
                "Số dùng để đặt hàng nằm ở trang Đặt hàng, tính theo từng nhóm ABC."},
    "🔴 CRITICAL (Báo động đỏ: Tồn kho <= Safety Stock)": {"title": "SKU nguy cấp", "note": "Tồn không quá mức an toàn"},
    "🟡 WARNING (Cảnh báo vàng: Tồn kho <= Reorder Point)": {"title": "SKU cần đặt hàng", "note": "Tồn không quá điểm đặt hàng"},
    "🟢 NORMAL (Tồn kho an toàn > Reorder Point)": {"title": "SKU ổn định", "note": "Tồn cao hơn điểm đặt hàng"},
    "Tỷ lệ phân bố trạng thái kho hàng": {"title": "Tỷ lệ SKU theo trạng thái tồn kho",
                                          "names": {"critical": "Nguy cấp", "warning": "Cần đặt", "normal": "Ổn định"}},
    "LƯU LƯỢNG YÊU CẦU & HIỆU NĂNG PHỤC VỤ (TRAFFIC & LATENCY)": {"title": "Lưu lượng yêu cầu"},
    "API Request Rate (RPS by Endpoint)": {"title": "Số yêu cầu mỗi giây theo đường dẫn API"},
    "ĐỘ SẴN SÀNG, FALLBACK & ĐỘ TRỄ (RELIABILITY)": {"title": "Độ sẵn sàng và thời gian trả lời"},
    "Model Ready": {"title": "Mô hình và lịch sử bán", "mappings": _READY},
    "Heuristic Fallback Forecasts / sec": {"title": "Dự báo bằng công thức dự phòng", "names": {"Fallback forecasts": "Dự báo dự phòng"}},
    "API Latency P95 by Endpoint": {"title": "Thời gian trả lời, 95% yêu cầu nhanh hơn mức này"},
    "API Latency P99 by Endpoint": {"title": "Thời gian trả lời, 99% yêu cầu nhanh hơn mức này"},
    "TRAINING DATA READINESS": {"title": "Dữ liệu huấn luyện"},
    "Trạng thái dữ liệu huấn luyện": {"title": "Lịch sử để huấn luyện",
                                      "mappings": {"-1": "Chưa đánh giá", "0": "Thiếu lịch sử", "1": "Đủ dữ liệu"}},
    "Coverage lịch sử: hiện có / yêu cầu (ngày)": {"title": "Số ngày lịch sử hiện có và yêu cầu"},
    "Cần nạp thêm (ngày)": {"title": "Số ngày còn thiếu"},
    "DATA PIPELINE END TO END": {"title": "Pipeline dữ liệu"},
    "Pipeline Ready": {"title": "Pipeline", "mappings": _READY},
    "Objects awaiting ETL": {"title": "Tệp thô chờ xử lý", "mappings": _NOT_MEASURED},
    "Oldest pending raw": {"title": "Tệp chờ lâu nhất", "mappings": _NOT_MEASURED},
    "Last batch ingest to warehouse P95": {"title": "Độ trễ vào kho (p95)", "note": "Mẻ gần nhất", "mappings": _NOT_MEASURED},
    "Last batch volume ratio": {"title": "Số dòng của mẻ gần nhất", "note": "So với trung vị các mẻ trước", "unit": "x",
                                "mappings": _NOT_MEASURED},
    "Last batch volume anomaly": {"title": "Mức lệch số dòng", "note": "Lệch nhiều là dưới 0,25 hoặc trên 4 lần trung vị",
                                  "mappings": {"-1": "Chưa đo", "0": "Bình thường", "1": "Lệch nhiều"}},
}


def prometheus(path: str, **params) -> dict:
    """Gọi HTTP API của Prometheus (/api/v1/<path>) và trả phần data; báo lỗi nếu Prometheus không trả success."""
    response = requests.get(f"{PROMETHEUS_URL}/api/v1/{path}", params=params, timeout=10)
    body = response.json()
    if body.get("status") != "success":
        raise ValueError(body.get("error") or "Prometheus không trả kết quả.")
    return body["data"]


def panels(span: str) -> dict:
    """Lấy dữ liệu cho các biểu đồ dựng sẵn của trang Giám sát trong khoảng thời gian `span` (ví dụ 1h, 6h, 24h)."""
    if span not in RANGES:
        raise ValueError("Khoảng thời gian không hợp lệ.")
    seconds, step = RANGES[span]
    end = time.time()

    def load(panel):
        series = []
        for item in panel["series"]:
            data = prometheus("query_range", query=item["query"], start=end - seconds, end=end, step=step)
            # JSON không có NaN; Prometheus trả "NaN" khi chưa có yêu cầu nào trong cửa sổ.
            points = [[float(t), float(v)] for r in data["result"][:1] for t, v in r["values"] if v not in ("NaN", "+Inf", "-Inf")]
            series.append({"name": item["name"], "query": item["query"], "points": points})
        return {**{k: v for k, v in panel.items() if k != "series"}, "series": series}

    with ThreadPoolExecutor(max_workers=6) as pool:
        return {"panels": list(pool.map(load, PANELS)), "start": end - seconds, "end": end, "step": step}


def dashboard(span: str) -> dict:
    """Vẽ lại đúng các panel của dashboard Grafana trong repo.

    Đọc tệp provisioning nên panel thêm ở Grafana cũng hiện ở đây, mà Grafana vẫn giữ nguyên đăng nhập.
    """
    if span not in RANGES:
        raise ValueError("Khoảng thời gian không hợp lệ.")
    source = json.loads(GRAFANA_DASHBOARD.read_text(encoding="utf-8"))
    seconds, step = RANGES[span]
    end = time.time()

    def title_of(panel):
        show = DISPLAY.get(panel["title"], {})
        return {"title": show.get("title", panel["title"]), "source": panel["title"], "note": show.get("note")}

    def load(panel):
        chart = panel["type"] == "timeseries"
        show = DISPLAY.get(panel["title"], {})
        defaults = (panel.get("fieldConfig") or {}).get("defaults") or {}
        mappings = {key: option.get("text") for m in defaults.get("mappings") or [] if m.get("type") == "value"
                    for key, option in m["options"].items()}
        names = show.get("names", {})
        series = []
        for target in panel.get("targets") or []:
            data = (prometheus("query_range", query=target["expr"], start=end - seconds, end=end, step=step) if chart
                    else prometheus("query", query=target["expr"]))
            for result in data["result"][:8]:
                legend = re.sub(r"\{\{\s*(\w+)\s*\}\}", lambda m: result["metric"].get(m[1], ""), target.get("legendFormat") or "")
                values = result["values"] if chart else [result["value"]]
                series.append({"name": names.get(legend, legend) or panel["title"],
                               "points": [[float(t), float(v)] for t, v in values if v not in ("NaN", "+Inf", "-Inf")]})
        return {"id": panel.get("id"), **title_of(panel), "type": "chart" if chart else "share" if panel["type"] == "piechart" else "stat",
                "unit": show.get("unit", defaults.get("unit")), "mappings": {**mappings, **show.get("mappings", {})}, "series": series}

    sections: list[dict] = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = []
        for panel in source["panels"]:
            if panel["type"] == "row":
                sections.append({**title_of(panel), "panels": []})
                continue
            if not sections:
                sections.append({**title_of(source), "panels": []})
            futures.append((sections[-1], pool.submit(load, panel)))
        for section, future in futures:
            section["panels"].append(future.result())
    return {"title": source["title"], "sections": sections, "start": end - seconds, "end": end, "step": step}


def query(expression: str) -> dict:
    """Chạy một biểu thức PromQL người dùng nhập (ô truy vấn tự do) và trả kết quả tại thời điểm hiện tại."""
    expression = expression.strip()
    if not 1 <= len(expression) <= 2000:
        raise ValueError("Hãy nhập một biểu thức PromQL.")
    data = prometheus("query", query=expression, timeout="8s")
    result = data["result"]
    if data["resultType"] in {"scalar", "string"}:
        return {"type": data["resultType"], "rows": [{"labels": {}, "value": result[1]}]}
    return {"type": data["resultType"],
            "rows": [{"labels": r["metric"], "value": r["value"][1] if "value" in r else r["values"][-1][1]} for r in result[:200]]}


def metric_names() -> list[str]:
    """Danh sách tên chỉ số Prometheus đang có, dùng để gợi ý trong ô truy vấn (bỏ các chuỗi phụ _bucket, _created)."""
    return [n for n in prometheus("label/__name__/values") if not n.endswith(("_bucket", "_created"))]


def alerts() -> dict:
    """Các luật cảnh báo đang nạp trong Prometheus và trạng thái từng luật (bình thường / đang chờ / đang báo)."""
    rules = [{"name": r["name"], "state": r["state"], "query": r["query"], "for": r.get("duration", 0),
              "severity": (r.get("labels") or {}).get("severity"), "summary": (r.get("annotations") or {}).get("summary")
              or (r.get("annotations") or {}).get("description"),
              "active_since": min((a["activeAt"] for a in r.get("alerts", [])), default=None)}
             for group in prometheus("rules", type="alert")["groups"] for r in group["rules"]]
    order = {"firing": 0, "pending": 1, "inactive": 2}
    rules.sort(key=lambda r: (order.get(r["state"], 3), r["name"]))
    targets = [{"job": t["labels"].get("job"), "url": t["scrapeUrl"], "health": t["health"], "last_scrape": t["lastScrape"],
                "seconds": t.get("lastScrapeDuration"), "error": t.get("lastError")}
               for t in prometheus("targets", state="active")["activeTargets"]]
    return {"rules": rules, "targets": targets, "history": alert_history()}


def firing() -> int:
    """Số cảnh báo đang ở trạng thái báo động (firing)."""
    return len([a for a in prometheus("alerts")["alerts"] if a["state"] == "firing"])


def alert_history(limit: int = 20) -> list[dict]:
    """Cảnh báo mà bộ nhận nội bộ đã ghi lại; đọc phần cuối tệp để không nạp cả lịch sử dài."""
    path = DATA / "monitoring/alerts.jsonl"
    try:
        with open(path, "rb") as handle:
            handle.seek(0, 2)
            handle.seek(max(0, handle.tell() - 200_000))
            lines = handle.read().decode("utf-8", "ignore").splitlines()
    except OSError:
        return []
    found = []
    for line in reversed(lines):
        try:
            record = json.loads(line)
        except ValueError:
            continue
        payload = record.get("payload") if isinstance(record.get("payload"), dict) else record
        for alert in payload.get("alerts") or []:
            labels, notes = alert.get("labels") or {}, alert.get("annotations") or {}
            found.append({"name": labels.get("alertname"), "status": alert.get("status"), "started_at": alert.get("startsAt"),
                          "ended_at": alert.get("endsAt") if alert.get("status") == "resolved" else None,
                          "summary": notes.get("summary") or notes.get("description")})
        if len(found) >= limit:
            break
    return found[:limit]


def services() -> list[dict]:
    """Kiểm tra từng dịch vụ bằng chính endpoint sức khỏe của nó."""
    def http(url, name, note, link=None, accept=(200,)):
        """Gọi endpoint sức khỏe của một dịch vụ web, ghi kết quả và thời gian phản hồi."""
        begin = time.monotonic()
        try:
            code = requests.get(url, timeout=4).status_code
            return {"name": name, "ok": code in accept, "note": note, "link": link, "ms": round((time.monotonic() - begin) * 1000)}
        except requests.RequestException as exc:
            return {"name": name, "ok": False, "note": note, "link": link, "error": type(exc).__name__}

    def kafka():
        """Kafka không có endpoint HTTP: thử mở kết nối TCP tới broker."""
        host, port = KAFKA.split(",")[0].rsplit(":", 1)
        begin = time.monotonic()
        try:
            with socket.create_connection((host, int(port)), timeout=3):
                return {"name": "Kafka", "ok": True, "note": "Nhận và giữ sự kiện", "ms": round((time.monotonic() - begin) * 1000)}
        except OSError as exc:
            return {"name": "Kafka", "ok": False, "note": "Nhận và giữ sự kiện", "error": type(exc).__name__}

    def postgres():
        """Chạy SELECT 1 để biết kho PostgreSQL còn trả lời."""
        begin = time.monotonic()
        try:
            reporting.one("SELECT 1 AS ok")
            return {"name": "PostgreSQL", "ok": True, "note": "Kho dữ liệu và data mart", "ms": round((time.monotonic() - begin) * 1000)}
        except Exception as exc:
            return {"name": "PostgreSQL", "ok": False, "note": "Kho dữ liệu và data mart", "error": type(exc).__name__}

    def worker():
        """Đọc tệp trạng thái của pipeline-worker (nhịp tim) để biết worker còn chạy."""
        from portal.flow import worker_state
        state = worker_state()
        return {"name": "Pipeline worker", "ok": state["healthy"], "note": "ETL, xác nhận ngày, làm mới mart",
                "error": None if state["healthy"] else state["status"]}

    minio =("https://" if os.getenv("MINIO_SECURE", "false").lower() == "true" else "http://") + os.getenv("MINIO_ENDPOINT_HOST", "localhost:9000")
    checks = [
        kafka, lambda: http(minio + "/minio/health/live", "MinIO", "Kho thô Parquet", "http://localhost:9001/browser/ecom-raw-lake"),
        worker, postgres,
        lambda: http(MLFLOW_URL + "/health", "MLflow", "Thí nghiệm và Registry", "http://localhost:5000"),
        lambda: http(SERVING_URL + "/ready", "API dự báo", "Phục vụ mô hình", "http://localhost:8000/docs"),
        lambda: http(PROMETHEUS_URL + "/-/ready", "Prometheus", "Thu chỉ số, xét cảnh báo", "http://localhost:9090"),
        lambda: http(ALERTMANAGER_URL + "/-/ready", "Alertmanager", "Chuyển cảnh báo", "http://localhost:9093"),
        lambda: http(os.getenv("PORTAL_GRAFANA_URL", GRAFANA_PUBLIC_URL) + "/api/health", "Grafana", "Dashboard", GRAFANA_PUBLIC_URL),
    ]
    with ThreadPoolExecutor(max_workers=len(checks)) as pool:
        return list(pool.map(lambda check: check(), checks))
