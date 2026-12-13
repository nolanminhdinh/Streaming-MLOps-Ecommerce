"""Cổng điều hành Streaming MLOps: một trang web cho dữ liệu, giám sát, mô hình và báo cáo tổng quan.

Chạy: docker compose --profile demo up -d --build portal, rồi mở http://localhost:8060.
Cổng chỉ mở trên máy cục bộ. Thao tác thay đổi phải đến từ chính trang này (mã phiên + kiểm tra Origin);
hệ thống ngoài chỉ gọi được /api/v1/ingest bằng khóa API.
"""
from __future__ import annotations

import csv
import io
import logging
import secrets
import threading
import time
from collections import OrderedDict

from fastapi import FastAPI, File, Header, HTTPException, Query, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from sqlalchemy.exc import SQLAlchemyError

from portal import connectors as sources
from portal import ingest, models, monitoring, reporting
from portal.flow import FlowSampler, preview_object
from portal.jobs import jobs
from portal.settings import GRAFANA_PUBLIC_URL, PORT, STATIC

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
LOG = logging.getLogger("portal")
TOKEN = secrets.token_urlsafe(32)
HOSTS = {f"localhost:{PORT}", f"127.0.0.1:{PORT}"}
PUSH_PREFIX = "/api/v1/ingest/"
MAX_JSON = 2 * 1024 * 1024

app = FastAPI(title="Cổng điều hành Streaming MLOps", docs_url=None, redoc_url=None, openapi_url=None)
flow = FlowSampler()


@app.middleware("http")
async def guard(request: Request, call_next):
    """Lớp bảo vệ chạy trước mọi yêu cầu: chỉ phục vụ localhost; thao tác ghi phải có mã phiên X-Portal-Token và đến từ chính trang này (trừ /api/v1/ingest dùng khóa API); giới hạn kích thước thân yêu cầu; thêm các header bảo mật và tắt bộ nhớ đệm của trình duyệt."""
    path, host = request.url.path, request.headers.get("host", "")
    pushing = path.startswith(PUSH_PREFIX)
    if not pushing and host not in HOSTS:
        return JSONResponse({"error": "Trang này chỉ phục vụ trên localhost."}, 403)
    if request.method not in {"GET", "HEAD"} and not pushing:
        origin = request.headers.get("origin")
        if origin not in {None, f"http://{host}"} or not secrets.compare_digest(request.headers.get("x-portal-token", ""), TOKEN):
            return JSONResponse({"error": "Phiên làm việc đã hết hạn. Tải lại trang rồi thử lại."}, 403)
    length = request.headers.get("content-length", "0")
    limit = ingest.MAX_BYTES + 100_000 if path == "/api/ingest/preview" else MAX_JSON
    if request.method == "POST" and (not length.isdigit() or int(length) > limit):
        return JSONResponse({"error": "Nội dung gửi lên quá lớn."}, 413)
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers.setdefault("Content-Security-Policy", (
        "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; script-src 'self'; connect-src 'self'; "
        "frame-src 'self'; frame-ancestors 'self'; base-uri 'none'; form-action 'self'"))
    if path.startswith("/api/") or path in {"/", "/index.html"} or path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-store"
    return response


@app.exception_handler(ValueError)
async def bad_request(_, exc: ValueError):
    """ValueError (dữ liệu nhập sai) -> mã 400 kèm câu báo lỗi."""
    return JSONResponse({"error": str(exc)}, 400)


@app.exception_handler(LookupError)
async def not_found(_, exc: LookupError):
    """LookupError (không tìm thấy) -> mã 404."""
    return JSONResponse({"error": str(exc).strip("'")}, 404)


@app.exception_handler(HTTPException)
async def http_error(_, exc: HTTPException):
    """Trả lỗi HTTP theo cùng định dạng {"error": ...}."""
    return JSONResponse({"error": exc.detail}, exc.status_code)


@app.exception_handler(RequestValidationError)
async def invalid_request(_, exc: RequestValidationError):
    """Tham số không đúng kiểu/khoảng cho phép -> mã 422."""
    return JSONResponse({"error": "Nội dung gửi lên không đúng định dạng."}, 400)


@app.exception_handler(SQLAlchemyError)
async def database_error(_, exc: SQLAlchemyError):
    """Lỗi kết nối hoặc truy vấn PostgreSQL -> mã 503, ghi chi tiết vào log, không lộ ra trang."""
    LOG.warning("Lỗi kho dữ liệu: %s", exc)
    return JSONResponse({"error": "Chưa đọc được kho dữ liệu. Kiểm tra PostgreSQL đã chạy chưa."}, 503)


@app.exception_handler(Exception)
async def unexpected(_, exc: Exception):
    """Lỗi chưa lường trước -> mã 503, ghi log đầy đủ, trang chỉ hiện tên loại lỗi."""
    LOG.exception("Lỗi ngoài dự kiến", exc_info=exc)
    return JSONResponse({"error": f"Chưa thực hiện được ({type(exc).__name__}). Kiểm tra trạng thái dịch vụ ở trang Giám sát."}, 503)


def answer(value, status: int = 200) -> JSONResponse:
    """Trả JSON; ngày giờ, Decimal... được đổi sang dạng JSON được."""
    return JSONResponse(jsonable_encoder(value), status)


# ───────────────────────── Trang và phiên ─────────────────────────

@app.get("/")
def index():
    """Trang web duy nhất (ứng dụng một trang); phần còn lại do JS trong static/ dựng."""
    return FileResponse(STATIC / "index.html")


@app.get("/healthz")
def healthz():
    """Kiểm tra sức khỏe cho Docker."""
    return {"status": "ok"}


@app.get("/api/session")
def session():
    """Cấp mã phiên cho trang; JS gửi kèm mã này ở mọi thao tác ghi."""
    return {"token": TOKEN, "grafana": GRAFANA_PUBLIC_URL}


# ───────────────────────── Tổng quan và nghiệp vụ ─────────────────────────

@app.get("/api/overview")
def overview(days: int = 30, platform: str | None = None):
    """Trang Tổng quan: số liệu kỳ báo cáo và các nhận định (doanh thu đổi vì đâu, việc cần chú ý)."""
    return answer(reporting.overview(days, platform or None))


@app.get("/api/products")
def product_list():
    """Danh sách sản phẩm cho ô tìm kiếm."""
    return answer({"items": reporting.products()})


@app.get("/api/product")
def product_detail(sku: str = Query(min_length=1, max_length=200), days: int = 30, platform: str | None = None):
    """Trang Sản phẩm: bán, tồn, dự báo, đề xuất đặt hàng của một SKU."""
    return answer(reporting.product(sku, days, platform or None))


@app.get("/api/catalog")
def product_catalog(days: int = 30, platform: str | None = None):
    """Bảng so sánh mọi sản phẩm."""
    return answer(reporting.catalog(days, platform or None))


def badge(read) -> int | None:
    """Con số cạnh tên trang ở menu. Nguồn hỏng thì bỏ trống, không kéo theo cả ô trạng thái dịch vụ."""
    try:
        return read()
    except Exception as exc:
        LOG.warning("Không đọc được số nhắc việc: %s", type(exc).__name__)
        return None


@app.get("/api/services")
def services():
    """Tình trạng từng dịch vụ và các con số cạnh tên trang trên menu."""
    return answer({"services": monitoring.services(), "checked_at": time.time(), "badges": {
        "nghiep-vu": badge(reporting.skus_to_order), "giam-sat": badge(monitoring.firing)}})


@app.get("/api/business")
def business():
    """Trang Đặt hàng: đề xuất đặt hàng nhà cung cấp và xu hướng số SKU theo mức khẩn."""
    return answer({**reporting.replenishment(), "mart": reporting.mart_history(), "freshness": reporting.freshness(), "trend": reporting.replenishment_trend()})


def chosen_quantities(chon: list[str], known: set[str]) -> dict[str, int]:
    """Đọc “SKU:số lượng” do người quản lý chọn; SKU có thể chứa dấu hai chấm nên tách từ bên phải."""
    if len(chon) > 300:
        raise ValueError("Một phiếu tối đa 300 sản phẩm.")
    picked = {}
    for item in chon:
        sku, _, quantity = item.rpartition(":")
        if sku not in known:
            raise ValueError(f"Không có sản phẩm mang mã {sku or item} trong lần đánh giá này.")
        if not (quantity.isascii() and quantity.isdigit()) or not 1 <= int(quantity) <= 1_000_000:
            raise ValueError(f"Số lượng đặt của {sku} phải là số nguyên từ 1 đến 1.000.000.")
        picked[sku] = int(quantity)
    return picked


@app.get("/api/business/order.csv")
def purchase_order(chon: list[str] = Query(default=[])):
    """Phiếu đặt hàng của ngày đánh giá gần nhất: các SKU người quản lý chọn, hoặc mọi SKU cần đặt nếu không chọn."""
    data = reporting.replenishment()
    picked = chosen_quantities(chon, {i["sku"] for i in data["items"]})
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["SKU", "Sản phẩm", "Nhóm ABC", "Tồn hiện có", "Điểm đặt hàng", "Số lượng đề xuất", "Số lượng đặt", "Mức khẩn",
                     "Đặt trước ngày", "Giá trị theo giá bán (VND)", "Lý do"])
    for item in data["items"]:
        advised = round(item["recommended_order_qty"] or 0)
        quantity = picked.get(item["sku"], 0) if picked else advised
        if quantity <= 0:
            continue
        row = [item["sku"], item["product_name"], item["abc_class"], item["on_hand"], round(item["reorder_point"] or 0),
               advised, quantity, item["urgency"], item["order_by_date"], round(quantity * (item["price"] or 0)), item["reason"]]
        # Dấu ' chặn Excel hiểu ô bắt đầu bằng =, +, -, @ là công thức (tên sản phẩm đến từ nguồn ngoài).
        writer.writerow(["'" + c if isinstance(c, str) and c[:1] in "=+-@" else c for c in row])
    name = f"de-xuat-dat-hang-{data['evaluated_on'] or 'chua-co'}.csv"
    return Response("﻿" + output.getvalue(), media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{name}"'})


# ───────────────────────── Luồng dữ liệu ─────────────────────────

@app.get("/api/flow")
def flow_state():
    """Trang Luồng dữ liệu: offset/lag Kafka, worker, các mẻ ETL, đơn mới nhất."""
    return answer({**flow.view(), "simulator": sources.simulator.view()})


@app.get("/api/lake/object")
def lake_object(name: str = Query(max_length=400)):
    """Xem thử nội dung một tệp trong kho thô hoặc vùng cách ly."""
    return answer(preview_object(name))


# ───────────────────────── Nạp dữ liệu ─────────────────────────

class Uploads:
    """Giữ nội dung tệp trong bộ nhớ giữa bước xem trước và bước gửi; tự quên sau 30 phút, không ghi ra đĩa."""

    def __init__(self, keep: int = 8, ttl: int = 1800):
        self.items: OrderedDict[str, tuple[float, str, list[dict]]] = OrderedDict()
        self.keep, self.ttl, self.lock = keep, ttl, threading.Lock()

    def put(self, name: str, records: list[dict]) -> str:
        """Giữ bản ghi của một tệp vừa tải lên, trả khóa để các bước sau lấy lại."""
        key = secrets.token_urlsafe(12)
        with self.lock:
            self.items[key] = (time.time(), name, records)
            while len(self.items) > self.keep:
                self.items.popitem(last=False)
        return key

    def get(self, key) -> tuple[str, list[dict]]:
        """Lấy lại tệp đã tải lên theo khóa; quá 30 phút thì báo tải lại."""
        with self.lock:
            item = self.items.get(str(key))
        if not item or time.time() - item[0] > self.ttl:
            raise LookupError("Tệp đã hết hạn xem trước. Hãy chọn lại tệp.")
        return item[1], item[2]


uploads = Uploads()


def describe_kind(kind: str, columns: list[str]) -> dict:
    """Mô tả loại dữ liệu đoán được: trường bắt buộc, trường tùy chọn và gợi ý ghép cột."""
    spec = ingest.FIELDS[kind]
    return {"kind": kind, "mapping": ingest.suggest_mapping(kind, columns),
            "fields": [{"field": f, "label": ingest.LABELS.get(f, f), "required": f in spec["required"]}
                       for f in spec["required"] + spec["optional"]]}


@app.post("/api/ingest/preview")
async def ingest_preview(file: UploadFile = File(...)):
    """Bước 1 nạp tệp: đọc tệp, đoán loại dữ liệu, gợi ý ghép cột, hiện vài dòng đầu."""
    payload = await file.read(ingest.MAX_BYTES + 1)
    records = await run_in_threadpool(ingest.parse_file, file.filename or "", payload)
    columns = ingest.columns_of(records)
    kind = ingest.detect_kind(columns)
    return answer({"upload": uploads.put(file.filename or "tệp", records), "name": file.filename, "rows": len(records),
                   "columns": columns, "detected": kind, "kinds": {k: describe_kind(k, columns) for k in ingest.FIELDS}})


def prepare(body: dict, batch_id: str) -> tuple[str, str, list[dict]]:
    """Lấy tệp đã tải và bảng ghép cột người dùng xác nhận, đổi thành sự kiện để chạy thử hoặc gửi."""
    name, records = uploads.get(body.get("upload"))
    kind, mapping = body.get("kind"), body.get("mapping")
    if kind not in ingest.FIELDS:
        raise ValueError("Hãy chọn loại dữ liệu.")
    if not isinstance(mapping, dict):
        raise ValueError("Thiếu phần ghép cột.")
    missing = [ingest.LABELS.get(f, f) for f in ingest.FIELDS[kind]["required"] if not mapping.get(f)]
    if missing:
        raise ValueError("Chưa ghép cột bắt buộc: " + ", ".join(missing) + ".")
    return name, kind, ingest.to_events(kind, records, mapping, batch_id, body.get("timezone", "vn") == "vn")


@app.post("/api/ingest/check")
def ingest_check(body: dict):
    """Bước 2: chạy thử bằng mã ETL thật, báo trước số dòng hợp lệ / trùng / bị cách ly; chưa gửi gì."""
    _, kind, events = prepare(body, "CHECK")
    return answer(ingest.dry_run(kind, events))


@app.post("/api/ingest/publish")
def ingest_publish(body: dict):
    """Bước 3: gửi các sự kiện lên Kafka thành một lô có mã riêng."""
    batch_id = ingest.batches.new_id("file")
    name, kind, events = prepare(body, batch_id)
    expected = ingest.dry_run(kind, events)
    if expected["masked_ids"]:
        raise ValueError(f"{expected['masked_ids']} dòng có mã đơn bị che bằng dấu *. Nhiều đơn khác nhau sẽ trùng mã, "
                         "nên không thể nạp tệp đã ẩn danh kiểu này.")
    return answer(ingest.batches.publish(kind, events, batch_id, "file", name, expected), 202)


@app.get("/api/ingest/batches")
def ingest_batches():
    """Các lô nạp gần nhất."""
    return answer({"batches": ingest.batches.list()})


@app.get("/api/ingest/batches/{batch_id}")
def ingest_batch(batch_id: str):
    """Lô đang ở đâu trên đường Kafka -> kho thô -> kho dữ liệu, và dòng nào bị cách ly."""
    return answer(ingest.batches.track(batch_id))


@app.get("/api/ingest/template/{kind}.csv")
def template(kind: str):
    """Tệp mẫu chạy được ngay: đơn mô phỏng có mã riêng theo thời điểm tải, kèm một dòng lỗi để thử cách ly."""
    if kind not in ingest.FIELDS:
        raise LookupError("Không có tệp mẫu này.")
    if kind == "inventory":
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone(timedelta(hours=7))).strftime("%Y-%m-%d %H:%M:%S")
        records = [{"sku": f"MAU-TON-{i}", "product_name": f"Sản phẩm mẫu {i}", "category": "Mẫu", "stock_on_hand": 20 * i,
                    "lead_time_days": 3, "loaded_at": now} for i in (1, 2, 3)]
    else:
        records = sources.mock_orders(kind, 12)["data"]["orders"]
        records[-1]["quantity"] = -1
    columns = [f for f in ingest.FIELDS[kind]["required"] + ingest.FIELDS[kind]["optional"] if any(r.get(f) is not None for r in records)]
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(records)
    return Response("﻿" + output.getvalue(), media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="mau-{kind}.csv"'})


@app.get("/api/connectors")
def connector_list():
    """Các kết nối kéo API đã tạo, kèm khóa API (đã che) cho hệ thống ngoài."""
    return answer({"connectors": sources.connectors.list(), "api_key": sources.api_key()})


@app.post("/api/connectors/test")
def connector_test(body: dict):
    """Gọi thử một API trước khi lưu kết nối."""
    return answer(sources.connectors.test(body))


@app.post("/api/connectors")
def connector_create(body: dict):
    """Lưu kết nối kéo API mới (ở trạng thái tạm dừng)."""
    return answer(sources.connectors.create(body), 201)


@app.post("/api/connectors/{connector_id}/{action}")
def connector_action(connector_id: str, action: str):
    """Bật (start) hoặc tạm dừng (stop) một kết nối."""
    if action in {"start", "stop"}:
        return answer(sources.connectors.set_enabled(connector_id, action == "start"))
    raise LookupError("Thao tác không hợp lệ.")


@app.delete("/api/connectors/{connector_id}")
def connector_delete(connector_id: str):
    """Xóa một kết nối."""
    sources.connectors.delete(connector_id)
    return {"deleted": connector_id}


@app.post("/api/key/rotate")
def rotate_key():
    """Đổi khóa API của điểm nhận dữ liệu; khóa cũ hết hiệu lực."""
    return {"api_key": sources.api_key(rotate=True)}


@app.get("/mock/{platform}/orders")
def mock(platform: str, limit: int = Query(5, ge=1, le=50)):
    """API mẫu trả đơn mô phỏng theo cấu trúc sàn, để thử chức năng kéo API."""
    if platform not in {"shopee", "tiktok"}:
        raise LookupError("API mẫu chỉ có shopee và tiktok.")
    return answer(sources.mock_orders(platform, limit))


@app.post("/api/v1/ingest/{kind}")
def push(kind: str, body: dict, x_api_key: str = Header(default="")):
    """Điểm nhận dữ liệu cho hệ thống ngoài. Thân yêu cầu: {"records": [...]} với tên trường gốc của sàn."""
    if not secrets.compare_digest(x_api_key, sources.api_key()):
        raise HTTPException(401, "Khóa API không đúng.")
    if kind not in ingest.FIELDS:
        raise HTTPException(404, "Loại dữ liệu chỉ nhận shopee, tiktok hoặc inventory.")
    records = body.get("records")
    if not isinstance(records, list) or not records or not all(isinstance(r, dict) for r in records):
        raise ValueError("Thiếu danh sách “records”.")
    if len(records) > 1000:
        raise ValueError("Mỗi lần gửi tối đa 1.000 bản ghi.")
    batch_id = ingest.batches.new_id("push")
    # Hệ thống ngoài phải gửi đúng tên trường của hợp đồng; không đoán tên cột khi không có người xác nhận.
    mapping = {f: f for f in ingest.FIELDS[kind]["required"] + ingest.FIELDS[kind]["optional"]}
    events = ingest.to_events(kind, records, mapping, batch_id, vietnam_time=False)
    return answer(ingest.batches.publish(kind, events, batch_id, "push", "Hệ thống ngoài"), 202)


@app.post("/api/simulator/start")
def simulator_start(body: dict):
    """Bật bộ phát đơn mô phỏng."""
    return answer(sources.simulator.start(body), 202)


@app.post("/api/simulator/stop")
def simulator_stop():
    """Dừng bộ phát đơn mô phỏng."""
    return answer(sources.simulator.stop())


# ───────────────────────── Giám sát ─────────────────────────

@app.get("/api/monitoring/panels")
def monitoring_panels(range: str = "1h"):
    """Biểu đồ dựng sẵn của trang Giám sát."""
    return answer(monitoring.panels(range))


@app.get("/api/monitoring/dashboard")
def monitoring_dashboard(range: str = "1h"):
    """Các panel của dashboard Grafana, vẽ lại trên cổng."""
    return answer(monitoring.dashboard(range))


@app.get("/api/monitoring/alerts")
def monitoring_alerts():
    """Luật cảnh báo, cảnh báo đang báo và lịch sử cảnh báo."""
    return answer(monitoring.alerts())


@app.get("/api/monitoring/query")
def monitoring_query(expr: str = Query(max_length=2000)):
    """Chạy truy vấn PromQL tự do."""
    return answer(monitoring.query(expr))


@app.get("/api/monitoring/metrics")
def monitoring_metrics():
    """Tên các chỉ số Prometheus để gợi ý."""
    return answer({"names": monitoring.metric_names()})


# ───────────────────────── Mô hình ─────────────────────────

@app.get("/api/models")
def model_overview():
    """Trang Mô hình: mô hình đang phục vụ, sai số thực tế, drift, nhật ký triển khai."""
    return answer(models.overview())


@app.get("/api/models/registry")
def model_registry():
    """Các lượt huấn luyện (MLflow) và các phiên bản trong Model Registry."""
    return answer({"versions": models.versions(), "groups": models.training_groups()[:12], "audit": models.audit()})


@app.get("/api/models/check")
def model_check(run_id: str | None = None, version: str | None = None):
    """Chạy cổng chất lượng cho một run/phiên bản; chỉ đọc."""
    return answer(models.check_target(run_id, version))


@app.post("/api/models/deploy")
def model_deploy(body: dict):
    """Triển khai một run/phiên bản làm mô hình phục vụ: ĐỔI mô hình đang chạy, cần người vận hành gõ lại tên phiên bản để xác nhận."""
    result = models.deploy(run_id=body.get("run_id"), version=body.get("version"), confirm=str(body.get("confirm") or ""),
                           reason=str(body.get("reason") or ""))
    return answer(result, 200 if result["status"] == "succeeded" else 502)


@app.post("/api/models/reload")
def model_reload():
    """Yêu cầu API dự báo nạp lại mô hình theo manifest hiện tại."""
    result = models.reload_serving()
    models.record({"action": "reload", "status": "succeeded" if result["ok"] else "failed",
                   "to_version": (result["data"] or {}).get("version"), "error": None if result["ok"] else result["data"].get("detail")})
    return answer(result, 200 if result["ok"] else 502)


@app.post("/api/models/predict")
def model_predict(body: dict):
    """Dự báo thử cho một SKU qua API dự báo (không lưu kết quả)."""
    sku = body.get("sku")
    days = body.get("days", 14)
    if not isinstance(sku, str) or not 1 <= len(sku) <= 50:
        raise ValueError("Hãy chọn một SKU.")
    if type(days) is not int or not 1 <= days <= 30:
        raise ValueError("Số ngày dự báo từ 1 đến 30.")
    from datetime import date, timedelta
    ready = models.serving("/ready")["data"]
    start = date.fromisoformat(ready["history_end"]) + timedelta(days=1) if ready.get("history_end") else date.today()
    result = models.serving("/predict/demand", {"sku": sku, "from_date": str(start), "to_date": str(start + timedelta(days=days - 1)),
                                                "confidence_interval": True})
    if not result["ok"]:
        raise HTTPException(502, str(result["data"].get("detail") or "API dự báo không trả kết quả."))
    history = reporting.rows("""SELECT d.full_date AS day, SUM(f.net_quantity) AS units FROM mart.fact_sales_line f
        JOIN mart.dim_date d ON d.date_key = f.order_date_key JOIN mart.dim_product p USING (product_key)
        WHERE p.sku = :sku AND d.is_data_confirmed AND d.full_date > :start - 31 AND d.full_date < :start GROUP BY 1 ORDER BY 1""",
                             sku=sku, start=start)
    return answer({**result["data"], "history": history, "history_end": ready.get("history_end")})


@app.get("/api/jobs")
def job_list():
    """Các tác vụ dài (huấn luyện thử, kiểm tra drift) gần nhất."""
    return answer({"jobs": jobs.list()})


@app.get("/api/jobs/{job_id}")
def job_log(job_id: str):
    """Nhật ký của một tác vụ."""
    return answer(jobs.log(job_id))


@app.post("/api/jobs/cancel")
def job_cancel():
    """Dừng tác vụ đang chạy."""
    return answer(jobs.cancel())


@app.post("/api/jobs/start/{kind}")
def job_start(kind: str, body: dict):
    """Bắt đầu huấn luyện thử (train) hoặc kiểm tra drift (drift); chạy trong thư mục tạm."""
    return answer(jobs.start(kind, body), 202)


@app.get("/reports/drift", response_class=HTMLResponse)
def drift_report():
    """Báo cáo drift dạng HTML do drift_detector.py sinh ra."""
    from portal.settings import DATA
    path = DATA / "monitoring_reports/data_drift_report.html"
    if not path.exists():
        raise LookupError("Chưa có báo cáo drift.")
    # Báo cáo do script dự án sinh ra; mở trong sandbox để mã bên trong không gọi được API của cổng.
    return HTMLResponse(path.read_text(encoding="utf-8"), headers={"Content-Security-Policy": "sandbox; default-src 'none'; style-src 'unsafe-inline' https:; font-src https:"})


app.mount("/static", StaticFiles(directory=STATIC), name="static")
