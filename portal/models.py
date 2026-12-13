"""Quản trị mô hình: xem thí nghiệm và phiên bản, triển khai có cổng chất lượng, quay lại phiên bản cũ.

Triển khai chỉ xảy ra khi người vận hành bấm và gõ lại tên phiên bản. Thứ tự: kiểm tra điều kiện → đăng ký →
ghi manifest → yêu cầu API nạp lại → chỉ đổi stage khi API xác nhận đúng phiên bản. Lỗi ở bước nào thì manifest cũ
được khôi phục và mô hình cũ tiếp tục phục vụ.
"""
from __future__ import annotations

import json
import math
import os
import threading
import time
from datetime import datetime, timezone

import requests

from portal.settings import (DATA, EXPERIMENT_BASELINE, EXPERIMENT_PORTAL, MLFLOW_URL, MODEL_NAME, SERVING_URL, STORE,
                             read_json, write_json)

MANIFEST = DATA / "model_manifest.json"
AUDIT = STORE / "model_audit.jsonl"
PROTOCOL = "origin_t_plus_1_pooled_wape_v2"
STRATEGY = "recursive_multi_step"
BLOCKED_ORIGINS = {"", "unknown", "unverified_warehouse", "synthetic_demo", "simulator"}
LOCK = threading.Lock()
NAMES = {"naive": "Naive", "seasonal_naive": "Seasonal Naive", "moving_average": "Trung bình trượt", "ridge": "Ridge", "lightgbm": "LightGBM"}


def mlflow_api(method: str, endpoint: str, **payload) -> dict:
    """Gọi REST API của MLflow (GET hoặc POST) và trả JSON."""
    url = f"{MLFLOW_URL}/api/2.0/mlflow/{endpoint}"
    response = (requests.get(url, params=payload, timeout=10) if method == "GET" else requests.post(url, json=payload, timeout=10))
    if response.status_code >= 400:
        raise RuntimeError(f"MLflow trả mã {response.status_code} ở {endpoint}")
    return response.json()


def serving(path: str, body: dict | None = None, headers: dict | None = None, timeout: float = 15) -> dict:
    """Gọi API dự báo (serving); không ném lỗi mạng mà trả {ok, status, data} để trang hiện được lý do."""
    try:
        response = (requests.get(SERVING_URL + path, timeout=timeout) if body is None
                    else requests.post(SERVING_URL + path, json=body, headers=headers, timeout=timeout))
    except requests.RequestException as exc:
        return {"ok": False, "status": 0, "data": {"detail": f"Không kết nối được API dự báo ({type(exc).__name__})."}}
    try:
        data = response.json()
    except ValueError:
        data = {"detail": "API trả lỗi không phải JSON."}
    return {"ok": response.ok, "status": response.status_code, "data": data}


# ───────────────────────── Đọc MLflow ─────────────────────────

def parse_run(run: dict, experiment: str) -> dict:
    """Rút các thông tin cần hiện từ một run MLflow: thuật toán, WAPE, bias, nguồn dữ liệu..."""
    info, data = run["info"], run.get("data", {})
    params = {p["key"]: p["value"] for p in data.get("params", [])}
    metrics = {m["key"]: m["value"] for m in data.get("metrics", [])}
    return {"run_id": info["run_id"], "experiment": experiment, "started_at": info.get("start_time", 0) / 1000,
            "finished_at": info.get("end_time", 0) / 1000 if info.get("end_time") else None, "status": info.get("status"),
            "algorithm": params.get("model_name"), "wape": metrics.get("cv_wape"), "bias": metrics.get("cv_bias"),
            "mae": metrics.get("cv_mae"), "rmse": metrics.get("cv_rmse"), "scored_rows": metrics.get("cv_scored_rows"),
            "undefined_folds": metrics.get("cv_undefined_wape_folds"), "data_origin": params.get("data_origin"),
            "protocol": params.get("evaluation_protocol"), "strategy": params.get("evaluation_strategy"),
            "source_datasets": params.get("source_datasets")}


def group_runs(runs: list[dict], gap: float = 1800) -> list[dict]:
    """Gộp các run thành từng lượt huấn luyện: mỗi lượt ghi mỗi thuật toán đúng một lần, liền nhau về thời gian."""
    groups: list[dict] = []
    for run in sorted(runs, key=lambda r: r["started_at"]):
        current = groups[-1] if groups else None
        if (current is None or current["experiment"] != run["experiment"]
                or run["algorithm"] in {r["algorithm"] for r in current["runs"]}
                or run["started_at"] - current["runs"][-1]["started_at"] > gap):
            current = {"experiment": run["experiment"], "started_at": run["started_at"], "runs": []}
            groups.append(current)
        current["runs"].append(run)
    for group in groups:
        scored = [r for r in group["runs"] if usable(r["wape"])]
        group["runs"].sort(key=lambda r: r["wape"] if usable(r["wape"]) else math.inf)
        group["best_run_id"] = min(scored, key=lambda r: r["wape"])["run_id"] if scored else None
        group["comparable"] = all(r["protocol"] == PROTOCOL and r["strategy"] == STRATEGY for r in group["runs"])
        group["data_origin"] = group["runs"][0]["data_origin"]
    return sorted(groups, key=lambda g: g["started_at"], reverse=True)


def usable(value) -> bool:
    """Có phải số hữu hạn dùng được không."""
    return isinstance(value, (int, float)) and math.isfinite(value)


def training_groups() -> list[dict]:
    """Các lượt huấn luyện (gom từ run của hai experiment: của cổng và của dòng lệnh), mới nhất trước."""
    groups = []
    for name in (EXPERIMENT_PORTAL, EXPERIMENT_BASELINE):
        try:
            experiment = mlflow_api("GET", "experiments/get-by-name", experiment_name=name)["experiment"]
        except RuntimeError:
            continue
        found = mlflow_api("POST", "runs/search", experiment_ids=[experiment["experiment_id"]], max_results=200,
                           order_by=["attributes.start_time DESC"]).get("runs", [])
        groups += group_runs([parse_run(r, name) for r in found])
    return sorted(groups, key=lambda g: g["started_at"], reverse=True)


def versions() -> list[dict]:
    """Các phiên bản mô hình trong Model Registry, kèm cờ phiên bản nào đang phục vụ (theo manifest)."""
    found = mlflow_api("GET", "model-versions/search", filter=f"name='{MODEL_NAME}'", max_results=100).get("model_versions", [])
    serving_version = str((read_json(MANIFEST, {}) or {}).get("version"))
    result = []
    for item in sorted(found, key=lambda v: int(v["version"]), reverse=True):
        tags = {t["key"]: t["value"] for t in item.get("tags", [])}
        result.append({"version": item["version"], "stage": item.get("current_stage"), "run_id": item.get("run_id"),
                       "created_at": int(item.get("creation_timestamp", 0)) / 1000, "algorithm": tags.get("framework"),
                       "wape": float(tags["wape"]) if tags.get("wape") else None, "data_origin": tags.get("data_origin"),
                       "serving": str(item["version"]) == serving_version, "description": item.get("description")})
    return result


def overview() -> dict:
    """Mô hình đang phục vụ, sẵn sàng hay chưa, và sai số đo được sau triển khai."""
    from portal import reporting
    # Mỗi ngày lấy mô hình chấm được nhiều SKU nhất; kèm cả phiên bản trước để thấy sai số qua các lần đổi mô hình.
    live = reporting.rows("""
        SELECT * FROM (
            SELECT DISTINCT ON (d.full_date) d.full_date AS day, COUNT(*) AS scored, SUM(f.absolute_error)::FLOAT AS abs_error,
                   SUM(f.actual_quantity)::FLOAT AS actual, SUM(f.predicted_quantity)::FLOAT AS predicted,
                   COUNT(*) FILTER (WHERE f.forecast_generated_at::DATE > d.full_date) AS made_late,
                   m.model_version AS version, m.model_name AS algorithm, m.is_serving AS serving
            FROM mart.fact_demand_forecast f JOIN mart.dim_date d ON d.date_key = f.target_date_key
            JOIN mart.dim_model m USING (model_key)
            WHERE f.actual_complete AND f.horizon_days = 1
            GROUP BY d.full_date, m.model_version, m.model_name, m.is_serving ORDER BY d.full_date DESC, COUNT(*) DESC) x
        ORDER BY day DESC LIMIT 30""")
    # Sai số của mô hình đang phục vụ theo tầm dự báo: khi mô hình mới phát ít đợt, tầm 1 ngày có rất ít điểm
    # nhưng các tầm dài hơn đã có số. "made_late" là dự báo được tạo sau khi ngày mục tiêu đã qua (dự báo làm bù:
    # mô hình chỉ thấy lịch sử trước ngày phát, nhưng không phải dự báo đưa ra trước).
    horizons = reporting.rows("""
        SELECT CASE WHEN f.horizon_days = 1 THEN '1' WHEN f.horizon_days <= 3 THEN '2-3' WHEN f.horizon_days <= 7 THEN '4-7'
                    WHEN f.horizon_days <= 14 THEN '8-14' ELSE '15+' END AS horizon, MIN(f.horizon_days) AS first_day,
               COUNT(*) AS scored, SUM(f.absolute_error)::FLOAT AS abs_error, SUM(f.actual_quantity)::FLOAT AS actual,
               SUM(f.predicted_quantity)::FLOAT AS predicted,
               COUNT(*) FILTER (WHERE f.forecast_generated_at::DATE > d.full_date) AS made_late
        FROM mart.fact_demand_forecast f JOIN mart.dim_date d ON d.date_key = f.target_date_key JOIN mart.dim_model m USING (model_key)
        WHERE m.is_serving AND f.actual_complete GROUP BY 1 ORDER BY 2""")
    issues = reporting.rows("""
        SELECT i.full_date AS history_end, COUNT(*) AS forecasts, MIN(f.forecast_generated_at) AS generated_at
        FROM mart.fact_demand_forecast f JOIN mart.dim_date i ON i.date_key = f.issued_date_key JOIN mart.dim_model m USING (model_key)
        WHERE m.is_serving GROUP BY 1 ORDER BY 1 DESC LIMIT 12""")
    today = reporting.business_today()
    sold = reporting.rows("""SELECT d.full_date AS day, SUM(f.net_quantity) AS units FROM mart.fact_sales_line f
        JOIN mart.dim_date d ON d.date_key = f.order_date_key
        WHERE d.is_data_confirmed AND d.full_date BETWEEN :today - 45 AND :today - 1 GROUP BY 1 ORDER BY 1""", today=today)
    ahead = reporting.rows("""SELECT d.full_date AS day, SUM(f.predicted_quantity)::FLOAT AS units, COUNT(*) AS skus
        FROM mart.fact_demand_forecast f JOIN mart.dim_date d ON d.date_key = f.target_date_key JOIN mart.dim_model m USING (model_key)
        WHERE m.is_serving AND f.is_latest_for_target AND d.full_date >= :today GROUP BY 1 ORDER BY 1""", today=today)
    snapshot = reporting.one("""SELECT model_version, algorithm, snapshot_at_vn, forecast_from, forecast_to, history_end,
        skus_requested, skus_model, skus_heuristic, skus_failed, cv_wape::FLOAT AS cv_wape, cv_bias::FLOAT AS cv_bias FROM bi.model_status""")
    manifest = read_json(MANIFEST, {}) or {}
    return {"manifest": manifest, "metadata": serving("/model/metadata")["data"], "ready": serving("/ready"),
            "training": serving_training(manifest), "batch": snapshot, "drift": drift_summary(),
            "demand": {"sold": sold, "ahead": ahead}, "issues": issues,
            "horizons": [{**r, "wape": 100 * r["abs_error"] / r["actual"] if r["actual"] else None,
                          "bias": 100 * (r["predicted"] - r["actual"]) / r["actual"] if r["actual"] else None} for r in horizons],
            "live_error": [{**r, "wape": 100 * r["abs_error"] / r["actual"] if r["actual"] else None} for r in reversed(live)]}


# Thời điểm bắt đầu của run không bao giờ đổi, nên chỉ hỏi MLflow một lần cho mỗi run.
RUN_STARTS: dict[str, float] = {}
TRAINING_FIELDS = ("history_start", "history_end", "sku_count", "row_count", "available_history_days", "best_model", "trained_models")


def epoch(text) -> float | None:
    """Đổi chuỗi thời gian ISO (có múi giờ) thành số giây; trả None nếu không đọc được."""
    try:
        return datetime.fromisoformat(str(text)).timestamp()
    except ValueError:
        return None


def run_started_at(run_id: str) -> float:
    """Thời điểm bắt đầu (giây) của một run MLflow."""
    if run_id not in RUN_STARTS:
        RUN_STARTS[run_id] = mlflow_api("GET", "runs/get", run_id=run_id)["run"]["info"]["start_time"] / 1000
    return RUN_STARTS[run_id]


def serving_training(manifest: dict, job_list: list[dict] | None = None) -> dict:
    """Lượt huấn luyện đã tạo ra mô hình đang phục vụ: học dữ liệu từ ngày nào đến ngày nào, bao nhiêu SKU.

    Tệp data/training_status.json (cũng là nguồn của /training/status và của biểu đồ trên Grafana) chỉ được ghi
    khi huấn luyện bằng dòng lệnh. Lượt huấn luyện từ cổng chạy trong thư mục tạm nên không ghi vào tệp đó. Vì vậy
    hàm này tìm lượt có khoảng thời gian chạy chứa thời điểm bắt đầu của run trong manifest: trước hết trong các
    tác vụ của cổng, sau đó đến lượt dòng lệnh trong tệp trên. `cli` luôn mô tả lượt dòng lệnh, để trang ghi rõ
    khi lượt đó không phải lượt của mô hình đang phục vụ.
    """
    cli = read_json(DATA / "training_status.json", {}) or {}
    run_id = manifest.get("run_id")
    result = {"run_id": run_id, "source": "unknown",
              "cli": {"status": cli.get("status"), "finished_at": epoch(cli.get("completed_at")),
                      **{k: cli.get(k) for k in TRAINING_FIELDS}} if cli else None}
    if not run_id:
        return result
    try:
        started = run_started_at(run_id)
    except (RuntimeError, requests.RequestException, KeyError, TypeError):
        return result
    result["run_started_at"] = started
    if job_list is None:
        from portal.jobs import jobs as store
        job_list = store.list(limit=500)
    for job in job_list:
        if (job.get("kind") == "train" and job.get("status") == "succeeded" and job.get("finished_at")
                and job["started_at"] <= started <= job["finished_at"]):
            found = job.get("result") or {}
            return {**result, "source": "portal", "job_id": job["id"], "started_at": job["started_at"],
                    "finished_at": job["finished_at"], **{k: found.get(k) for k in TRAINING_FIELDS}}
    begin, end = epoch(cli.get("checked_at")), epoch(cli.get("completed_at"))
    if begin and end and begin <= started <= end:
        return {**result, "source": "cli", "started_at": begin, "finished_at": end, **{k: cli.get(k) for k in TRAINING_FIELDS}}
    return result


def drift_summary() -> dict | None:
    """Kết quả kiểm tra drift gần nhất (data/monitoring_reports/drift_summary.json), kèm cờ biết rõ nguồn dữ liệu hay không."""
    summary = read_json(DATA / "monitoring_reports/drift_summary.json")
    if not summary:
        return None
    summary["provenance_known"] = summary.get("data_source") == "feature_store" and bool(summary.get("data_origin"))
    summary["daily"] = drift_daily(summary.get("reference_window"), summary.get("current_window"))
    return summary


def drift_daily(reference: list | None, current: list | None) -> list[dict]:
    """Số đơn và số sản phẩm bán theo ngày trong hai cửa sổ drift đã so (theo kho hiện tại).

    Đặc trưng trung bình trượt rất nhạy với vài ngày đột biến: một đợt thử tải hay khuyến mãi lớn nằm trong cửa sổ
    tham chiếu cũng đủ làm kết quả báo drift. Ngày có số đơn từ 2 lần trung vị cửa sổ tham chiếu trở lên được đánh
    dấu `spike` để người đọc thấy nguyên nhân trước khi quyết định huấn luyện lại.
    """
    from datetime import date
    from statistics import median
    from portal import reporting
    try:
        start, cut, end = date.fromisoformat(reference[0]), date.fromisoformat(current[0]), date.fromisoformat(current[1])
    except (TypeError, ValueError, IndexError):
        return []
    found = reporting.rows("""SELECT d.full_date AS day, COUNT(DISTINCT (f.platform_key, f.order_id)) AS orders,
            SUM(f.net_quantity) AS units FROM mart.fact_sales_line f JOIN mart.dim_date d ON d.date_key = f.order_date_key
        WHERE d.full_date BETWEEN :start AND :end GROUP BY 1 ORDER BY 1""", start=start, end=end)
    before = [r["orders"] for r in found if date.fromisoformat(str(r["day"])[:10]) < cut]
    typical = median(before) if before else None
    return [{**r, "window": "reference" if date.fromisoformat(str(r["day"])[:10]) < cut else "current",
             "spike": bool(typical) and r["orders"] >= 2 * typical} for r in found]


def audit(limit: int = 30) -> list[dict]:
    """Nhật ký triển khai/khôi phục mô hình gần nhất (data/portal/model_audit.jsonl)."""
    try:
        lines = AUDIT.read_text(encoding="utf-8").splitlines()
    except OSError:
        return []
    return [json.loads(line) for line in reversed(lines[-limit:]) if line.strip()]


def record(entry: dict) -> dict:
    """Thêm một dòng vào nhật ký triển khai mô hình."""
    AUDIT.parent.mkdir(parents=True, exist_ok=True)
    entry = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **entry}
    with open(AUDIT, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry, ensure_ascii=False, default=str) + "\n")
    return entry


# ───────────────────────── Cổng chất lượng ─────────────────────────

def artifact_names(run_id: str) -> set[str]:
    """Tên các tệp trong thư mục model/ của run (để kiểm tra run có đủ tệp mô hình)."""
    files = mlflow_api("GET", "artifacts/list", run_id=run_id, path="model").get("files", [])
    return {f["path"].rsplit("/", 1)[-1] for f in files if not f.get("is_dir")}


def assess(run: dict, group: dict | None, names: set[str], manifest: dict) -> dict:
    """Điều kiện toàn vẹn phải đạt hết; điều kiện chất lượng có thể bỏ qua nếu người vận hành ghi lý do."""
    best = next((r for r in group["runs"] if r["run_id"] == group["best_run_id"]), None) if group else None
    model_file = f"{str(run['algorithm']).lower()}_model.joblib"
    expected_origin = manifest.get("data_origin")
    checks = [
        {"id": "protocol", "blocking": True, "label": "Cùng giao thức đánh giá (đệ quy nhiều ngày, WAPE gộp)",
         "ok": run["protocol"] == PROTOCOL and run["strategy"] == STRATEGY},
        {"id": "origin", "blocking": True, "label": "Học trên dữ liệu đã xác nhận, cùng nguồn với mô hình đang phục vụ",
         "ok": bool(run["data_origin"]) and run["data_origin"] not in BLOCKED_ORIGINS and run["data_origin"] == (expected_origin or run["data_origin"])},
        {"id": "artifact", "blocking": True, "label": "Có đủ tệp mô hình và đặc tả đặc trưng", "ok": {model_file, "feature_spec.json"} <= names},
        {"id": "metric", "blocking": True, "label": "WAPE tính được", "ok": usable(run["wape"])},
        {"id": "folds", "blocking": False, "label": "Cả 3 fold đều có lượng bán để chấm điểm", "ok": run["undefined_folds"] == 0},
        {"id": "best", "blocking": False, "label": "WAPE thấp nhất trong lượt huấn luyện (đã gồm baseline Naive)",
         "ok": bool(best) and best["run_id"] == run["run_id"],
         "detail": None if not best or best["run_id"] == run["run_id"] else f"{NAMES.get(best['algorithm'], best['algorithm'])} tốt hơn: {best['wape']:.2f}%".replace(".", ",")},
    ]
    return {"checks": checks, "model_file": model_file, "allowed": all(c["ok"] for c in checks if c["blocking"]),
            "passed": all(c["ok"] for c in checks)}


def find_target(run_id: str | None, version: str | None) -> tuple[dict, dict | None, str | None]:
    """Tìm run cần triển khai, theo mã run hoặc theo số phiên bản trong Registry."""
    if version:
        match = next((v for v in versions() if str(v["version"]) == str(version)), None)
        if not match:
            raise LookupError("Không tìm thấy phiên bản này trong Registry.")
        run_id = match["run_id"]
    for group in training_groups():
        for run in group["runs"]:
            if run["run_id"] == run_id:
                return run, group, version
    if not run_id:
        raise LookupError("Hãy chọn một lượt huấn luyện hoặc một phiên bản.")
    raw = mlflow_api("GET", "runs/get", run_id=run_id)["run"]
    return parse_run(raw, raw["info"].get("experiment_id", "")), None, version


def check_target(run_id: str | None = None, version: str | None = None) -> dict:
    """Chạy cổng chất lượng cho run/phiên bản được chọn và so với mô hình đang phục vụ; chỉ đọc, không triển khai."""
    run, group, version = find_target(run_id, version)
    manifest = read_json(MANIFEST, {}) or {}
    result = assess(run, group, artifact_names(run["run_id"]), manifest)
    # WAPE của hai lượt huấn luyện đo trên khoảng ngày khác nhau nên không so trực tiếp được; mốc công bằng là
    # cùng thuật toán với mô hình đang phục vụ, học và chấm trong chính lượt này.
    peer = next((r for r in group["runs"] if r["algorithm"] == manifest.get("champion_algorithm") and r["run_id"] != run["run_id"]), None) if group else None
    return {**result, "run": run, "version": version, "peer": peer and {"algorithm": peer["algorithm"], "wape": peer["wape"]}, "current": {k: manifest.get(k) for k in ("version", "champion_algorithm", "metrics")}}


# ───────────────────────── Triển khai ─────────────────────────

def registry_client():
    """Tạo MlflowClient để ghi vào Registry (giới hạn số lần thử lại để không treo lâu)."""
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "2")
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "15")
    from mlflow.tracking import MlflowClient
    return MlflowClient(tracking_uri=MLFLOW_URL)


def read_run_spec(run_id: str) -> dict:
    """Đọc feature_spec đi kèm run; là nguồn để ghi đúng số đặc trưng và nguồn dữ liệu vào manifest."""
    import tempfile
    import mlflow
    with tempfile.TemporaryDirectory() as folder:
        path = mlflow.artifacts.download_artifacts(artifact_uri=f"runs:/{run_id}/model/feature_spec.json",
                                                   tracking_uri=MLFLOW_URL, dst_path=folder)
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)


def reload_serving() -> dict:
    """Yêu cầu API dự báo nạp lại mô hình theo manifest mới."""
    token = os.getenv("MODEL_RELOAD_TOKEN")
    return serving("/model/reload", body={}, headers={"X-Reload-Token": token} if token else None, timeout=90)


def register(client, run: dict) -> str:
    """Đăng ký run thành một phiên bản mới trong Registry và chờ tối đa 60 giây đến khi sẵn sàng; trả số phiên bản."""
    created = client.create_model_version(
        name=MODEL_NAME, source=f"runs:/{run['run_id']}/model", run_id=run["run_id"],
        description=f"Đăng ký từ cổng điều hành: {run['algorithm']}, CV WAPE = {run['wape']}%.",
        tags={"framework": str(run["algorithm"]), "wape": str(run["wape"]), "data_origin": str(run["data_origin"])})
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        status = str(client.get_model_version(MODEL_NAME, created.version).status).upper()
        if status.endswith("READY"):
            return str(created.version)
        if status.endswith("FAILED"):
            raise RuntimeError("MLflow không đăng ký được phiên bản")
        time.sleep(1)
    raise TimeoutError("MLflow chưa đăng ký xong sau 60 giây")


def deploy(run_id: str | None = None, version: str | None = None, confirm: str = "", reason: str = "",
           client=None, spec_reader=read_run_spec, reloader=reload_serving) -> dict:
    """Đưa một run hoặc một phiên bản vào phục vụ; trả về bản ghi kiểm toán, ném lỗi nếu bị chặn từ đầu."""
    if confirm.strip().upper() != "TRIỂN KHAI":
        raise ValueError("Gõ đúng cụm “TRIỂN KHAI” để xác nhận.")
    if not LOCK.acquire(blocking=False):
        raise ValueError("Đang có một lượt triển khai khác.")
    try:
        checked = check_target(run_id, version)
        run, reason = checked["run"], reason.strip()
        previous_bytes = MANIFEST.read_bytes() if MANIFEST.exists() else None
        previous = json.loads(previous_bytes) if previous_bytes else {}
        if version and str(previous.get("version")) == str(version):
            raise ValueError(f"Phiên bản {version} đang phục vụ rồi.")
        if not checked["allowed"]:
            failed = "; ".join(c["label"] for c in checked["checks"] if c["blocking"] and not c["ok"])
            raise ValueError(f"Không thể triển khai: chưa đạt điều kiện bắt buộc ({failed}).")
        if not checked["passed"] and len(reason) < 10:
            raise ValueError("Mô hình này chưa đạt cổng chất lượng. Muốn vẫn triển khai, hãy ghi lý do (ít nhất 10 ký tự).")
        entry = {"action": "rollback" if version else "deploy", "from_version": previous.get("version"), "run_id": run["run_id"],
                 "algorithm": run["algorithm"], "wape": run["wape"], "gate_passed": checked["passed"], "reason": reason or None}
        stage, new_version = previous.get("stage") or "Staging", version
        try:
            client = client or registry_client()
            spec = spec_reader(run["run_id"])
            if spec.get("data_source") != "warehouse" or spec.get("data_origin") != run["data_origin"]:
                raise RuntimeError("đặc tả đặc trưng không khớp nguồn dữ liệu của run")
            new_version = str(version or register(client, run))
            write_json(MANIFEST, build_manifest(run, checked["model_file"], new_version, stage, spec, previous))
            answer = reloader()
            data = answer.get("data") or {}
            if not (answer["ok"] and data.get("model_ready") and str(data.get("version")) == new_version):
                raise RuntimeError(f"API không xác nhận đã nạp phiên bản {new_version}: {data.get('detail') or data}")
            client.transition_model_version_stage(name=MODEL_NAME, version=new_version, stage=stage, archive_existing_versions=True)
        except Exception as exc:
            restore(previous_bytes)
            back = reloader()
            return record({**entry, "to_version": new_version, "status": "failed", "error": f"{type(exc).__name__}: {exc}",
                           "restored": bool(back["ok"])})
        return record({**entry, "to_version": new_version, "status": "succeeded"})
    finally:
        LOCK.release()


def build_manifest(run: dict, model_file: str, version: str, stage: str, spec: dict, previous: dict) -> dict:
    """Dựng nội dung data/model_manifest.json cho phiên bản sắp phục vụ (giữ vài thông số từ manifest cũ)."""
    metrics = {name: float(run[key]) for name, key in (("cv_wape", "wape"), ("cv_mae", "mae"), ("cv_rmse", "rmse")) if usable(run[key])}
    return {"model_registry_name": MODEL_NAME, "version": version, "stage": stage, "champion_algorithm": run["algorithm"],
            "metrics": metrics, "run_id": run["run_id"], "model_file": model_file, "target_variable": "daily_demand_t_plus_1",
            "registered_at": datetime.now(timezone.utc).isoformat(), "input_feature_count": len(spec.get("feature_columns") or []),
            "lead_time_days": previous.get("lead_time_days", 3), "service_level": previous.get("service_level", 0.95),
            "status": "READY_FOR_SERVING", "data_origin": run["data_origin"],
            "source_datasets": sorted(set(spec.get("source_datasets") or [])), "evaluation_protocol": run["protocol"],
            "deployed_by": "portal", "previous_version": previous.get("version")}


def restore(previous_bytes: bytes | None):
    """Khôi phục manifest cũ khi triển khai thất bại (ghi tệp tạm rồi thay thế để không để lại tệp dở)."""
    if previous_bytes is None:
        MANIFEST.unlink(missing_ok=True)
        return
    temporary = MANIFEST.with_name(MANIFEST.name + ".rollback.tmp")
    temporary.write_bytes(previous_bytes)
    os.replace(temporary, MANIFEST)
