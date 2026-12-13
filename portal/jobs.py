"""Tác vụ dài (huấn luyện thử, kiểm tra drift) chạy trong vùng làm việc tách biệt.

Mã huấn luyện ghi feature store, feature_spec và training_status vào thư mục data/ của chính nó. Chạy trên một
bản sao mã ở thư mục tạm nên các tệp mà mô hình đang phục vụ phụ thuộc không bị ghi đè; kết quả cần giữ nằm ở
MLflow và tệp nhật ký của tác vụ.
"""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from portal.settings import DATA, EXPERIMENT_PORTAL, ROOT, STORE, read_json, write_json

FOLDER = STORE / "jobs"
CODE = ("ml", "serving", "warehouse", "monitoring", "data_simulator")
ALGORITHMS = ("naive", "seasonal_naive", "moving_average", "ridge", "lightgbm")
REPORTS = DATA / "monitoring_reports"
JOB_ID = re.compile(r"(train|drift)-\d{14}")


def make_workspace() -> Path:
    """Chép mã cần thiết sang một thư mục tạm, để tác vụ ghi kết quả vào đó thay vì thư mục data/ thật."""
    workspace = Path(tempfile.mkdtemp(prefix="portal-job-"))
    for name in CODE:
        shutil.copytree(ROOT / name, workspace / name, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    (workspace / "data").mkdir()
    return workspace


def job_environment(workspace: Path) -> dict:
    """Biến môi trường cho tác vụ: chạy mã trong thư mục tạm, không gửi thông báo webhook."""
    env = dict(os.environ)
    env.update(PYTHONPATH=str(workspace), PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8",
               TRAINING_STATUS_PATH=str(workspace / "data/training_status.json"))
    env.pop("TRAINING_ALERT_WEBHOOK_URL", None)
    return env


def steps_for(kind: str, options: dict) -> list[list[str]]:
    """Các lệnh sẽ chạy: drift = dựng feature store rồi kiểm tra drift; train = huấn luyện các thuật toán đã chọn."""
    features = ["ml/features/feature_pipeline.py", "--data-origin", "warehouse_live", "--output", "data/features_daily.parquet"]
    if kind == "drift":
        return [features, ["monitoring/evidently/drift_detector.py", "--features-path", "data/features_daily.parquet"]]
    return [["ml/training/train_baseline.py", "--experiment-name", EXPERIMENT_PORTAL, "--data-origin", "warehouse_live",
             "--models", *options["models"]]]


class Jobs:
    """Quản lý tác vụ dài của cổng (huấn luyện thử, kiểm tra drift): mỗi lúc chỉ chạy một tác vụ, ghi trạng thái và nhật ký ra data/portal/jobs/."""
    def __init__(self):
        self.lock = threading.RLock()
        self.process: subprocess.Popen | None = None
        self.current: dict | None = None
        for path in FOLDER.glob("*.json") if FOLDER.is_dir() else []:
            job = read_json(path)
            if job and job.get("status") == "running":
                job.update(status="interrupted", finished_at=time.time(), message="Cổng điều hành khởi động lại khi tác vụ đang chạy.")
                write_json(path, job)

    def start(self, kind: str, options: dict) -> dict:
        """Bắt đầu một tác vụ mới chạy nền; báo lỗi nếu đang có tác vụ khác chạy hoặc tham số không hợp lệ."""
        if kind == "train":
            chosen = options.get("models") or list(ALGORITHMS)
            if not isinstance(chosen, list) or not chosen or set(chosen) - set(ALGORITHMS):
                raise ValueError("Danh sách mô hình không hợp lệ.")
            # Luôn có Naive trong cùng lượt: mô hình mới chỉ có nghĩa khi so với baseline trên cùng dữ liệu.
            options = {"models": [m for m in ALGORITHMS if m in {*chosen, "naive"}]}
        elif kind == "drift":
            options = {"publish": bool(options.get("publish", True))}
        else:
            raise ValueError("Loại tác vụ không hợp lệ.")
        with self.lock:
            if self.current:
                raise ValueError("Đang có tác vụ chạy. Đợi xong hoặc dừng tác vụ đó trước.")
            job = {"id": f"{kind}-{datetime.now(timezone.utc):%Y%m%d%H%M%S}", "kind": kind, "options": options,
                   "status": "running", "started_at": time.time(), "finished_at": None, "message": "Đang chuẩn bị"}
            self.current = job
            self._save(job)
            threading.Thread(target=self._run, args=(job,), daemon=True, name=job["id"]).start()
            return dict(job)

    def _save(self, job: dict):
        write_json(FOLDER / (job["id"] + ".json"), job)

    def _run(self, job: dict):
        workspace = None
        log_path = FOLDER / (job["id"] + ".log")
        try:
            workspace = make_workspace()
            job["message"] = "Đang đọc dữ liệu đã xác nhận và chạy"
            self._save(job)
            with open(log_path, "w", encoding="utf-8") as log:
                for command in steps_for(job["kind"], job["options"]):
                    with self.lock:
                        if job["status"] != "running":
                            return
                        self.process = subprocess.Popen([sys.executable, *command], cwd=workspace, stdout=log,
                                                        stderr=subprocess.STDOUT, env=job_environment(workspace))
                    code = self.process.wait()
                    if job["status"] == "cancelled":
                        return
                    if code != 0:
                        status = read_json(workspace / "data/training_status.json", {}) or {}
                        job.update(status="failed", message=status.get("action") if code == 2 and status.get("action")
                                   else f"Tác vụ dừng với mã {code}. Xem nhật ký để biết bước bị lỗi.")
                        return
            if job["kind"] == "drift":
                self._finish_drift(job, workspace)
            else:
                status = read_json(workspace / "data/training_status.json", {}) or {}
                job["result"] = {k: status.get(k) for k in ("best_model", "trained_models", "row_count", "sku_count",
                                                            "history_start", "history_end", "available_history_days")}
                job["message"] = f"Huấn luyện xong. Tốt nhất trong lượt: {status.get('best_model', 'không rõ')}"
            job["status"] = "succeeded"
        except Exception as exc:
            job.update(status="failed", message=f"Không chạy được tác vụ ({type(exc).__name__}: {exc})")
        finally:
            job["finished_at"] = time.time()
            self._save(job)
            if workspace:
                shutil.rmtree(workspace, ignore_errors=True)
            with self.lock:
                self.process, self.current = None, None

    @staticmethod
    def _finish_drift(job: dict, workspace: Path):
        produced = workspace / "data/monitoring_reports"
        summary = read_json(produced / "drift_summary.json")
        if not summary:
            raise RuntimeError("không có kết quả drift")
        job["result"] = {k: summary.get(k) for k in ("drift_share", "dataset_drift_detected", "target_drift_detected",
                                                     "number_of_features", "number_of_drifted_features")}
        job["message"] = (f"{summary.get('number_of_drifted_features')}/{summary.get('number_of_features')} đặc trưng thay đổi phân phối")
        if not job["options"]["publish"]:
            job["summary"] = summary
            return
        # Giữ bản cũ để đối chiếu, rồi mới thay tệp mà API đọc để đưa lên Prometheus.
        REPORTS.mkdir(parents=True, exist_ok=True)
        old = REPORTS / "drift_summary.json"
        if old.exists():
            history = REPORTS / "history"
            history.mkdir(exist_ok=True)
            shutil.copy2(old, history / f"drift_summary-before-{job['id']}.json")
        write_json(old, summary)
        if (produced / "data_drift_report.html").exists():
            shutil.copy2(produced / "data_drift_report.html", REPORTS / "data_drift_report.html")

    def cancel(self) -> dict:
        """Dừng tác vụ đang chạy."""
        with self.lock:
            if not self.current:
                raise ValueError("Không có tác vụ nào đang chạy.")
            job = self.current
            job.update(status="cancelled", message="Đã dừng theo yêu cầu")
            if self.process and self.process.poll() is None:
                self.process.terminate()
            return dict(job)

    def list(self, limit: int = 15) -> list[dict]:
        """Các tác vụ gần nhất, mới nhất trước."""
        if not FOLDER.is_dir():
            return []
        found = [j for j in (read_json(p) for p in FOLDER.glob("*.json")) if j]
        return sorted(found, key=lambda j: j["started_at"], reverse=True)[:limit]

    def log(self, job_id: str, tail: int = 200) -> dict:
        """Thông tin và `tail` dòng nhật ký cuối của một tác vụ."""
        if not JOB_ID.fullmatch(job_id):
            raise ValueError("Mã tác vụ không hợp lệ.")
        job = read_json(FOLDER / (job_id + ".json"))
        if not job:
            raise LookupError("Không tìm thấy tác vụ này.")
        try:
            lines = (FOLDER / (job_id + ".log")).read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            lines = []
        return {"job": job, "lines": lines[-tail:]}


jobs = Jobs()
