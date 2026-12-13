"""Cổng điều hành: nạp dữ liệu, cổng chất lượng mô hình, khôi phục khi lỗi và chặn truy cập trái phép.

Không cần Docker: Kafka, MLflow, PostgreSQL được thay bằng đối tượng giả.
"""
import csv
import io
import json
import re
from datetime import date, timedelta
from types import SimpleNamespace

import pytest

pytest.importorskip("requests")
pytest.importorskip("openpyxl")
pytest.importorskip("multipart")

from fastapi.testclient import TestClient

from portal import app as web
from portal import connectors, flow, ingest, insights, jobs, models, monitoring, reporting

SHOPEE = {"order_sn": "A1", "item_sku": "SKU-1", "quantity": "2", "order_status": "SHIPPED", "create_time": "2026-12-01 08:00:00",
          "original_price": "150000", "total_order_value": "300000", "buyer_total_amount": "285000", "phone": "0900000000"}


@pytest.fixture
def empty_warehouse(monkeypatch):
    """Kho trống: chưa có mã đơn nào nên không có xung đột và không có dòng cập nhật."""
    import pandas as pd
    from warehouse.etl import identity
    monkeypatch.setattr(identity, "stored_create_times", lambda keys, engine=None: pd.DataFrame(columns=[*identity.KEYS, "stored_create_time"]))
    monkeypatch.setattr(reporting, "engine", lambda: None)
    monkeypatch.setattr(reporting, "rows", lambda sql, **p: [])


# ───────── Đọc tệp và ghép cột ─────────

@pytest.mark.parametrize("raw,expected", [
    ("1.250.000", 1250000), ("1,250,000.5", 1250000.5), ("150.000 ₫", 150000), ("350000.0", 350000), ("2,5", 2.5), ("-1", -1),
    ("abc", "abc"), ("1.2.3", "1.2.3"), ("", ""), (7, 7)])
def test_number_keeps_malformed_text_for_the_validator(raw, expected):
    assert ingest.number(raw) == expected


@pytest.mark.parametrize("raw,vn,expected", [
    ("2026-12-01 08:00:00", True, "2026-12-01T08:00:00+07:00"), ("2026-12-01 08:00:00", False, "2026-12-01T08:00:00+00:00"),
    ("31/12/2026 8:05", True, "2026-12-31T08:05:00+07:00"), ("2026-12-01T01:00:00Z", True, "2026-12-01T01:00:00+00:00"), ("hôm qua", True, "hôm qua")])
def test_timestamp_uses_the_timezone_the_user_chose(raw, vn, expected):
    assert ingest.timestamp(raw, vn) == expected


def test_parse_file_formats_and_errors():
    assert ingest.parse_file("a.csv", "﻿sku;stock_on_hand\nA;3\n".encode("utf-8")) == [{"sku": "A", "stock_on_hand": "3"}]
    assert ingest.parse_file("a.json", json.dumps({"data": {"orders": [SHOPEE]}}).encode()) == [SHOPEE]
    from openpyxl import Workbook
    book, buffer = Workbook(), io.BytesIO()
    book.active.append(["Báo cáo tồn"])
    book.active.append(["sku", "stock_on_hand"])
    book.active.append(["A", 3])
    book.save(buffer)
    assert ingest.parse_file("a.xlsx", buffer.getvalue()) == [{"sku": "A", "stock_on_hand": 3}]
    for name, payload in (("a.pdf", b"x"), ("a.json", b"{"), ("a.csv", b""), ("a.xlsx", b"khong phai excel"), ("a.csv", b"sku\n")):
        with pytest.raises(ValueError):
            ingest.parse_file(name, payload)


def test_vietnamese_headers_are_suggested_but_unknown_structure_is_not_guessed():
    columns = ["Mã đơn hàng", "Ngày đặt hàng", "Trạng Thái Đơn Hàng", "SKU phân loại hàng", "Số lượng", "Giá gốc", "Tổng giá bán", "Tổng số tiền người mua thanh toán"]
    assert ingest.detect_kind(columns) is None
    mapping = ingest.suggest_mapping("shopee", columns)
    assert set(ingest.FIELDS["shopee"]["required"]) <= set(mapping)
    assert mapping["order_sn"] == "Mã đơn hàng"
    assert ingest.detect_kind(["order_sn"]) == "shopee" and ingest.detect_kind(["seller_sku"]) == "tiktok"


def test_events_never_carry_personal_columns():
    mapping = {**{f: f for f in ingest.FIELDS["shopee"]["required"]}, "phone": "phone"}
    event = ingest.to_events("shopee", [{**SHOPEE, "order_status": "Đang giao"}], mapping, "UPL1")[0]
    assert "0900000000" not in json.dumps(event)
    assert event["order_status"] == "SHIPPED" and event["quantity"] == 2 and event["_platform"] == "shopee"


def test_dry_run_matches_the_real_etl_rules(empty_warehouse):
    mapping = {f: f for f in ingest.FIELDS["shopee"]["required"]}
    other_order = {**SHOPEE, "create_time": "2026-12-02 09:00:00"}
    records = [SHOPEE, SHOPEE, {**SHOPEE, "order_sn": "A2", "quantity": "-1"}, {**SHOPEE, "order_sn": "A3", "quantity": "hai"}, other_order]
    result = ingest.dry_run("shopee", ingest.to_events("shopee", records, mapping, "CHECK"))
    assert (result["total"], result["valid"], result["duplicates"], result["rejected"]) == (5, 1, 1, 3)
    assert result["valid"] + result["duplicates"] + result["rejected"] == result["total"]
    assert {r["code"] for r in result["reasons"]} >= {"NON_POSITIVE_QUANTITY", "CONTRACT_INVALID_TYPE_QUANTITY", "ORDER_IDENTITY_CONFLICT"}


def test_batch_records_only_what_kafka_acknowledged(tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, "BATCHES", tmp_path)

    class Producer:
        sent = []

        def send(self, topic, key, value):
            self.sent.append((topic, key))
            number = len(self.sent)

            def get(timeout):
                if number == 3:
                    raise TimeoutError("broker im lặng")
                return SimpleNamespace(partition=0, offset=100 + number)
            return SimpleNamespace(get=get)

        def flush(self, timeout): pass
        def close(self, timeout): pass

    events = [{"order_sn": f"A{i}", "_platform": "shopee"} for i in range(4)]
    batch = {"id": "UPL202612010000000A1B", "kind": "shopee", "created_at": 1, "total": 4, "acked": 0, "offsets": {}, "keys": []}
    result = ingest.Batches().send(batch, events, producer=Producer())
    assert (result["status"], result["acked"], result["offsets"]) == ("error", 2, {"0": 102})
    assert "2/4" in result["error"]
    assert Producer.sent[0] == (ingest.TOPIC_ORDERS, b"A0")


# ───────── Kết nối API ─────────

def test_connector_rejects_unsafe_configuration():
    good = {"url": "https://api.example.com/orders", "kind": "shopee", "interval": 60}
    assert connectors.validate(good)["name"] == "api.example.com"
    for change in ({"url": "file:///etc/passwd"}, {"url": "https://user:pass@example.com"}, {"kind": "khac"}, {"interval": 1},
                   {"auth_header": "X: 1"}, {"auth_value": "a\r\nHost: b"}):
        with pytest.raises(ValueError):
            connectors.validate({**good, **change})


def test_connector_sends_only_new_or_changed_records_and_hides_secret(tmp_path, monkeypatch):
    monkeypatch.setattr(connectors, "CONFIG", tmp_path / "c.json")
    sent, page = [], [dict(SHOPEE)]
    monkeypatch.setattr(connectors, "fetch", lambda config: page)
    monkeypatch.setattr(ingest.batches, "publish", lambda kind, events, *a, **k: sent.append(len(events)))
    store = connectors.Connectors()
    shown = store.create({"url": "https://api.example.com", "kind": "shopee", "interval": 60, "auth_header": "X-Key", "auth_value": "bi-mat"})
    assert "bi-mat" not in json.dumps(shown) and shown["has_auth"]
    item = store.items[shown["id"]]
    store.run_once(item)
    store.run_once(item)
    page[0]["order_status"] = "COMPLETED"
    store.run_once(item)
    assert sent == [1, 1]
    assert connectors.Connectors().items[shown["id"]]["enabled"] is False


# ───────── Mô hình ─────────

def run(algorithm, wape, at=0, **extra):
    return {"run_id": f"{algorithm}-{at}", "experiment": "e", "started_at": at, "algorithm": algorithm, "wape": wape, "mae": 1.0, "rmse": 2.0,
            "bias": 0.0, "protocol": models.PROTOCOL, "strategy": models.STRATEGY, "data_origin": "warehouse_live", "undefined_folds": 0.0, **extra}


def test_runs_are_grouped_per_training_even_when_back_to_back():
    groups = models.group_runs([run("naive", 60, 0), run("ridge", 80, 30), run("naive", 58, 60), run("ridge", None, 90)])
    assert [(len(g["runs"]), g["best_run_id"]) for g in groups] == [(2, "naive-60"), (2, "naive-0")]


def gate(candidate, others=(), names=None):
    group = models.group_runs([candidate, *others])[0]
    names = names if names is not None else {f"{candidate['algorithm']}_model.joblib", "feature_spec.json"}
    return models.assess(candidate, group, names, {"data_origin": "warehouse_live"})


def test_quality_gate():
    assert gate(run("ridge", 50), [run("naive", 60, 1)])["passed"]
    worse = gate(run("ridge", 70), [run("naive", 60, 1)])
    assert worse["allowed"] and not worse["passed"]
    assert not gate(run("ridge", 50, undefined_folds=1.0))["passed"]
    assert not gate(run("ridge", 50), names={"ridge_model.joblib"})["allowed"]
    assert not gate(run("ridge", 50, protocol="cu"))["allowed"]
    assert not gate(run("ridge", 50, data_origin="unverified_warehouse"))["allowed"]


@pytest.fixture
def deployment(tmp_path, monkeypatch):
    manifest = tmp_path / "model_manifest.json"
    manifest.write_text(json.dumps({"version": "4", "stage": "Staging", "champion_algorithm": "naive", "data_origin": "warehouse_live"}), encoding="utf-8")
    monkeypatch.setattr(models, "MANIFEST", manifest)
    monkeypatch.setattr(models, "AUDIT", tmp_path / "audit.jsonl")
    candidate = run("ridge", 50)
    state = SimpleNamespace(manifest=manifest, original=manifest.read_bytes(), candidate=candidate, others=[run("naive", 60, 1)], stages=[], reloads=[])
    monkeypatch.setattr(models, "check_target", lambda run_id, version: {**gate(state.candidate, state.others), "run": state.candidate, "version": version})

    class Client:
        def create_model_version(self, **k): return SimpleNamespace(version="5")
        def get_model_version(self, name, version): return SimpleNamespace(status="READY")
        def transition_model_version_stage(self, **k): state.stages.append(k["version"])

    def reloader(loaded=None):
        version = json.loads(manifest.read_text(encoding="utf-8"))["version"]
        state.reloads.append(version)
        ok = state.serving_ok or version == "4"
        return {"ok": ok, "data": {"version": version, "model_ready": ok, "detail": None if ok else "không nạp được"}}

    state.serving_ok = True
    state.deploy = lambda **k: models.deploy(**{"run_id": "ridge-0", "confirm": "TRIỂN KHAI", "client": Client(), "reloader": reloader,
                                               "spec_reader": lambda r: {"data_source": "warehouse", "data_origin": "warehouse_live", "feature_columns": ["a", "b"]}, **k})
    return state


def test_deploy_switches_only_after_serving_confirms(deployment):
    result = deployment.deploy()
    written = json.loads(deployment.manifest.read_text(encoding="utf-8"))
    assert (result["status"], result["from_version"], result["to_version"]) == ("succeeded", "4", "5")
    assert written["version"] == "5" and written["model_file"] == "ridge_model.joblib" and written["input_feature_count"] == 2
    assert deployment.stages == ["5"] and models.audit()[0]["to_version"] == "5"


def test_failed_reload_restores_the_previous_model_exactly(deployment):
    deployment.serving_ok = False
    result = deployment.deploy()
    assert result["status"] == "failed" and result["restored"]
    assert deployment.manifest.read_bytes() == deployment.original
    assert deployment.reloads == ["5", "4"] and deployment.stages == []


def test_deploy_is_blocked_without_confirmation_reason_or_integrity(deployment):
    with pytest.raises(ValueError, match="TRIỂN KHAI"):
        deployment.deploy(confirm="ok")
    with pytest.raises(ValueError, match="đang phục vụ"):
        deployment.deploy(version="4")
    deployment.others = [run("naive", 40, 1)]
    with pytest.raises(ValueError, match="lý do"):
        deployment.deploy()
    assert deployment.deploy(reason="Cần so sánh trong một ngày")["status"] == "succeeded"
    deployment.candidate = run("ridge", 50, protocol="cu")
    with pytest.raises(ValueError, match="bắt buộc"):
        deployment.deploy(reason="Lý do dài bao nhiêu cũng không qua được")


def test_training_runs_outside_live_data_and_always_includes_baseline(tmp_path, monkeypatch):
    workspace = jobs.make_workspace()
    try:
        assert (workspace / "ml/training/train_baseline.py").exists() and list((workspace / "data").iterdir()) == []
        assert jobs.job_environment(workspace)["TRAINING_STATUS_PATH"].startswith(str(workspace))
    finally:
        jobs.shutil.rmtree(workspace)
    runner = jobs.Jobs()
    monkeypatch.setattr(jobs, "FOLDER", tmp_path)
    monkeypatch.setattr(runner, "_run", lambda job: None)
    assert runner.start("train", {"models": ["ridge"]})["options"]["models"] == ["naive", "ridge"]
    with pytest.raises(ValueError, match="Đang có tác vụ"):
        runner.start("drift", {})
    runner.current = None
    with pytest.raises(ValueError):
        runner.start("train", {"models": ["ridge; rm -rf /"]})


# ───────── Web ─────────

@pytest.fixture
def client():
    return TestClient(web.app, base_url=f"http://localhost:{web.PORT}", raise_server_exceptions=False)


def test_state_changes_need_the_page_token_and_origin(client):
    token = {"X-Portal-Token": web.TOKEN}
    assert client.post("/api/simulator/stop", json={}).status_code == 403
    assert client.post("/api/simulator/stop", json={}, headers={**token, "Origin": "http://evil.test"}).status_code == 403
    assert client.post("/api/simulator/stop", json={}, headers=token).status_code == 200
    assert client.get("/api/session", headers={"Host": "evil.test"}).status_code == 403


def test_push_endpoint_needs_key_and_exact_field_names(client, tmp_path, monkeypatch):
    monkeypatch.setattr(connectors, "KEY_FILE", tmp_path / "key.json")
    sent = []
    monkeypatch.setattr(ingest.batches, "publish", lambda kind, events, *a, **k: sent.append(events) or {"id": "x"})
    assert client.post("/api/v1/ingest/shopee", json={"records": [SHOPEE]}).status_code == 401
    headers = {"X-API-Key": connectors.api_key()}
    assert client.post("/api/v1/ingest/khac", json={"records": [SHOPEE]}, headers=headers).status_code == 404
    assert client.post("/api/v1/ingest/shopee", json={"records": []}, headers=headers).status_code == 400
    assert client.post("/api/v1/ingest/shopee", json={"records": [{**SHOPEE, "ma_don": "B"}]}, headers=headers).status_code == 202
    assert sent[0][0]["order_sn"] == "A1" and "phone" not in sent[0][0] and "ma_don" not in sent[0][0]


def test_masked_order_ids_cannot_be_published(client, empty_warehouse):
    headers = {"X-Portal-Token": web.TOKEN}
    text = ",".join(ingest.FIELDS["shopee"]["required"]) + "\n" + "26012***,S,1,COMPLETED,2026-12-01 08:00:00,1,1,1\n"
    info = client.post("/api/ingest/preview", files={"file": ("a.csv", text)}, headers=headers).json()
    body = {"upload": info["upload"], "kind": "shopee", "mapping": info["kinds"]["shopee"]["mapping"]}
    assert client.post("/api/ingest/check", json=body, headers=headers).json()["masked_ids"] == 1
    refused = client.post("/api/ingest/publish", json=body, headers=headers)
    assert refused.status_code == 400 and "bị che" in refused.json()["error"]


def test_lake_preview_stays_inside_order_folders():
    for name in ("mlflow/1/model.joblib", "raw/orders/../../mlflow/x", "quarantine/inventory/x"):
        with pytest.raises(ValueError):
            flow.preview_object(name)
    assert not {"recipient_name", "phone", "full_address"} & set(flow.SAFE_COLUMNS)


def test_throughput_uses_offset_difference():
    points = flow.throughput([(t, 1000 + 3 * t, 0) for t in range(0, 61, 3)])
    assert points and all(p["rate"] == 3.0 for p in points)
    assert flow.throughput([(0, 1, 0)]) == []


def test_purchase_order_neutralizes_spreadsheet_formulas(client, monkeypatch):
    item = {"sku": "=1+1", "product_name": "@x", "abc_class": "A", "on_hand": 1, "reorder_point": 5.0, "recommended_order_qty": 4.0,
            "urgency": "Đặt ngay", "order_by_date": None, "price": 2.5, "reason": "thiếu"}
    monkeypatch.setattr(reporting, "replenishment", lambda: {"items": [item, {**item, "sku": "Z", "recommended_order_qty": 0}], "evaluated_on": "2026-12-12"})
    text = client.get("/api/business/order.csv").text
    assert "'=1+1" in text and "'@x" in text and "Z" not in text.splitlines()[-1]


def test_purchase_order_uses_the_quantities_the_manager_chose(client, monkeypatch):
    item = {"product_name": "Sản phẩm", "abc_class": "A", "on_hand": 1, "reorder_point": 5.0, "recommended_order_qty": 4.0, "urgency": "Đặt ngay",
            "order_by_date": None, "price": 2000.0, "reason": "thiếu"}
    monkeypatch.setattr(reporting, "replenishment", lambda: {"items": [{**item, "sku": s} for s in ("A:1", "B", "C")], "evaluated_on": "2026-12-13"})

    def order(*chosen):
        return client.get("/api/business/order.csv", params={"chon": list(chosen)})
    lines = list(csv.DictReader(io.StringIO(order("A:1:7", "C:2").text.lstrip("\ufeff"))))
    assert [(r["SKU"], r["Số lượng đề xuất"], r["Số lượng đặt"], r["Giá trị theo giá bán (VND)"]) for r in lines] == [
        ("A:1", "4", "7", "14000"), ("C", "4", "2", "4000")]
    for bad in ("B:0", "B:-3", "B:1.5", "B:", "B:1000001", "lạ:3"):
        assert order(bad).status_code == 400, bad
    assert order(*["B:1"] * 301).status_code == 400


# ───────── Nhận định ở trang Tổng quan ─────────

def total(orders=0, cancelled=0, revenue=0.0, active_days=0):
    return {"orders": orders, "cancelled": cancelled, "revenue": revenue, "active_days": active_days}


def test_revenue_drivers_add_up_to_the_exact_change():
    before, now = total(18195, 2420, 9.22e9), total(29105, 14997, 7.14e9)
    found = insights.drivers(now, before)
    effect = {d["key"]: d["effect"] for d in found}
    assert sum(effect.values()) == pytest.approx(7.14e9 - 9.22e9, abs=1)
    assert effect["orders"] > 0 > effect["kept"] and effect["value"] < 0
    assert sum(d["effect"] for d in insights.drivers(before, before)) == 0
    # Không có kỳ trước, hoặc mọi đơn đều hủy, thì không tách được chứ không báo lỗi.
    assert insights.drivers(now, total()) is None
    assert insights.drivers(total(5, 5, 0.0), before) is None


def sales(*cancelled, orders=100):
    return [{"day": date(2026, 11, 1) + timedelta(days=i), "orders": orders, "cancelled": c} for i, c in enumerate(cancelled)]


def test_cancel_peak_needs_a_real_concentration():
    peak = insights.cancel_peak(sales(5, 5, 90, 5, 5, 5))
    assert peak["days"] == [date(2026, 11, 3)] and peak["rate_without"] == pytest.approx(5)
    assert insights.cancel_peak(sales(*[10] * 12)) is None
    assert insights.cancel_peak(sales(90, 5)) is None, "kỳ quá ít ngày bán"
    assert insights.cancel_peak(sales(0, 0, 0, 0, 0)) is None and insights.cancel_peak([]) is None


def stock(**extra):
    return {"product_name": "Nồi chiên", "recommended_order_qty": 0, "urgency": "Chưa cần đặt", "on_hand": 10, "order_by_date": None,
            "inventory_age_days": 0, "days_of_cover": 20, "price": 1000.0, **extra}


def test_attention_puts_urgent_work_first_and_stays_silent_when_all_is_well():
    today, later = date(2026, 12, 13), date(2026, 12, 26)
    calm = total(100, 5, 1e6, 30)
    assert insights.attention(calm, calm, sales(5), 30, [stock()], later, today) == []
    items = [stock(recommended_order_qty=5, urgency="Đặt ngay", on_hand=0, order_by_date=today), stock(days_of_cover=200), stock(inventory_age_days=9)]
    found = insights.attention(total(100, 40, 1e6, 30), calm, sales(5, 5, 90, 5, 5, 5), 30, items, None, today)
    assert [i["level"] for i in found] == ["bad", "warn", "warn", "warn", "info"]
    assert "Nồi chiên, nên đặt trước 13/12" in found[0]["detail"] and "đã hết hàng" in found[0]["detail"]
    # Chưa có kỳ trước thì không được nói tỷ lệ hủy tăng.
    alone = insights.attention(total(100, 40, 1e6, 30), total(), sales(40), 30, [], later, today)
    assert alone == []


def test_movers_rank_by_money_and_merge_adds_both_periods():
    items = [{"sku": s, "nhom": g, "revenue": r, "before": b} for s, g, r, b in (("A", "x", 10.0, 4.0), ("B", "x", 1.0, 9.0), ("C", "y", 3.0, 3.0))]
    found = reporting.movers(items)
    assert [i["sku"] for i in found["up"]] == ["A"] and [i["sku"] for i in found["down"]] == ["B"]
    assert reporting.merge(items, "nhom") == [{"label": "x", "revenue": 11.0, "before": 13.0}, {"label": "y", "revenue": 3.0, "before": 3.0}]


def test_every_tool_on_the_flow_page_has_a_local_logo():
    """Cổng chạy không cần Internet nên logo phải nằm sẵn trong dự án, không trỏ ra ngoài."""
    page = (web.STATIC / "js" / "page-flow.js").read_text(encoding="utf-8")
    block = page[page.index("const TOOLS"):page.index("const logo")]
    files = re.findall(r"\['([a-z]+)', '", block)
    assert len(files) == 8
    for name in files:
        assert "<svg" in (web.STATIC / "logo" / f"{name}.svg").read_text(encoding="utf-8"), name


def test_service_status_survives_a_broken_badge_source(client, monkeypatch):
    def broken():
        raise RuntimeError("mất kết nối")
    monkeypatch.setattr(monitoring, "services", lambda: [])
    monkeypatch.setattr(reporting, "skus_to_order", broken)
    monkeypatch.setattr(monitoring, "firing", lambda: 2)
    answer = client.get("/api/services")
    assert answer.status_code == 200 and answer.json()["badges"] == {"nghiep-vu": None, "giam-sat": 2}


# ───────── Sản phẩm và dashboard ─────────

def test_product_detail_rejects_unknown_sku_and_bad_scope(client, monkeypatch):
    monkeypatch.setattr(reporting, "rows", lambda sql, **p: [])
    missing = client.get("/api/product", params={"sku": "không có/ở đây"})
    assert missing.status_code == 404 and "không có/ở đây" in missing.json()["error"]
    assert client.get("/api/product", params={"sku": "A", "days": 12}).status_code == 400
    assert client.get("/api/product", params={"sku": "A", "platform": "lazada"}).status_code == 400
    assert client.get("/api/product").status_code == 400


def test_every_grafana_panel_has_a_vietnamese_name():
    """Panel mới trong Grafana vẫn hiện trên cổng bằng tên gốc; test này nhắc bổ sung tên tiếng Việt."""
    panels = json.loads(monitoring.GRAFANA_DASHBOARD.read_text(encoding="utf-8"))["panels"]
    assert [p["title"] for p in panels if p["title"] not in monitoring.DISPLAY] == []


def test_dashboard_translates_names_but_keeps_queries(monkeypatch):
    asked = []

    def prometheus(path, **params):
        asked.append(params["query"])
        values = {"values": [[1, "2"], [2, "NaN"]]} if path == "query_range" else {"value": [1, "1"]}
        return {"result": [{"metric": {"level": "critical", "endpoint": "/ready"}, **values}]}

    monkeypatch.setattr(monitoring, "prometheus", prometheus)
    data = monitoring.dashboard("1h")
    panels = {p["source"]: p for s in data["sections"] for p in s["panels"]}
    source = json.loads(monitoring.GRAFANA_DASHBOARD.read_text(encoding="utf-8"))["panels"]
    assert sorted(asked) == sorted(t["expr"] for p in source for t in p.get("targets") or [])
    pie = panels["Tỷ lệ phân bố trạng thái kho hàng"]
    assert pie["type"] == "share" and pie["series"][0]["name"] == "Nguy cấp"
    assert panels["Model Ready"]["mappings"]["1"] == "Sẵn sàng"
    assert panels["API Latency P95 by Endpoint"]["series"][0] == {"name": "/ready", "points": [[1.0, 2.0]]}


def test_serving_model_is_matched_to_the_training_that_made_it(tmp_path, monkeypatch):
    # Tệp trạng thái chỉ ghi lượt dòng lệnh; mô hình đang phục vụ do lượt chạy từ cổng tạo ra thì phải hiện lượt đó.
    (tmp_path / "training_status.json").write_text(json.dumps({
        "status": "TRAINING_SUCCEEDED", "checked_at": "2026-11-16T15:26:00+00:00", "completed_at": "2026-11-16T15:28:00+00:00",
        "history_end": "2026-11-15", "sku_count": 177}), encoding="utf-8")
    monkeypatch.setattr(models, "DATA", tmp_path)
    monkeypatch.setattr(models, "RUN_STARTS", {"portal-run": 1000.0, "cli-run": models.epoch("2026-11-16T15:27:00+00:00"), "old-run": 5.0})
    jobs_done = [{"id": "train-1", "kind": "train", "status": "succeeded", "started_at": 990.0, "finished_at": 1100.0,
                  "result": {"history_end": "2026-11-29", "sku_count": 189}},
                 {"id": "drift-1", "kind": "drift", "status": "succeeded", "started_at": 900.0, "finished_at": 2000.0}]
    portal_run = models.serving_training({"run_id": "portal-run"}, jobs_done)
    assert (portal_run["source"], portal_run["job_id"], portal_run["history_end"], portal_run["sku_count"]) == ("portal", "train-1", "2026-11-29", 189)
    assert portal_run["cli"]["history_end"] == "2026-11-15"
    assert models.serving_training({"run_id": "cli-run"}, jobs_done)["source"] == "cli"
    assert models.serving_training({"run_id": "old-run"}, jobs_done)["source"] == "unknown"


def test_drift_window_marks_spike_days_only_against_the_reference_median(monkeypatch):
    found = [{"day": f"2026-11-{d:02d}", "orders": o, "units": o} for d, o in ((1, 100), (2, 110), (3, 500), (4, 90), (5, 300))]
    monkeypatch.setattr(reporting, "rows", lambda sql, **params: found)
    daily = models.drift_daily(["2026-11-01", "2026-11-04"], ["2026-11-05", "2026-11-05"])
    assert [(x["window"], x["spike"]) for x in daily] == [("reference", False), ("reference", False), ("reference", True),
                                                          ("reference", False), ("current", True)]
    assert models.drift_daily(None, ["2026-11-05", "2026-11-05"]) == []
