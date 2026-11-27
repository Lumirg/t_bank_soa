#!/usr/bin/env python3
"""Полный прогон всех 8 E2E-сценариев защиты Smart Warehouse (пункты 1–10)."""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
WMS_URL = "http://localhost:8090"
CONSUMER_URL = "http://localhost:8080"
SCHEMA_REGISTRY_URL = "http://localhost:8085"
PROMETHEUS_URL = "http://localhost:9090"
GRAFANA_URL = "http://localhost:3000"


def run_cmd(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    res = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, check=False)
    if check and res.returncode != 0:
        raise SystemExit(f"FAIL command {' '.join(args)}:\nstdout={res.stdout}\nstderr={res.stderr}")
    return res


def http_json(
    base: str,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    query: dict[str, Any] | None = None,
    timeout: float = 15.0,
) -> tuple[int, Any]:
    url = base + path
    if query:
        url += "?" + urllib.parse.urlencode(query)
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            parsed = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw.decode("utf-8", errors="replace")}
        return exc.code, parsed


def http_text(url: str, timeout: float = 10.0) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def expect(cond: bool, msg: str) -> None:
    if not cond:
        raise SystemExit(f"FAIL: {msg}")
    print(f"  OK  {msg}")


def wait_until(predicate, desc: str, timeout_s: float = 45.0, interval_s: float = 0.6) -> Any:
    deadline = time.monotonic() + timeout_s
    last_val = None
    last_err = None
    while time.monotonic() < deadline:
        try:
            val = predicate()
            last_val = val
            if val:
                return val
        except Exception as exc:
            last_err = exc
        time.sleep(interval_s)
    raise SystemExit(f"FAIL timeout waiting for {desc} (last_val={last_val}, last_err={last_err})")


def reset_warehouse_tables() -> None:
    cql = (
        "TRUNCATE warehouse.inventory_by_product_zone;"
        "TRUNCATE warehouse.inventory_by_product;"
        "TRUNCATE warehouse.inventory_by_zone;"
        "TRUNCATE warehouse.orders_by_id;"
        "TRUNCATE warehouse.events_by_product;"
        "TRUNCATE warehouse.processed_events;"
    )
    run_cmd("docker", "exec", "cassandra-1", "cqlsh", "-e", cql)


def publish(payload: dict[str, Any]) -> dict[str, Any]:
    code, resp = http_json(WMS_URL, "POST", "/events", body=payload)
    expect(code == 202, f"WMS published {payload['event_type']} (offset={resp.get('offset')}, v={resp.get('schema_version')})")
    return resp


def wait_pz(product_id: str, zone_id: str, expected_avail: int, expected_res: int | None = None) -> dict[str, Any]:
    def _check():
        code, data = http_json(CONSUMER_URL, "GET", f"/state/product/{product_id}/zone/{zone_id}")
        if code != 200:
            return None
        if data["available_quantity"] != expected_avail:
            return None
        if expected_res is not None and data["reserved_quantity"] != expected_res:
            return None
        return data

    res = wait_until(_check, f"{product_id}@{zone_id} avail={expected_avail} res={expected_res}")
    expect(True, f"inventory_by_product_zone[{product_id}, {zone_id}] -> available={res['available_quantity']}, reserved={res['reserved_quantity']}")
    return res


def count_un_nodes() -> int:
    res = run_cmd("docker", "exec", "cassandra-1", "nodetool", "status", check=False)
    if res.returncode != 0:
        return 0
    return sum(1 for line in res.stdout.splitlines() if line.startswith("UN "))


def sum_events_processed(metrics_text: str) -> float:
    total = 0.0
    for line in metrics_text.splitlines():
        if line.startswith("events_processed_total{"):
            try:
                total += float(line.rsplit(" ", 1)[1])
            except (IndexError, ValueError):
                pass
    return total


def main() -> None:
    if "--fresh" in sys.argv:
        print("=== Полный перезапуск стенда с чистыми томами (--fresh) ===")
        run_cmd("docker", "compose", "down", "-v")
        run_cmd("docker", "compose", "up", "--build", "-d")

    print("=== Подготовка: проверка готовности сервисов и очистка демо-таблиц ===")
    wait_until(lambda: http_json(WMS_URL, "GET", "/health")[0] == 200, "WMS /health == 200", timeout_s=180)
    wait_until(lambda: http_json(CONSUMER_URL, "GET", "/health")[0] == 200, "Consumer /health == 200", timeout_s=180)
    reset_warehouse_tables()

    # -------------------------------------------------------------------------
    print("\n=== Сценарий 1: Базовый цикл склада + сохранение offset при рестарте (п. 1–3) ===")
    publish({"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 100})
    wait_pz("SKU-001", "ZONE-A", expected_avail=100, expected_res=0)

    code, prod_state = http_json(CONSUMER_URL, "GET", "/state/product/SKU-001")
    expect(code == 200 and prod_state["total_available"] == 100, "inventory_by_product[SKU-001] -> total_available=100")

    publish({"event_type": "PRODUCT_RESERVED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 30})
    wait_pz("SKU-001", "ZONE-A", expected_avail=70, expected_res=30)

    publish({"event_type": "PRODUCT_MOVED", "product_id": "SKU-001", "from_zone_id": "ZONE-A", "to_zone_id": "ZONE-B", "quantity": 20})
    wait_pz("SKU-001", "ZONE-A", expected_avail=50, expected_res=30)
    wait_pz("SKU-001", "ZONE-B", expected_avail=20, expected_res=0)

    publish({"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 10})
    wait_pz("SKU-001", "ZONE-A", expected_avail=40, expected_res=30)

    order_id = f"ORD-{uuid.uuid4().hex[:8]}"
    publish({
        "event_type": "ORDER_CREATED",
        "order_id": order_id,
        "items": [{"product_id": "SKU-001", "quantity": 15, "zone_id": "ZONE-A"}],
    })
    wait_pz("SKU-001", "ZONE-A", expected_avail=25, expected_res=45)

    publish({"event_type": "ORDER_COMPLETED", "order_id": order_id})
    wait_pz("SKU-001", "ZONE-A", expected_avail=25, expected_res=30)
    code, ord_state = http_json(CONSUMER_URL, "GET", f"/state/orders/{order_id}")
    expect(code == 200 and ord_state["status"] == "COMPLETED", f"orders_by_id[{order_id}] -> status=COMPLETED")

    # Дополнительно проверим PRODUCT_RELEASED и INVENTORY_COUNTED
    publish({"event_type": "PRODUCT_RELEASED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 10})
    wait_pz("SKU-001", "ZONE-A", expected_avail=35, expected_res=20)
    publish({"event_type": "INVENTORY_COUNTED", "product_id": "SKU-001", "zone_id": "ZONE-B", "counted_quantity": 25})
    wait_pz("SKU-001", "ZONE-B", expected_avail=25, expected_res=0)
    code, prod_state = http_json(CONSUMER_URL, "GET", "/state/product/SKU-001")
    expect(code == 200 and prod_state["total_available"] == 60 and prod_state["total_reserved"] == 20, "inventory_by_product[SKU-001] -> total_available=60, total_reserved=20")

    # Рестарт consumer-service: состояние не теряется, обработка продолжается с закоммиченного offset
    run_cmd("docker", "restart", "consumer-service")
    wait_until(lambda: http_json(CONSUMER_URL, "GET", "/health")[0] == 200, "Consumer healthy after restart", timeout_s=45)
    wait_pz("SKU-001", "ZONE-A", expected_avail=35, expected_res=20)

    # -------------------------------------------------------------------------
    print("\n=== Сценарий 2: Идемпотентность (п. 4) ===")
    dup_event_id = str(uuid.uuid4())
    publish({"event_id": dup_event_id, "event_type": "PRODUCT_RECEIVED", "product_id": "SKU-002", "zone_id": "ZONE-A", "quantity": 50})
    wait_pz("SKU-002", "ZONE-A", expected_avail=50, expected_res=0)

    # Повторная отправка того же event_id + маркерное событие следом, чтобы гарантировать проход консьюмера
    publish({"event_id": dup_event_id, "event_type": "PRODUCT_RECEIVED", "product_id": "SKU-002", "zone_id": "ZONE-A", "quantity": 50})
    publish({"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-002-SYNC", "zone_id": "ZONE-A", "quantity": 1})
    wait_pz("SKU-002-SYNC", "ZONE-A", expected_avail=1)
    wait_pz("SKU-002", "ZONE-A", expected_avail=50, expected_res=0)

    # -------------------------------------------------------------------------
    print("\n=== Сценарий 3: Консистентность денормализованных таблиц через LOGGED BATCH (п. 5) ===")
    publish({"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-003", "zone_id": "ZONE-A", "quantity": 100})
    pz3 = wait_pz("SKU-003", "ZONE-A", expected_avail=100, expected_res=0)
    code_p, p3 = http_json(CONSUMER_URL, "GET", "/state/product/SKU-003")
    code_z, z3 = http_json(CONSUMER_URL, "GET", "/state/zone/ZONE-A")
    zone_map = {item["product_id"]: item for item in z3.get("items", [])}
    expect(
        code_p == 200
        and code_z == 200
        and pz3["available_quantity"] == 100
        and p3["total_available"] == 100
        and zone_map.get("SKU-003", {}).get("available_quantity") == 100,
        "All 3 tables (inventory_by_product_zone, inventory_by_product, inventory_by_zone) match (available=100)",
    )

    # -------------------------------------------------------------------------
    print("\n=== Сценарий 4: События вне порядка по timestamp (п. 6) ===")
    publish({
        "event_type": "PRODUCT_RECEIVED",
        "product_id": "SKU-004",
        "zone_id": "ZONE-A",
        "quantity": 100,
        "timestamp": "2026-04-01T12:00:00Z",
    })
    wait_pz("SKU-004", "ZONE-A", expected_avail=100)
    publish({
        "event_type": "PRODUCT_SHIPPED",
        "product_id": "SKU-004",
        "zone_id": "ZONE-A",
        "quantity": 20,
        "timestamp": "2026-04-01T12:05:00Z",
    })
    wait_pz("SKU-004", "ZONE-A", expected_avail=80)

    # Опоздавшее событие с timestamp 12:02 (< 12:05) должно быть проигнорировано
    publish({
        "event_type": "PRODUCT_RECEIVED",
        "product_id": "SKU-004",
        "zone_id": "ZONE-A",
        "quantity": 50,
        "timestamp": "2026-04-01T12:02:00Z",
    })
    publish({"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-004-SYNC", "zone_id": "ZONE-A", "quantity": 1})
    wait_pz("SKU-004-SYNC", "ZONE-A", expected_avail=1)
    wait_pz("SKU-004", "ZONE-A", expected_avail=80)

    # -------------------------------------------------------------------------
    print("\n=== Сценарий 5: Dead Letter Queue для невалидных событий (п. 7) ===")
    bad_event_id = str(uuid.uuid4())
    publish({
        "event_id": bad_event_id,
        "event_type": "PRODUCT_SHIPPED",
        "product_id": "SKU-004",
        "zone_id": "ZONE-A",
        "quantity": -5,
    })
    # Следом отправляем валидное событие — проверяем, что consumer не заблокирован
    publish({"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-005", "zone_id": "ZONE-A", "quantity": 25})
    wait_pz("SKU-005", "ZONE-A", expected_avail=25)

    def _find_in_dlq():
        code_d, dlq_data = http_json(WMS_URL, "GET", "/dlq", query={"limit": 100})
        if code_d != 200:
            return None
        for item in dlq_data.get("items", []):
            orig = item.get("original_event", {})
            if orig.get("event_id") == bad_event_id:
                return item
        return None

    dlq_item = wait_until(_find_in_dlq, f"DLQ contains event_id={bad_event_id}")
    expect(
        dlq_item["error_code"] == "VALIDATION_ERROR"
        and "-5" in dlq_item["error_reason"]
        and "partition" in dlq_item["kafka_metadata"]
        and "offset" in dlq_item["kafka_metadata"],
        f"DLQ entry verified: code={dlq_item['error_code']}, reason='{dlq_item['error_reason']}'",
    )

    # -------------------------------------------------------------------------
    print("\n=== Сценарий 6: Кластер Cassandra из 3 нод, отказоустойчивость и CL ONE vs QUORUM vs ALL (п. 8) ===")
    un_before = count_un_nodes()
    expect(un_before == 3, f"nodetool status shows {un_before} UN nodes")

    publish({"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-006", "zone_id": "ZONE-A", "quantity": 200})
    wait_pz("SKU-006", "ZONE-A", expected_avail=200)

    print("  .. останавливаем ноду cassandra-2 ...")
    run_cmd("docker", "stop", "cassandra-2")
    try:
        publish({"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-006", "zone_id": "ZONE-A", "quantity": 50})
        wait_pz("SKU-006", "ZONE-A", expected_avail=150)

        c_one, d_one = http_json(CONSUMER_URL, "GET", "/state/product/SKU-006/zone/ZONE-A", query={"cl": "ONE"})
        c_quo, d_quo = http_json(CONSUMER_URL, "GET", "/state/product/SKU-006/zone/ZONE-A", query={"cl": "QUORUM"})
        c_all, d_all = http_json(CONSUMER_URL, "GET", "/state/product/SKU-006/zone/ZONE-A", query={"cl": "ALL"})
        expect(c_one == 200 and d_one["available_quantity"] == 150, "Read with CL=ONE succeeds while cassandra-2 is down")
        expect(c_quo == 200 and d_quo["available_quantity"] == 150, "Read with CL=QUORUM succeeds while cassandra-2 is down (2/3 alive)")
        expect(c_all == 503, f"Read with CL=ALL fails as expected with 1 node down (503: {d_all.get('detail', '')[:90]})")

        # Проверим /health == 503 при потере кворума Cassandra (2 из 3 нод недоступны)
        run_cmd("docker", "pause", "cassandra-3")
        try:
            wait_until(lambda: http_json(CONSUMER_URL, "GET", "/health")[0] == 503, "Consumer /health == 503 without Cassandra quorum", timeout_s=15)
            expect(True, "GET /health returns 503 Service Unavailable when Cassandra quorum is lost")
        finally:
            run_cmd("docker", "unpause", "cassandra-3")
        wait_until(lambda: http_json(CONSUMER_URL, "GET", "/health")[0] == 200, "Consumer /health == 200 after quorum restored", timeout_s=15)
    finally:
        print("  .. запускаем ноду cassandra-2 обратно ...")
        run_cmd("docker", "start", "cassandra-2")

    wait_until(lambda: count_un_nodes() == 3, "cassandra-2 rejoined cluster (3 UN nodes)", timeout_s=90, interval_s=2.0)
    expect(True, "cassandra-2 rejoined: nodetool status shows 3 UN nodes")
    wait_until(
        lambda: http_json(CONSUMER_URL, "GET", "/state/product/SKU-006/zone/ZONE-A", query={"cl": "ALL"})[0] == 200,
        "CL=ALL works again after cassandra-2 recovery",
        timeout_s=30,
    )
    expect(True, "Read with CL=ALL succeeds again after cassandra-2 recovery")

    # -------------------------------------------------------------------------
    print("\n=== Сценарий 7: Мониторинг, Consumer Lag, Prometheus Alert и Grafana (п. 9) ===")
    h_code, _ = http_json(CONSUMER_URL, "GET", "/health")
    expect(h_code == 200, "GET /health -> 200 OK")

    m_code, metrics_body = http_text(f"{CONSUMER_URL}/metrics")
    expect(m_code == 200, "GET /metrics -> 200 OK")
    for metric_name in (
        "consumer_lag",
        "events_processed_total",
        "event_processing_duration_seconds_bucket",
        "cassandra_write_errors_total",
    ):
        expect(metric_name in metrics_body, f"Prometheus metric '{metric_name}' exposed on /metrics")

    before_cnt = sum_events_processed(metrics_body)
    publish({"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-007", "zone_id": "ZONE-A", "quantity": 100})
    publish({"event_type": "PRODUCT_RESERVED", "product_id": "SKU-007", "zone_id": "ZONE-A", "quantity": 20})
    publish({"event_type": "PRODUCT_RELEASED", "product_id": "SKU-007", "zone_id": "ZONE-A", "quantity": 10})
    publish({"event_type": "PRODUCT_MOVED", "product_id": "SKU-007", "from_zone_id": "ZONE-A", "to_zone_id": "ZONE-B", "quantity": 15})
    publish({"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-007", "zone_id": "ZONE-B", "quantity": 5})
    publish({"event_type": "INVENTORY_COUNTED", "product_id": "SKU-007", "zone_id": "ZONE-B", "counted_quantity": 12})
    wait_pz("SKU-007", "ZONE-B", expected_avail=12)
    _, metrics_after = http_text(f"{CONSUMER_URL}/metrics")
    after_cnt = sum_events_processed(metrics_after)
    expect(after_cnt >= before_cnt + 6, f"events_processed_total increased from {before_cnt:.0f} to {after_cnt:.0f}")

    g_code, g_dash = http_json(GRAFANA_URL, "GET", "/api/dashboards/uid/smart-warehouse-main")
    expect(g_code == 200 and len(g_dash.get("dashboard", {}).get("panels", [])) >= 3, "Grafana dashboard 'smart-warehouse-main' provisioned with >= 3 panels")

    print("  .. останавливаем consumer-service для накопления consumer_lag и проверки алерта ...")
    run_cmd("docker", "stop", "consumer-service")
    try:
        for i in range(10):
            publish({"event_type": "PRODUCT_RECEIVED", "product_id": f"SKU-LAG-{i % 3}", "zone_id": "ZONE-A", "quantity": 10})

        def _alert_firing():
            code_a, alerts_resp = http_json(PROMETHEUS_URL, "GET", "/api/v1/alerts")
            if code_a != 200:
                return None
            for al in alerts_resp.get("data", {}).get("alerts", []):
                if al.get("labels", {}).get("alertname") == "HighConsumerLag" and al.get("state") == "firing":
                    return al
            return None

        firing = wait_until(_alert_firing, "Prometheus alert HighConsumerLag is FIRING", timeout_s=30, interval_s=1.5)
        expect(True, f"Alert HighConsumerLag is FIRING (value={firing.get('value')})")
    finally:
        print("  .. запускаем consumer-service обратно ...")
        run_cmd("docker", "start", "consumer-service")

    wait_until(lambda: http_json(CONSUMER_URL, "GET", "/health")[0] == 200, "consumer-service /health == 200", timeout_s=45)

    def _lag_drained():
        code_q, q_resp = http_json(
            PROMETHEUS_URL,
            "GET",
            "/api/v1/query",
            query={"query": 'sum(max by (partition) (consumer_lag{consumer_group="warehouse-state-consumer"}))'},
        )
        if code_q != 200:
            return False
        res_list = q_resp.get("data", {}).get("result", [])
        if not res_list:
            return False
        return float(res_list[0]["value"][1]) == 0.0

    wait_until(_lag_drained, "consumer_lag returned to 0", timeout_s=30, interval_s=1.5)
    expect(True, "consumer_lag drained back to 0 after consumer-service restart")

    # -------------------------------------------------------------------------
    print("\n=== Сценарий 8: Schema Evolution V1 и V2 через Schema Registry (п. 10) ===")
    sr_code, sr_versions = http_json(SCHEMA_REGISTRY_URL, "GET", "/subjects/ProductReceived/versions")
    expect(sr_code == 200 and 1 in sr_versions and 2 in sr_versions, f"Schema Registry subject ProductReceived versions: {sr_versions}")

    v1_event_id = str(uuid.uuid4())
    v2_event_id = str(uuid.uuid4())

    # V1 без supplier_id
    pub_v1 = publish({
        "event_id": v1_event_id,
        "event_type": "PRODUCT_RECEIVED",
        "product_id": "SKU-008-V1",
        "zone_id": "ZONE-A",
        "quantity": 40,
        "schema_version": 1,
    })
    expect(pub_v1["schema_version"] == 1, "Published V1 ProductReceived event")
    pz_v1 = wait_pz("SKU-008-V1", "ZONE-A", expected_avail=40)
    expect(pz_v1["supplier_id"] is None, "V1 record in Cassandra has supplier_id = null (default)")

    # V2 с supplier_id="SUP-001"
    pub_v2 = publish({
        "event_id": v2_event_id,
        "event_type": "PRODUCT_RECEIVED",
        "product_id": "SKU-008-V2",
        "zone_id": "ZONE-A",
        "quantity": 60,
        "supplier_id": "SUP-001",
        "schema_version": 2,
    })
    expect(pub_v2["schema_version"] == 2, "Published V2 ProductReceived event")
    pz_v2 = wait_pz("SKU-008-V2", "ZONE-A", expected_avail=60)
    expect(pz_v2["supplier_id"] == "SUP-001", "V2 record in Cassandra has supplier_id = 'SUP-001'")

    # Проверим также обе версии в одном товаре через таблицу истории events_by_product
    publish({"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-008-BOTH", "zone_id": "ZONE-A", "quantity": 10, "schema_version": 1})
    publish({"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-008-BOTH", "zone_id": "ZONE-A", "quantity": 20, "supplier_id": "SUP-001", "schema_version": 2})
    wait_pz("SKU-008-BOTH", "ZONE-A", expected_avail=30)
    _, ev_resp = http_json(CONSUMER_URL, "GET", "/state/events/SKU-008-BOTH")
    by_ver = {e["schema_version"]: e for e in ev_resp.get("events", [])}
    expect(
        by_ver.get(1, {}).get("supplier_id") is None and by_ver.get(2, {}).get("supplier_id") == "SUP-001",
        "Both V1 (supplier_id=null) and V2 (supplier_id='SUP-001') coexist in events_by_product",
    )

    print("\nALL 8 E2E SCENARIOS PASSED SUCCESSFULLY!")


if __name__ == "__main__":
    main()
