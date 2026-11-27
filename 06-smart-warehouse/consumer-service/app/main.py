from __future__ import annotations

from contextlib import asynccontextmanager
import json
import logging
from typing import Any

from cassandra import DriverException
from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.db import WarehouseRepository, parse_cl, to_utc_aware
from app.worker import WarehouseConsumerWorker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("consumer.api")

repo = WarehouseRepository()
worker: WarehouseConsumerWorker | None = None


def _iso(dt) -> str | None:
    aware = to_utc_aware(dt)
    return aware.isoformat() if aware else None


@asynccontextmanager
async def lifespan(_: FastAPI):
    global worker
    repo.connect()
    worker = WarehouseConsumerWorker(repo)
    worker.start()
    try:
        yield
    finally:
        if worker:
            worker.stop()
        repo.close()


app = FastAPI(title="Smart Warehouse — Stateful Consumer Service", lifespan=lifespan)


@app.get("/health")
def health() -> Response:
    assert worker is not None
    kafka_ok, kafka_msg = worker.check_kafka_health()
    cass_ok, cass_msg = repo.check_health()
    ok = kafka_ok and cass_ok
    payload = {
        "status": "ok" if ok else "unavailable",
        "kafka": kafka_msg,
        "cassandra": cass_msg,
        "write_consistency": repo.write_cl_name,
        "read_consistency": repo.read_cl_name,
    }
    return Response(
        content=json.dumps(payload),
        status_code=200 if ok else 503,
        media_type="application/json",
    )


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


def _resolve_cl(cl_param: str | None) -> tuple[int, str]:
    if not cl_param:
        return repo.read_cl, repo.read_cl_name
    try:
        return parse_cl(cl_param), cl_param.strip().upper()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/state/product/{product_id}/zone/{zone_id}")
def get_product_zone_state(
    product_id: str,
    zone_id: str,
    cl: str | None = Query(default=None, description="Consistency level override: ONE, QUORUM, ALL"),
) -> dict[str, Any]:
    cl_val, cl_name = _resolve_cl(cl)
    try:
        row = repo.get_product_zone(product_id, zone_id, cl=cl_val)
    except DriverException as exc:
        raise HTTPException(status_code=503, detail=f"Cassandra {cl_name} read failed: {exc}") from exc

    if row is None:
        raise HTTPException(status_code=404, detail=f"No inventory for product={product_id} in zone={zone_id}")

    return {
        "consistency_level": cl_name,
        "product_id": row.product_id,
        "zone_id": row.zone_id,
        "available_quantity": row.available_quantity,
        "reserved_quantity": row.reserved_quantity,
        "supplier_id": row.supplier_id,
        "last_event_ts": _iso(row.last_event_ts),
        "updated_at": _iso(row.updated_at),
    }


@app.get("/state/product/{product_id}")
def get_product_state(
    product_id: str,
    cl: str | None = Query(default=None, description="Consistency level override: ONE, QUORUM, ALL"),
) -> dict[str, Any]:
    cl_val, cl_name = _resolve_cl(cl)
    try:
        total = repo.get_product_total(product_id, cl=cl_val)
        zones = repo.get_product_all_zones(product_id, cl=cl_val)
    except DriverException as exc:
        raise HTTPException(status_code=503, detail=f"Cassandra {cl_name} read failed: {exc}") from exc

    if total is None:
        raise HTTPException(status_code=404, detail=f"No inventory for product={product_id}")

    return {
        "consistency_level": cl_name,
        "product_id": total.product_id,
        "total_available": total.total_available,
        "total_reserved": total.total_reserved,
        "supplier_id": total.supplier_id,
        "last_event_ts": _iso(total.last_event_ts),
        "updated_at": _iso(total.updated_at),
        "zones": [
            {
                "zone_id": z.zone_id,
                "available_quantity": z.available_quantity,
                "reserved_quantity": z.reserved_quantity,
                "supplier_id": z.supplier_id,
            }
            for z in zones
        ],
    }


@app.get("/state/zone/{zone_id}")
def get_zone_state(
    zone_id: str,
    cl: str | None = Query(default=None, description="Consistency level override: ONE, QUORUM, ALL"),
) -> dict[str, Any]:
    cl_val, cl_name = _resolve_cl(cl)
    try:
        items = repo.get_zone_items(zone_id, cl=cl_val)
    except DriverException as exc:
        raise HTTPException(status_code=503, detail=f"Cassandra {cl_name} read failed: {exc}") from exc

    return {
        "consistency_level": cl_name,
        "zone_id": zone_id,
        "items": [
            {
                "product_id": r.product_id,
                "available_quantity": r.available_quantity,
                "reserved_quantity": r.reserved_quantity,
                "supplier_id": r.supplier_id,
                "last_event_ts": _iso(r.last_event_ts),
            }
            for r in items
        ],
    }


@app.get("/state/orders/{order_id}")
def get_order_state(
    order_id: str,
    cl: str | None = Query(default=None, description="Consistency level override: ONE, QUORUM, ALL"),
) -> dict[str, Any]:
    cl_val, cl_name = _resolve_cl(cl)
    try:
        row = repo.get_order(order_id, cl=cl_val)
    except DriverException as exc:
        raise HTTPException(status_code=503, detail=f"Cassandra {cl_name} read failed: {exc}") from exc

    if row is None:
        raise HTTPException(status_code=404, detail=f"Order {order_id} not found")

    return {
        "consistency_level": cl_name,
        "order_id": row.order_id,
        "status": row.status,
        "items": [
            {"product_id": i.product_id, "zone_id": i.zone_id, "quantity": i.quantity}
            for i in (row.items or [])
        ],
        "last_event_ts": _iso(row.last_event_ts),
        "created_at": _iso(row.created_at),
        "updated_at": _iso(row.updated_at),
    }


@app.get("/state/events/{product_id}")
def get_product_events(
    product_id: str,
    cl: str | None = Query(default=None, description="Consistency level override: ONE, QUORUM, ALL"),
) -> dict[str, Any]:
    cl_val, cl_name = _resolve_cl(cl)
    try:
        rows = repo.get_events_by_product(product_id, cl=cl_val)
    except DriverException as exc:
        raise HTTPException(status_code=503, detail=f"Cassandra {cl_name} read failed: {exc}") from exc

    return {
        "consistency_level": cl_name,
        "product_id": product_id,
        "events": [
            {
                "event_id": r.event_id,
                "event_type": r.event_type,
                "event_ts": _iso(r.event_ts),
                "zone_id": r.zone_id,
                "target_zone_id": r.target_zone_id,
                "quantity": r.quantity,
                "supplier_id": r.supplier_id,
                "schema_version": r.schema_version,
                "outcome": r.outcome,
                "kafka_partition": r.kafka_partition,
                "kafka_offset": r.kafka_offset,
            }
            for r in rows
        ],
    }
