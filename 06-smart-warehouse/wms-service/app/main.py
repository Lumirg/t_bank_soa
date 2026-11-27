from __future__ import annotations

import base64
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import logging
import os
import re
import uuid
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

from app.avro_codec import EVENT_SUBJECTS, SchemaRegistryCodec
from app.lag_exporter import BrokerLagMonitor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("wms.api")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8085")
EVENTS_TOPIC = os.getenv("WAREHOUSE_EVENTS_TOPIC", "warehouse-events")
DLQ_TOPIC = os.getenv("WAREHOUSE_DLQ_TOPIC", "warehouse-events-dlq")
CONSUMER_GROUP = os.getenv("WAREHOUSE_CONSUMER_GROUP", "warehouse-state-consumer")

PUBLISHED_TOTAL = Counter(
    "wms_events_published_total",
    "Total warehouse events published to Kafka",
    ["event_type", "schema_version"],
)

codec = SchemaRegistryCodec(SCHEMA_REGISTRY_URL)
producer: Producer | None = None
lag_monitor: BrokerLagMonitor | None = None

TIME_SHORT_RE = re.compile(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$")


def parse_event_timestamp(value: str | int | float | None) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    if isinstance(value, (int, float)):
        # Поддержка как миллисекунд, так и секунд epoch
        ts = float(value)
        if ts > 1e11:
            ts /= 1000.0
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    raw = value.strip()
    m = TIME_SHORT_RE.match(raw)
    if m:
        today = datetime.now(timezone.utc).date()
        hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3) or 0)
        return datetime(today.year, today.month, today.day, hh, mm, ss, tzinfo=timezone.utc)
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class OrderItemInput(BaseModel):
    product_id: str
    quantity: int
    zone_id: str | None = None


class WarehouseEventRequest(BaseModel):
    event_type: str
    event_id: str | None = None
    timestamp: str | int | float | None = None
    product_id: str | None = None
    zone_id: str | None = None
    from_zone_id: str | None = None
    to_zone_id: str | None = None
    quantity: int | None = None
    counted_quantity: int | None = None
    order_id: str | None = None
    items: list[OrderItemInput] = Field(default_factory=list)
    supplier_id: str | None = None
    schema_version: int | None = None


class RawEventRequest(BaseModel):
    key: str = "corrupt-key"
    payload_text: str | None = None
    payload_base64: str | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    global producer, lag_monitor
    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "acks": "all",
            "linger.ms": 5,
        }
    )
    lag_monitor = BrokerLagMonitor(KAFKA_BOOTSTRAP, EVENTS_TOPIC, CONSUMER_GROUP)
    lag_monitor.start()
    logger.info("WMS producer initialized (bootstrap=%s, registry=%s)", KAFKA_BOOTSTRAP, SCHEMA_REGISTRY_URL)
    try:
        yield
    finally:
        if lag_monitor:
            lag_monitor.stop()
        if producer:
            producer.flush(5.0)


app = FastAPI(title="Smart Warehouse — WMS Producer Service", lifespan=lifespan)


@app.get("/health")
def health() -> Response:
    assert producer is not None
    try:
        md = producer.list_topics(timeout=2.0)
        kafka_ok = len(md.brokers) > 0
    except Exception:
        kafka_ok = False
    sr_ok = codec.check_health()
    status_code = 200 if (kafka_ok and sr_ok) else 503
    body = {
        "status": "ok" if status_code == 200 else "degraded",
        "kafka": "connected" if kafka_ok else "disconnected",
        "schema_registry": "connected" if sr_ok else "disconnected",
    }
    return Response(content=json.dumps(body), status_code=status_code, media_type="application/json")


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/events", status_code=202)
def publish_event(req: WarehouseEventRequest) -> dict[str, Any]:
    assert producer is not None
    event_type = req.event_type.upper()
    if event_type not in EVENT_SUBJECTS:
        raise HTTPException(status_code=400, detail=f"Unknown event_type: {event_type}")

    event_id = req.event_id or str(uuid.uuid4())
    try:
        dt = parse_event_timestamp(req.timestamp)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid timestamp: {exc}") from exc

    ts_ms = int(dt.timestamp() * 1000)

    # Формируем Avro-запись согласно схеме типа события.
    # Бизнес-валидация (например, quantity > 0) намеренно выполняется в consumer-service,
    # чтобы можно было отправить некорректное складское событие и проверить DLQ.
    record: dict[str, Any] = {
        "event_id": event_id,
        "event_type": event_type,
        "timestamp": ts_ms,
    }

    version_selector: int | str = "latest"

    if event_type == "PRODUCT_RECEIVED":
        if req.product_id is None or req.zone_id is None or req.quantity is None:
            raise HTTPException(status_code=400, detail="product_id, zone_id, quantity are required")
        record.update({"product_id": req.product_id, "zone_id": req.zone_id, "quantity": req.quantity})
        # Если указана версия явно — используем её; иначе без supplier_id шлём V1, с supplier_id — V2.
        chosen_version = req.schema_version if req.schema_version is not None else (2 if "supplier_id" in req.model_fields_set else 1)
        version_selector = chosen_version
        if chosen_version >= 2:
            record["supplier_id"] = req.supplier_id
        msg_key = req.product_id

    elif event_type == "PRODUCT_SHIPPED":
        if req.product_id is None or req.zone_id is None or req.quantity is None:
            raise HTTPException(status_code=400, detail="product_id, zone_id, quantity are required")
        record.update({"product_id": req.product_id, "zone_id": req.zone_id, "quantity": req.quantity})
        msg_key = req.product_id

    elif event_type == "PRODUCT_MOVED":
        if req.product_id is None or req.from_zone_id is None or req.to_zone_id is None or req.quantity is None:
            raise HTTPException(status_code=400, detail="product_id, from_zone_id, to_zone_id, quantity are required")
        record.update(
            {
                "product_id": req.product_id,
                "from_zone_id": req.from_zone_id,
                "to_zone_id": req.to_zone_id,
                "quantity": req.quantity,
            }
        )
        msg_key = req.product_id

    elif event_type in ("PRODUCT_RESERVED", "PRODUCT_RELEASED"):
        if req.product_id is None or req.zone_id is None or req.quantity is None:
            raise HTTPException(status_code=400, detail="product_id, zone_id, quantity are required")
        record.update(
            {
                "product_id": req.product_id,
                "zone_id": req.zone_id,
                "quantity": req.quantity,
                "order_id": req.order_id,
            }
        )
        msg_key = req.product_id

    elif event_type == "INVENTORY_COUNTED":
        counted = req.counted_quantity if req.counted_quantity is not None else req.quantity
        if req.product_id is None or req.zone_id is None or counted is None:
            raise HTTPException(status_code=400, detail="product_id, zone_id, counted_quantity are required")
        record.update({"product_id": req.product_id, "zone_id": req.zone_id, "counted_quantity": counted})
        msg_key = req.product_id

    elif event_type == "ORDER_CREATED":
        if req.order_id is None:
            raise HTTPException(status_code=400, detail="order_id is required")
        record.update(
            {
                "order_id": req.order_id,
                "items": [item.model_dump() for item in req.items],
            }
        )
        msg_key = req.order_id

    elif event_type == "ORDER_COMPLETED":
        if req.order_id is None:
            raise HTTPException(status_code=400, detail="order_id is required")
        record.update({"order_id": req.order_id})
        msg_key = req.order_id
    else:
        raise HTTPException(status_code=400, detail=f"Unsupported event_type: {event_type}")

    try:
        wire_bytes, schema_id, resolved_version = codec.encode(event_type, record, version=version_selector)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Avro serialization failed: {exc}") from exc

    delivery_result: dict[str, Any] = {}

    def on_delivery(err, msg) -> None:
        if err is not None:
            delivery_result["error"] = str(err)
        else:
            delivery_result["partition"] = msg.partition()
            delivery_result["offset"] = msg.offset()

    producer.produce(
        topic=EVENTS_TOPIC,
        key=msg_key.encode("utf-8"),
        value=wire_bytes,
        headers=[("event_type", event_type.encode("utf-8")), ("event_id", event_id.encode("utf-8"))],
        on_delivery=on_delivery,
    )
    producer.flush(10.0)

    if "error" in delivery_result:
        raise HTTPException(status_code=502, detail=f"Kafka publish failed: {delivery_result['error']}")

    PUBLISHED_TOTAL.labels(event_type=event_type, schema_version=str(resolved_version)).inc()
    logger.info(
        "Published event_id=%s event_type=%s schema_id=%s v=%s partition=%s offset=%s",
        event_id,
        event_type,
        schema_id,
        resolved_version,
        delivery_result.get("partition"),
        delivery_result.get("offset"),
    )
    return {
        "status": "published",
        "event_id": event_id,
        "event_type": event_type,
        "schema_id": schema_id,
        "schema_version": resolved_version,
        "timestamp": dt.isoformat(),
        "partition": delivery_result.get("partition"),
        "offset": delivery_result.get("offset"),
    }


@app.post("/events/raw", status_code=202)
def publish_raw_event(req: RawEventRequest) -> dict[str, Any]:
    """Отправка намеренно битого (не-Avro) сообщения для проверки маршрутизации в DLQ."""
    assert producer is not None
    if req.payload_base64 is not None:
        raw_bytes = base64.b64decode(req.payload_base64)
    elif req.payload_text is not None:
        raw_bytes = req.payload_text.encode("utf-8")
    else:
        raise HTTPException(status_code=400, detail="payload_text or payload_base64 required")

    delivery_result: dict[str, Any] = {}

    def on_delivery(err, msg) -> None:
        if err is not None:
            delivery_result["error"] = str(err)
        else:
            delivery_result["partition"] = msg.partition()
            delivery_result["offset"] = msg.offset()

    producer.produce(topic=EVENTS_TOPIC, key=req.key.encode("utf-8"), value=raw_bytes, on_delivery=on_delivery)
    producer.flush(10.0)
    if "error" in delivery_result:
        raise HTTPException(status_code=502, detail=delivery_result["error"])
    return {"status": "published_raw", **delivery_result}


@app.get("/dlq")
def read_dlq(limit: int = Query(default=50, ge=1, le=500)) -> dict[str, Any]:
    """Читает сообщения из топика warehouse-events-dlq с начала партиций без коммита оффсетов."""
    reader = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": f"dlq-inspector-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    messages: list[dict[str, Any]] = []
    try:
        md = reader.list_topics(topic=DLQ_TOPIC, timeout=3.0)
        topic_md = md.topics.get(DLQ_TOPIC)
        if not topic_md or topic_md.error:
            return {"topic": DLQ_TOPIC, "count": 0, "items": []}

        tps: list[TopicPartition] = []
        remaining = 0
        for p in sorted(topic_md.partitions.keys()):
            tp = TopicPartition(DLQ_TOPIC, p, 0)
            low, high = reader.get_watermark_offsets(tp, timeout=3.0, cached=False)
            if high > low:
                tps.append(TopicPartition(DLQ_TOPIC, p, low))
                remaining += high - low

        if not tps or remaining == 0:
            return {"topic": DLQ_TOPIC, "count": 0, "items": []}

        reader.assign(tps)
        idle_polls = 0
        while len(messages) < min(remaining, limit) and idle_polls < 5:
            msg = reader.poll(0.4)
            if msg is None:
                idle_polls += 1
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    idle_polls += 1
                    continue
                raise HTTPException(status_code=502, detail=str(msg.error()))
            raw = msg.value().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                parsed = {"raw": raw}
            messages.append(parsed)
    finally:
        reader.close()

    return {"topic": DLQ_TOPIC, "count": len(messages), "items": messages[-limit:]}


@app.get("/schemas")
def get_schemas() -> dict[str, Any]:
    return codec.list_subjects_info()
