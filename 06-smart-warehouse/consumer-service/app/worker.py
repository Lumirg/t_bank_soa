from __future__ import annotations

import base64
from datetime import datetime, timezone
import json
import logging
import os
import threading
import time
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from app.avro_codec import DeserializationError, SchemaRegistryDecoder
from app.db import WarehouseRepository
from app.domain import (
    DomainValidationError,
    EventProcessor,
    ProcessingOutcome,
    StorageTransientError,
)
from app.metrics import (
    CONSUMER_LAG,
    DLQ_EVENTS_TOTAL,
    DUPLICATE_EVENTS_SKIPPED_TOTAL,
    EVENT_PROCESSING_DURATION,
    EVENTS_PROCESSED_TOTAL,
    OUT_OF_ORDER_SKIPPED_TOTAL,
)

logger = logging.getLogger("consumer.worker")


def _json_safe(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return base64.b64encode(obj).decode("ascii")
    if isinstance(obj, dict):
        return {k: _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_json_safe(v) for v in obj]
    return obj


class WarehouseConsumerWorker:
    """Kafka consumer с ручным коммитом offset после записи в Cassandra (at-least-once) и маршрутизацией в DLQ."""

    def __init__(self, repo: WarehouseRepository) -> None:
        self._repo = repo
        self._processor = EventProcessor(repo)
        self._bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
        self._registry_url = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8085")
        self._topic = os.getenv("WAREHOUSE_EVENTS_TOPIC", "warehouse-events")
        self._dlq_topic = os.getenv("WAREHOUSE_DLQ_TOPIC", "warehouse-events-dlq")
        self._group_id = os.getenv("WAREHOUSE_CONSUMER_GROUP", "warehouse-state-consumer")

        self._decoder = SchemaRegistryDecoder(self._registry_url)
        self._consumer: Consumer | None = None
        self._dlq_producer: Producer | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._kafka_lock = threading.Lock()
        self._kafka_healthy = False
        self._last_lag_update = 0.0

    def start(self) -> None:
        self._consumer = Consumer(
            {
                "bootstrap.servers": self._bootstrap,
                "group.id": self._group_id,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "session.timeout.ms": 10000,
                "max.poll.interval.ms": 300000,
            }
        )
        self._dlq_producer = Producer(
            {
                "bootstrap.servers": self._bootstrap,
                "acks": "all",
            }
        )
        self._consumer.subscribe([self._topic])
        self._kafka_healthy = True
        self._thread = threading.Thread(target=self._loop, name="warehouse-consumer", daemon=True)
        self._thread.start()
        logger.info(
            "Started Kafka consumer group=%s topic=%s dlq=%s (enable.auto.commit=False)",
            self._group_id,
            self._topic,
            self._dlq_topic,
        )

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=10.0)
        if self._dlq_producer:
            self._dlq_producer.flush(5.0)
        if self._consumer:
            self._consumer.close()

    def check_kafka_health(self) -> tuple[bool, str]:
        if self._consumer is None:
            return False, "consumer not initialized"
        try:
            with self._kafka_lock:
                md = self._consumer.list_topics(topic=self._topic, timeout=1.5)
            if len(md.brokers) == 0:
                self._kafka_healthy = False
                return False, "no brokers reachable"
            self._kafka_healthy = True
            return True, "connected"
        except Exception as exc:
            self._kafka_healthy = False
            return False, str(exc)

    def _update_lag_metrics(self) -> None:
        assert self._consumer is not None
        now = time.monotonic()
        if now - self._last_lag_update < 2.0:
            return
        self._last_lag_update = now
        try:
            with self._kafka_lock:
                assignment = self._consumer.assignment()
                if not assignment:
                    return
                committed = self._consumer.committed(assignment, timeout=2.0)
                for tp in committed:
                    low, high = self._consumer.get_watermark_offsets(tp, timeout=2.0, cached=False)
                    committed_offset = tp.offset if tp.offset is not None and tp.offset >= 0 else low
                    lag = max(0, high - committed_offset)
                    CONSUMER_LAG.labels(
                        topic=tp.topic,
                        partition=str(tp.partition),
                        consumer_group=self._group_id,
                    ).set(lag)
        except Exception as exc:
            logger.debug("Lag update skipped: %s", exc)

    def _send_to_dlq(
        self,
        *,
        original_event: dict[str, Any],
        error_code: str,
        error_reason: str,
        partition: int,
        offset: int,
        msg_key: bytes | None,
    ) -> None:
        assert self._dlq_producer is not None
        dlq_envelope = {
            "original_event": _json_safe(original_event),
            "error_reason": error_reason,
            "error_code": error_code,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "kafka_metadata": {
                "topic": self._topic,
                "partition": partition,
                "offset": offset,
            },
        }
        err_holder: list[str] = []

        def on_delivery(err, _msg) -> None:
            if err is not None:
                err_holder.append(str(err))

        self._dlq_producer.produce(
            topic=self._dlq_topic,
            key=msg_key,
            value=json.dumps(dlq_envelope, ensure_ascii=False).encode("utf-8"),
            on_delivery=on_delivery,
        )
        self._dlq_producer.flush(10.0)
        if err_holder:
            raise RuntimeError(f"Failed to write to DLQ {self._dlq_topic}: {err_holder[0]}")
        DLQ_EVENTS_TOTAL.labels(error_code=error_code).inc()

    def _loop(self) -> None:
        assert self._consumer is not None
        while not self._stop.is_set():
            self._update_lag_metrics()

            with self._kafka_lock:
                msg = self._consumer.poll(0.5)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka poll error: %s", msg.error())
                self._kafka_healthy = False
                time.sleep(1.0)
                continue

            self._kafka_healthy = True
            self._process_message_with_retry(msg)

    def _process_message_with_retry(self, msg) -> None:
        assert self._consumer is not None
        partition = msg.partition()
        offset = msg.offset()
        started = time.perf_counter()

        # 1. Десериализация Avro (при битом пакете отправляем в DLQ и коммитим offset)
        try:
            decoded, schema_id, schema_version = self._decoder.decode(msg.value())
        except DeserializationError as exc:
            raw_b64 = base64.b64encode(msg.value() or b"").decode("ascii")
            self._send_to_dlq(
                original_event={"raw_base64": raw_b64},
                error_code="DESERIALIZATION_ERROR",
                error_reason=str(exc),
                partition=partition,
                offset=offset,
                msg_key=msg.key(),
            )
            with self._kafka_lock:
                self._consumer.commit(message=msg, asynchronous=False)
            logger.warning(
                "Event routed to DLQ (deserialization) partition=%s offset=%s reason=%s",
                partition,
                offset,
                exc,
            )
            return

        event_id = str(decoded.get("event_id", "unknown"))
        event_type = str(decoded.get("event_type", "UNKNOWN")).upper()

        # 2. Обработка с повтором при временной недоступности Cassandra (без потери события и без преждевременного commit!)
        while not self._stop.is_set():
            try:
                outcome = self._processor.process(
                    decoded,
                    schema_version=schema_version,
                    partition=partition,
                    offset=offset,
                )

                # Пункт 1: строгий синхронный commit offset ПОСЛЕ успешной записи состояния в Cassandra
                with self._kafka_lock:
                    self._consumer.commit(message=msg, asynchronous=False)

                elapsed = time.perf_counter() - started
                EVENT_PROCESSING_DURATION.observe(elapsed)
                if outcome == ProcessingOutcome.APPLIED:
                    EVENTS_PROCESSED_TOTAL.labels(event_type=event_type).inc()
                elif outcome == ProcessingOutcome.DUPLICATE_SKIPPED:
                    DUPLICATE_EVENTS_SKIPPED_TOTAL.inc()
                elif outcome == ProcessingOutcome.OUT_OF_ORDER_SKIPPED:
                    OUT_OF_ORDER_SKIPPED_TOTAL.inc()

                logger.info(
                    "Processed event_id=%s event_type=%s schema_id=%s schema_version=%s outcome=%s partition=%s offset=%s duration_ms=%.2f",
                    event_id,
                    event_type,
                    schema_id,
                    schema_version,
                    outcome.value,
                    partition,
                    offset,
                    elapsed * 1000.0,
                )
                self._last_lag_update = 0.0
                self._update_lag_metrics()
                return

            except DomainValidationError as exc:
                # Пункт 7: невалидное событие отправляется в DLQ, после чего offset коммитится, чтобы не блокировать партицию
                self._send_to_dlq(
                    original_event=decoded,
                    error_code=exc.code,
                    error_reason=exc.reason,
                    partition=partition,
                    offset=offset,
                    msg_key=msg.key(),
                )
                with self._kafka_lock:
                    self._consumer.commit(message=msg, asynchronous=False)
                EVENT_PROCESSING_DURATION.observe(time.perf_counter() - started)
                logger.warning(
                    "Invalid event routed to DLQ event_id=%s event_type=%s code=%s reason=%s partition=%s offset=%s",
                    event_id,
                    event_type,
                    exc.code,
                    exc.reason,
                    partition,
                    offset,
                )
                self._last_lag_update = 0.0
                self._update_lag_metrics()
                return

            except StorageTransientError as exc:
                # Временный сбой хранилища: offset НЕ коммитится, ждём восстановления кворума Cassandra
                logger.error(
                    "Transient Cassandra error for event_id=%s event_type=%s partition=%s offset=%s (offset NOT committed, retrying in 2s): %s",
                    event_id,
                    event_type,
                    partition,
                    offset,
                    exc,
                )
                self._stop.wait(2.0)
