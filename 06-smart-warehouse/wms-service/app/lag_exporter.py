from __future__ import annotations

import logging
import threading
import time

from confluent_kafka import Consumer, TopicPartition
from prometheus_client import Gauge

logger = logging.getLogger("wms.lag_exporter")

CONSUMER_LAG = Gauge(
    "consumer_lag",
    "Kafka consumer lag per partition for warehouse-state-consumer (observed from broker)",
    ["topic", "partition", "consumer_group"],
)


class BrokerLagMonitor:
    """Опрашивает watermark и committed offsets группы warehouse-state-consumer напрямую у брокера.

    Благодаря этому метрика consumer_lag продолжает обновляться и расти даже тогда,
    когда сам контейнер consumer-service остановлен через `docker stop consumer-service`.
    """

    def __init__(self, bootstrap_servers: str, topic: str, group_id: str) -> None:
        self._bootstrap = bootstrap_servers
        self._topic = topic
        self._group_id = group_id
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="broker-lag-monitor", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=3)

    def _run(self) -> None:
        inspector = Consumer(
            {
                "bootstrap.servers": self._bootstrap,
                "group.id": self._group_id,
                "enable.auto.commit": False,
                "session.timeout.ms": 6000,
            }
        )
        try:
            while not self._stop.is_set():
                try:
                    md = inspector.list_topics(topic=self._topic, timeout=3.0)
                    topic_md = md.topics.get(self._topic)
                    if topic_md and not topic_md.error:
                        tps = [TopicPartition(self._topic, p) for p in sorted(topic_md.partitions.keys())]
                        if tps:
                            committed = inspector.committed(tps, timeout=3.0)
                            for tp in committed:
                                low, high = inspector.get_watermark_offsets(tp, timeout=3.0, cached=False)
                                committed_offset = tp.offset if tp.offset is not None and tp.offset >= 0 else low
                                lag = max(0, high - committed_offset)
                                CONSUMER_LAG.labels(
                                    topic=self._topic,
                                    partition=str(tp.partition),
                                    consumer_group=self._group_id,
                                ).set(lag)
                except Exception as exc:
                    logger.debug("Lag poll skipped: %s", exc)
                self._stop.wait(2.0)
        finally:
            inspector.close()
