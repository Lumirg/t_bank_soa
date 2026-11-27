from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

ALL_EVENT_TYPES = (
    "PRODUCT_RECEIVED",
    "PRODUCT_SHIPPED",
    "PRODUCT_MOVED",
    "PRODUCT_RESERVED",
    "PRODUCT_RELEASED",
    "INVENTORY_COUNTED",
    "ORDER_CREATED",
    "ORDER_COMPLETED",
)

# Обязательные метрики по заданию (п. 9)
CONSUMER_LAG = Gauge(
    "consumer_lag",
    "Difference between latest offset and committed offset per partition",
    ["topic", "partition", "consumer_group"],
)

EVENTS_PROCESSED_TOTAL = Counter(
    "events_processed_total",
    "Total number of processed warehouse events",
    ["event_type"],
)
for _et in ALL_EVENT_TYPES:
    EVENTS_PROCESSED_TOTAL.labels(event_type=_et)

EVENT_PROCESSING_DURATION = Histogram(
    "event_processing_duration_seconds",
    "Time spent processing a single warehouse event",
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

CASSANDRA_WRITE_ERRORS_TOTAL = Counter(
    "cassandra_write_errors_total",
    "Total number of errors when writing state to Cassandra",
)

# Дополнительные диагностические счётчики
DLQ_EVENTS_TOTAL = Counter(
    "dlq_events_total",
    "Total number of events routed to warehouse-events-dlq",
    ["error_code"],
)

DUPLICATE_EVENTS_SKIPPED_TOTAL = Counter(
    "duplicate_events_skipped_total",
    "Total number of duplicate events skipped by idempotency check",
)

OUT_OF_ORDER_SKIPPED_TOTAL = Counter(
    "out_of_order_events_skipped_total",
    "Total number of out-of-order events ignored by timestamp check",
)
