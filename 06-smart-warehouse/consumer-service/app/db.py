from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import logging
import os
import time
from typing import Any

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, Session
from cassandra.policies import DCAwareRoundRobinPolicy, RetryPolicy
from cassandra.query import BatchStatement, BatchType, SimpleStatement

logger = logging.getLogger("consumer.db")

CL_MAP = {
    "ONE": ConsistencyLevel.ONE,
    "TWO": ConsistencyLevel.TWO,
    "THREE": ConsistencyLevel.THREE,
    "QUORUM": ConsistencyLevel.QUORUM,
    "LOCAL_QUORUM": ConsistencyLevel.LOCAL_QUORUM,
    "ALL": ConsistencyLevel.ALL,
}


def parse_cl(name: str) -> int:
    upper = name.strip().upper()
    if upper not in CL_MAP:
        raise ValueError(f"Unsupported ConsistencyLevel: {name}. Allowed: {', '.join(CL_MAP)}")
    return CL_MAP[upper]


def to_utc_aware(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True)
class OrderItemUDT:
    product_id: str
    zone_id: str
    quantity: int


class WarehouseRepository:
    def __init__(self) -> None:
        hosts = [h.strip() for h in os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(",") if h.strip()]
        self.keyspace = os.getenv("CASSANDRA_KEYSPACE", "warehouse")
        self.local_dc = os.getenv("CASSANDRA_DC", "dc1")
        self.write_cl_name = os.getenv("CASSANDRA_WRITE_CONSISTENCY", "QUORUM").upper()
        self.read_cl_name = os.getenv("CASSANDRA_READ_CONSISTENCY", "QUORUM").upper()
        self.write_cl = parse_cl(self.write_cl_name)
        self.read_cl = parse_cl(self.read_cl_name)
        self._hosts = hosts
        self.cluster: Cluster | None = None
        self.session: Session | None = None
        self._prepared: dict[str, Any] = {}

    def connect(self, retries: int = 30) -> None:
        last_err: Exception | None = None
        for attempt in range(1, retries + 1):
            try:
                cluster = Cluster(
                    contact_points=self._hosts,
                    load_balancing_policy=DCAwareRoundRobinPolicy(local_dc=self.local_dc),
                    default_retry_policy=RetryPolicy(),
                    connect_timeout=10,
                )
                session = cluster.connect(self.keyspace)
                cluster.register_user_type(self.keyspace, "order_item", OrderItemUDT)
                self.cluster = cluster
                self.session = session
                self._prepare_statements()
                logger.info(
                    "Connected to Cassandra cluster hosts=%s keyspace=%s write_cl=%s read_cl=%s",
                    self._hosts,
                    self.keyspace,
                    self.write_cl_name,
                    self.read_cl_name,
                )
                return
            except Exception as exc:
                last_err = exc
                logger.warning("Waiting for Cassandra (%s/%s): %s", attempt, retries, exc)
                time.sleep(2)
        raise RuntimeError(f"Could not connect to Cassandra: {last_err}")

    def close(self) -> None:
        if self.cluster:
            self.cluster.shutdown()

    def _prepare_statements(self) -> None:
        assert self.session is not None
        s = self.session
        self._prepared = {
            "get_processed": s.prepare(
                "SELECT event_id, event_type, outcome, processed_at FROM processed_events WHERE event_id = ?"
            ),
            "ins_processed": s.prepare(
                """
                INSERT INTO processed_events (
                    event_id, event_type, outcome, supplier_id, schema_version,
                    kafka_partition, kafka_offset, processed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """
            ),
            "get_pz": s.prepare(
                """
                SELECT product_id, zone_id, available_quantity, reserved_quantity,
                       supplier_id, last_event_ts, updated_at
                FROM inventory_by_product_zone
                WHERE product_id = ? AND zone_id = ?
                """
            ),
            "get_pz_all_zones": s.prepare(
                """
                SELECT product_id, zone_id, available_quantity, reserved_quantity,
                       supplier_id, last_event_ts, updated_at
                FROM inventory_by_product_zone
                WHERE product_id = ?
                """
            ),
            "upsert_pz": s.prepare(
                """
                INSERT INTO inventory_by_product_zone (
                    product_id, zone_id, available_quantity, reserved_quantity,
                    supplier_id, last_event_ts, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """
            ),
            "get_product": s.prepare(
                """
                SELECT product_id, total_available, total_reserved,
                       supplier_id, last_event_ts, updated_at
                FROM inventory_by_product
                WHERE product_id = ?
                """
            ),
            "upsert_product": s.prepare(
                """
                INSERT INTO inventory_by_product (
                    product_id, total_available, total_reserved,
                    supplier_id, last_event_ts, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """
            ),
            "get_zone": s.prepare(
                """
                SELECT zone_id, product_id, available_quantity, reserved_quantity,
                       supplier_id, last_event_ts, updated_at
                FROM inventory_by_zone
                WHERE zone_id = ?
                """
            ),
            "upsert_zone": s.prepare(
                """
                INSERT INTO inventory_by_zone (
                    zone_id, product_id, available_quantity, reserved_quantity,
                    supplier_id, last_event_ts, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """
            ),
            "get_order": s.prepare(
                """
                SELECT order_id, status, items, last_event_ts, created_at, updated_at
                FROM orders_by_id
                WHERE order_id = ?
                """
            ),
            "upsert_order": s.prepare(
                """
                INSERT INTO orders_by_id (
                    order_id, status, items, last_event_ts, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """
            ),
            "ins_event_audit": s.prepare(
                """
                INSERT INTO events_by_product (
                    product_id, event_ts, event_id, event_type, zone_id, target_zone_id,
                    quantity, supplier_id, schema_version, outcome,
                    kafka_partition, kafka_offset, processed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """
            ),
            "get_events_by_product": s.prepare(
                """
                SELECT product_id, event_ts, event_id, event_type, zone_id, target_zone_id,
                       quantity, supplier_id, schema_version, outcome,
                       kafka_partition, kafka_offset, processed_at
                FROM events_by_product
                WHERE product_id = ?
                LIMIT 50
                """
            ),
        }

    def check_health(self) -> tuple[bool, str]:
        if self.session is None:
            return False, "session not initialized"
        try:
            stmt = SimpleStatement(
                "SELECT zone_id FROM warehouse_zones LIMIT 1",
                consistency_level=self.write_cl,
            )
            self.session.execute(stmt, timeout=1.5)
            return True, "connected"
        except Exception as exc:
            return False, str(exc)

    def _bind(self, name: str, params: tuple[Any, ...], cl: int | None = None):
        bound = self._prepared[name].bind(params)
        if cl is not None:
            bound.consistency_level = cl
        return bound

    def get_processed_event(self, event_id: str) -> Any | None:
        assert self.session is not None
        rows = self.session.execute(self._bind("get_processed", (event_id,), self.read_cl), timeout=5.0)
        return rows.one()

    def get_product_zone(self, product_id: str, zone_id: str, cl: int | None = None) -> Any | None:
        assert self.session is not None
        rows = self.session.execute(self._bind("get_pz", (product_id, zone_id), cl or self.read_cl), timeout=5.0)
        return rows.one()

    def get_product_all_zones(self, product_id: str, cl: int | None = None) -> list[Any]:
        assert self.session is not None
        rows = self.session.execute(self._bind("get_pz_all_zones", (product_id,), cl or self.read_cl), timeout=5.0)
        return list(rows)

    def get_product_total(self, product_id: str, cl: int | None = None) -> Any | None:
        assert self.session is not None
        rows = self.session.execute(self._bind("get_product", (product_id,), cl or self.read_cl), timeout=5.0)
        return rows.one()

    def get_zone_items(self, zone_id: str, cl: int | None = None) -> list[Any]:
        assert self.session is not None
        rows = self.session.execute(self._bind("get_zone", (zone_id,), cl or self.read_cl), timeout=5.0)
        return list(rows)

    def get_order(self, order_id: str, cl: int | None = None) -> Any | None:
        assert self.session is not None
        rows = self.session.execute(self._bind("get_order", (order_id,), cl or self.read_cl), timeout=5.0)
        return rows.one()

    def get_events_by_product(self, product_id: str, cl: int | None = None) -> list[Any]:
        assert self.session is not None
        rows = self.session.execute(self._bind("get_events_by_product", (product_id,), cl or self.read_cl), timeout=5.0)
        return list(rows)

    def new_logged_batch(self) -> BatchStatement:
        return BatchStatement(
            batch_type=BatchType.LOGGED,
            consistency_level=self.write_cl,
        )

    def add_inventory_zone_mutations(
        self,
        batch: BatchStatement,
        *,
        product_id: str,
        zone_id: str,
        available: int,
        reserved: int,
        supplier_id: str | None,
        last_event_ts: datetime,
        now: datetime,
    ) -> None:
        params_pz = (product_id, zone_id, available, reserved, supplier_id, last_event_ts, now)
        params_zp = (zone_id, product_id, available, reserved, supplier_id, last_event_ts, now)
        batch.add(self._prepared["upsert_pz"], params_pz)
        batch.add(self._prepared["upsert_zone"], params_zp)

    def add_inventory_product_mutation(
        self,
        batch: BatchStatement,
        *,
        product_id: str,
        total_available: int,
        total_reserved: int,
        supplier_id: str | None,
        last_event_ts: datetime,
        now: datetime,
    ) -> None:
        batch.add(
            self._prepared["upsert_product"],
            (product_id, total_available, total_reserved, supplier_id, last_event_ts, now),
        )

    def add_order_mutation(
        self,
        batch: BatchStatement,
        *,
        order_id: str,
        status: str,
        items: list[OrderItemUDT],
        last_event_ts: datetime,
        created_at: datetime,
        updated_at: datetime,
    ) -> None:
        batch.add(
            self._prepared["upsert_order"],
            (order_id, status, items, last_event_ts, created_at, updated_at),
        )

    def add_audit_and_processed(
        self,
        batch: BatchStatement,
        *,
        product_id: str | None,
        event_ts: datetime,
        event_id: str,
        event_type: str,
        zone_id: str | None,
        target_zone_id: str | None,
        quantity: int | None,
        supplier_id: str | None,
        schema_version: int,
        outcome: str,
        partition: int,
        offset: int,
        now: datetime,
    ) -> None:
        if product_id:
            batch.add(
                self._prepared["ins_event_audit"],
                (
                    product_id,
                    event_ts,
                    event_id,
                    event_type,
                    zone_id,
                    target_zone_id,
                    quantity,
                    supplier_id,
                    schema_version,
                    outcome,
                    partition,
                    offset,
                    now,
                ),
            )
        batch.add(
            self._prepared["ins_processed"],
            (event_id, event_type, outcome, supplier_id, schema_version, partition, offset, now),
        )

    def execute_batch(self, batch: BatchStatement) -> None:
        assert self.session is not None
        self.session.execute(batch, timeout=10.0)
