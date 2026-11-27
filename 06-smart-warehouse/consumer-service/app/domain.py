from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
import logging
from typing import Any

from cassandra import DriverException

from app.db import OrderItemUDT, WarehouseRepository, to_utc_aware
from app.metrics import CASSANDRA_WRITE_ERRORS_TOTAL

logger = logging.getLogger("consumer.domain")


class ProcessingOutcome(str, Enum):
    APPLIED = "APPLIED"
    DUPLICATE_SKIPPED = "DUPLICATE_SKIPPED"
    OUT_OF_ORDER_SKIPPED = "OUT_OF_ORDER_SKIPPED"


class DomainValidationError(Exception):
    """Бизнес- или валидационная ошибка события (событие отправляется в DLQ)."""

    def __init__(self, code: str, reason: str) -> None:
        super().__init__(reason)
        self.code = code
        self.reason = reason


class StorageTransientError(Exception):
    """Временная ошибка Cassandra (offset НЕ коммитится, событие обрабатывается повторно)."""


def _extract_event_ts(event: dict[str, Any]) -> datetime:
    raw_ts = event.get("timestamp")
    if isinstance(raw_ts, datetime):
        dt = to_utc_aware(raw_ts)
        assert dt is not None
        return dt
    if isinstance(raw_ts, (int, float)):
        ts = float(raw_ts)
        if ts > 1e11:
            ts /= 1000.0
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    raise DomainValidationError("VALIDATION_ERROR", f"Invalid or missing timestamp: {raw_ts!r}")


def _require_non_empty(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DomainValidationError("VALIDATION_ERROR", f"Field '{field}' must be a non-empty string")
    return value.strip()


def _require_positive_int(value: Any, field: str = "quantity") -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise DomainValidationError("VALIDATION_ERROR", f"Invalid {field}: {value} (must be positive)")
    return value


def _max_ts(a: datetime | None, b: datetime) -> datetime:
    a_utc = to_utc_aware(a)
    if a_utc is None or b >= a_utc:
        return b
    return a_utc


class EventProcessor:
    """Детерминированная обработка складских событий с идемпотентностью, проверкой порядка и атомарным LOGGED BATCH."""

    def __init__(self, repo: WarehouseRepository) -> None:
        self._repo = repo

    def process(
        self,
        event: dict[str, Any],
        *,
        schema_version: int,
        partition: int,
        offset: int,
    ) -> ProcessingOutcome:
        event_id = _require_non_empty(event.get("event_id"), "event_id")
        event_type = _require_non_empty(event.get("event_type"), "event_type").upper()
        event_ts = _extract_event_ts(event)
        now = datetime.now(timezone.utc)

        try:
            # Пункт 4: идемпотентность — пропускаем уже обработанные event_id
            already = self._repo.get_processed_event(event_id)
            if already is not None:
                return ProcessingOutcome.DUPLICATE_SKIPPED

            if event_type == "PRODUCT_RECEIVED":
                return self._handle_product_received(event, event_id, event_ts, schema_version, partition, offset, now)
            if event_type == "PRODUCT_SHIPPED":
                return self._handle_product_shipped(event, event_id, event_ts, schema_version, partition, offset, now)
            if event_type == "PRODUCT_MOVED":
                return self._handle_product_moved(event, event_id, event_ts, schema_version, partition, offset, now)
            if event_type == "PRODUCT_RESERVED":
                return self._handle_product_reserved(event, event_id, event_ts, schema_version, partition, offset, now)
            if event_type == "PRODUCT_RELEASED":
                return self._handle_product_released(event, event_id, event_ts, schema_version, partition, offset, now)
            if event_type == "INVENTORY_COUNTED":
                return self._handle_inventory_counted(event, event_id, event_ts, schema_version, partition, offset, now)
            if event_type == "ORDER_CREATED":
                return self._handle_order_created(event, event_id, event_ts, schema_version, partition, offset, now)
            if event_type == "ORDER_COMPLETED":
                return self._handle_order_completed(event, event_id, event_ts, schema_version, partition, offset, now)

            raise DomainValidationError("UNKNOWN_EVENT_TYPE", f"Unsupported event_type: {event_type}")

        except DomainValidationError:
            raise
        except DriverException as exc:
            CASSANDRA_WRITE_ERRORS_TOTAL.inc()
            raise StorageTransientError(f"Cassandra driver error: {exc}") from exc
        except Exception as exc:
            CASSANDRA_WRITE_ERRORS_TOTAL.inc()
            raise StorageTransientError(f"Unexpected storage error: {exc}") from exc

    def _record_out_of_order(
        self,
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
        partition: int,
        offset: int,
        now: datetime,
    ) -> ProcessingOutcome:
        batch = self._repo.new_logged_batch()
        self._repo.add_audit_and_processed(
            batch,
            product_id=product_id,
            event_ts=event_ts,
            event_id=event_id,
            event_type=event_type,
            zone_id=zone_id,
            target_zone_id=target_zone_id,
            quantity=quantity,
            supplier_id=supplier_id,
            schema_version=schema_version,
            outcome=ProcessingOutcome.OUT_OF_ORDER_SKIPPED.value,
            partition=partition,
            offset=offset,
            now=now,
        )
        self._repo.execute_batch(batch)
        return ProcessingOutcome.OUT_OF_ORDER_SKIPPED

    def _is_stale(self, last_ts: datetime | None, event_ts: datetime) -> bool:
        prev = to_utc_aware(last_ts)
        return prev is not None and event_ts < prev

    def _handle_product_received(
        self,
        event: dict[str, Any],
        event_id: str,
        event_ts: datetime,
        schema_version: int,
        partition: int,
        offset: int,
        now: datetime,
    ) -> ProcessingOutcome:
        product_id = _require_non_empty(event.get("product_id"), "product_id")
        zone_id = _require_non_empty(event.get("zone_id"), "zone_id")
        qty = _require_positive_int(event.get("quantity"), "quantity")
        # Пункт 10: явная обработка V1 (supplier_id отсутствует -> None) и V2 (supplier_id из события)
        if schema_version == 1:
            supplier_id = None
        else:
            raw_sup = event.get("supplier_id")
            supplier_id = raw_sup.strip() if isinstance(raw_sup, str) and raw_sup.strip() else None

        pz = self._repo.get_product_zone(product_id, zone_id)
        if pz is not None and self._is_stale(pz.last_event_ts, event_ts):
            return self._record_out_of_order(
                product_id=product_id,
                event_ts=event_ts,
                event_id=event_id,
                event_type="PRODUCT_RECEIVED",
                zone_id=zone_id,
                target_zone_id=None,
                quantity=qty,
                supplier_id=supplier_id,
                schema_version=schema_version,
                partition=partition,
                offset=offset,
                now=now,
            )

        prod = self._repo.get_product_total(product_id)
        new_avail = (pz.available_quantity if pz else 0) + qty
        new_res = pz.reserved_quantity if pz else 0
        total_avail = (prod.total_available if prod else 0) + qty
        total_res = prod.total_reserved if prod else 0

        batch = self._repo.new_logged_batch()
        self._repo.add_inventory_zone_mutations(
            batch,
            product_id=product_id,
            zone_id=zone_id,
            available=new_avail,
            reserved=new_res,
            supplier_id=supplier_id,
            last_event_ts=event_ts,
            now=now,
        )
        self._repo.add_inventory_product_mutation(
            batch,
            product_id=product_id,
            total_available=total_avail,
            total_reserved=total_res,
            supplier_id=supplier_id,
            last_event_ts=_max_ts(prod.last_event_ts if prod else None, event_ts),
            now=now,
        )
        self._repo.add_audit_and_processed(
            batch,
            product_id=product_id,
            event_ts=event_ts,
            event_id=event_id,
            event_type="PRODUCT_RECEIVED",
            zone_id=zone_id,
            target_zone_id=None,
            quantity=qty,
            supplier_id=supplier_id,
            schema_version=schema_version,
            outcome=ProcessingOutcome.APPLIED.value,
            partition=partition,
            offset=offset,
            now=now,
        )
        self._repo.execute_batch(batch)
        return ProcessingOutcome.APPLIED

    def _handle_product_shipped(
        self,
        event: dict[str, Any],
        event_id: str,
        event_ts: datetime,
        schema_version: int,
        partition: int,
        offset: int,
        now: datetime,
    ) -> ProcessingOutcome:
        product_id = _require_non_empty(event.get("product_id"), "product_id")
        zone_id = _require_non_empty(event.get("zone_id"), "zone_id")
        qty = _require_positive_int(event.get("quantity"), "quantity")

        pz = self._repo.get_product_zone(product_id, zone_id)
        if pz is not None and self._is_stale(pz.last_event_ts, event_ts):
            return self._record_out_of_order(
                product_id=product_id,
                event_ts=event_ts,
                event_id=event_id,
                event_type="PRODUCT_SHIPPED",
                zone_id=zone_id,
                target_zone_id=None,
                quantity=qty,
                supplier_id=None,
                schema_version=schema_version,
                partition=partition,
                offset=offset,
                now=now,
            )

        cur_avail = pz.available_quantity if pz else 0
        if cur_avail < qty:
            raise DomainValidationError(
                "INSUFFICIENT_STOCK",
                f"Cannot ship {qty} of {product_id} from {zone_id}: available={cur_avail}",
            )

        prod = self._repo.get_product_total(product_id)
        new_avail = cur_avail - qty
        new_res = pz.reserved_quantity if pz else 0
        total_avail = (prod.total_available if prod else cur_avail) - qty
        total_res = prod.total_reserved if prod else new_res

        batch = self._repo.new_logged_batch()
        self._repo.add_inventory_zone_mutations(
            batch,
            product_id=product_id,
            zone_id=zone_id,
            available=new_avail,
            reserved=new_res,
            supplier_id=pz.supplier_id if pz else None,
            last_event_ts=event_ts,
            now=now,
        )
        self._repo.add_inventory_product_mutation(
            batch,
            product_id=product_id,
            total_available=total_avail,
            total_reserved=total_res,
            supplier_id=prod.supplier_id if prod else None,
            last_event_ts=_max_ts(prod.last_event_ts if prod else None, event_ts),
            now=now,
        )
        self._repo.add_audit_and_processed(
            batch,
            product_id=product_id,
            event_ts=event_ts,
            event_id=event_id,
            event_type="PRODUCT_SHIPPED",
            zone_id=zone_id,
            target_zone_id=None,
            quantity=qty,
            supplier_id=None,
            schema_version=schema_version,
            outcome=ProcessingOutcome.APPLIED.value,
            partition=partition,
            offset=offset,
            now=now,
        )
        self._repo.execute_batch(batch)
        return ProcessingOutcome.APPLIED

    def _handle_product_moved(
        self,
        event: dict[str, Any],
        event_id: str,
        event_ts: datetime,
        schema_version: int,
        partition: int,
        offset: int,
        now: datetime,
    ) -> ProcessingOutcome:
        product_id = _require_non_empty(event.get("product_id"), "product_id")
        from_zone = _require_non_empty(event.get("from_zone_id"), "from_zone_id")
        to_zone = _require_non_empty(event.get("to_zone_id"), "to_zone_id")
        qty = _require_positive_int(event.get("quantity"), "quantity")
        if from_zone == to_zone:
            raise DomainValidationError("VALIDATION_ERROR", f"from_zone_id and to_zone_id must differ ({from_zone})")

        pz_from = self._repo.get_product_zone(product_id, from_zone)
        pz_to = self._repo.get_product_zone(product_id, to_zone)

        if (pz_from is not None and self._is_stale(pz_from.last_event_ts, event_ts)) or (
            pz_to is not None and self._is_stale(pz_to.last_event_ts, event_ts)
        ):
            return self._record_out_of_order(
                product_id=product_id,
                event_ts=event_ts,
                event_id=event_id,
                event_type="PRODUCT_MOVED",
                zone_id=from_zone,
                target_zone_id=to_zone,
                quantity=qty,
                supplier_id=None,
                schema_version=schema_version,
                partition=partition,
                offset=offset,
                now=now,
            )

        cur_from_avail = pz_from.available_quantity if pz_from else 0
        if cur_from_avail < qty:
            raise DomainValidationError(
                "INSUFFICIENT_STOCK",
                f"Cannot move {qty} of {product_id} from {from_zone}: available={cur_from_avail}",
            )

        prod = self._repo.get_product_total(product_id)
        sup_from = pz_from.supplier_id if pz_from else None
        sup_to = pz_to.supplier_id if (pz_to and pz_to.supplier_id) else sup_from

        batch = self._repo.new_logged_batch()
        self._repo.add_inventory_zone_mutations(
            batch,
            product_id=product_id,
            zone_id=from_zone,
            available=cur_from_avail - qty,
            reserved=pz_from.reserved_quantity if pz_from else 0,
            supplier_id=sup_from,
            last_event_ts=event_ts,
            now=now,
        )
        self._repo.add_inventory_zone_mutations(
            batch,
            product_id=product_id,
            zone_id=to_zone,
            available=(pz_to.available_quantity if pz_to else 0) + qty,
            reserved=pz_to.reserved_quantity if pz_to else 0,
            supplier_id=sup_to,
            last_event_ts=event_ts,
            now=now,
        )
        if prod is not None:
            self._repo.add_inventory_product_mutation(
                batch,
                product_id=product_id,
                total_available=prod.total_available,
                total_reserved=prod.total_reserved,
                supplier_id=prod.supplier_id,
                last_event_ts=_max_ts(prod.last_event_ts, event_ts),
                now=now,
            )
        self._repo.add_audit_and_processed(
            batch,
            product_id=product_id,
            event_ts=event_ts,
            event_id=event_id,
            event_type="PRODUCT_MOVED",
            zone_id=from_zone,
            target_zone_id=to_zone,
            quantity=qty,
            supplier_id=None,
            schema_version=schema_version,
            outcome=ProcessingOutcome.APPLIED.value,
            partition=partition,
            offset=offset,
            now=now,
        )
        self._repo.execute_batch(batch)
        return ProcessingOutcome.APPLIED

    def _handle_product_reserved(
        self,
        event: dict[str, Any],
        event_id: str,
        event_ts: datetime,
        schema_version: int,
        partition: int,
        offset: int,
        now: datetime,
    ) -> ProcessingOutcome:
        product_id = _require_non_empty(event.get("product_id"), "product_id")
        zone_id = _require_non_empty(event.get("zone_id"), "zone_id")
        qty = _require_positive_int(event.get("quantity"), "quantity")

        pz = self._repo.get_product_zone(product_id, zone_id)
        if pz is not None and self._is_stale(pz.last_event_ts, event_ts):
            return self._record_out_of_order(
                product_id=product_id,
                event_ts=event_ts,
                event_id=event_id,
                event_type="PRODUCT_RESERVED",
                zone_id=zone_id,
                target_zone_id=None,
                quantity=qty,
                supplier_id=None,
                schema_version=schema_version,
                partition=partition,
                offset=offset,
                now=now,
            )

        cur_avail = pz.available_quantity if pz else 0
        if cur_avail < qty:
            raise DomainValidationError(
                "INSUFFICIENT_STOCK",
                f"Cannot reserve {qty} of {product_id} in {zone_id}: available={cur_avail}",
            )

        cur_res = pz.reserved_quantity if pz else 0
        prod = self._repo.get_product_total(product_id)

        batch = self._repo.new_logged_batch()
        self._repo.add_inventory_zone_mutations(
            batch,
            product_id=product_id,
            zone_id=zone_id,
            available=cur_avail - qty,
            reserved=cur_res + qty,
            supplier_id=pz.supplier_id if pz else None,
            last_event_ts=event_ts,
            now=now,
        )
        self._repo.add_inventory_product_mutation(
            batch,
            product_id=product_id,
            total_available=(prod.total_available if prod else cur_avail) - qty,
            total_reserved=(prod.total_reserved if prod else cur_res) + qty,
            supplier_id=prod.supplier_id if prod else None,
            last_event_ts=_max_ts(prod.last_event_ts if prod else None, event_ts),
            now=now,
        )
        self._repo.add_audit_and_processed(
            batch,
            product_id=product_id,
            event_ts=event_ts,
            event_id=event_id,
            event_type="PRODUCT_RESERVED",
            zone_id=zone_id,
            target_zone_id=None,
            quantity=qty,
            supplier_id=None,
            schema_version=schema_version,
            outcome=ProcessingOutcome.APPLIED.value,
            partition=partition,
            offset=offset,
            now=now,
        )
        self._repo.execute_batch(batch)
        return ProcessingOutcome.APPLIED

    def _handle_product_released(
        self,
        event: dict[str, Any],
        event_id: str,
        event_ts: datetime,
        schema_version: int,
        partition: int,
        offset: int,
        now: datetime,
    ) -> ProcessingOutcome:
        product_id = _require_non_empty(event.get("product_id"), "product_id")
        zone_id = _require_non_empty(event.get("zone_id"), "zone_id")
        qty = _require_positive_int(event.get("quantity"), "quantity")

        pz = self._repo.get_product_zone(product_id, zone_id)
        if pz is not None and self._is_stale(pz.last_event_ts, event_ts):
            return self._record_out_of_order(
                product_id=product_id,
                event_ts=event_ts,
                event_id=event_id,
                event_type="PRODUCT_RELEASED",
                zone_id=zone_id,
                target_zone_id=None,
                quantity=qty,
                supplier_id=None,
                schema_version=schema_version,
                partition=partition,
                offset=offset,
                now=now,
            )

        cur_res = pz.reserved_quantity if pz else 0
        if cur_res < qty:
            raise DomainValidationError(
                "INSUFFICIENT_RESERVED",
                f"Cannot release {qty} of {product_id} in {zone_id}: reserved={cur_res}",
            )

        cur_avail = pz.available_quantity if pz else 0
        prod = self._repo.get_product_total(product_id)

        batch = self._repo.new_logged_batch()
        self._repo.add_inventory_zone_mutations(
            batch,
            product_id=product_id,
            zone_id=zone_id,
            available=cur_avail + qty,
            reserved=cur_res - qty,
            supplier_id=pz.supplier_id if pz else None,
            last_event_ts=event_ts,
            now=now,
        )
        self._repo.add_inventory_product_mutation(
            batch,
            product_id=product_id,
            total_available=(prod.total_available if prod else cur_avail) + qty,
            total_reserved=(prod.total_reserved if prod else cur_res) - qty,
            supplier_id=prod.supplier_id if prod else None,
            last_event_ts=_max_ts(prod.last_event_ts if prod else None, event_ts),
            now=now,
        )
        self._repo.add_audit_and_processed(
            batch,
            product_id=product_id,
            event_ts=event_ts,
            event_id=event_id,
            event_type="PRODUCT_RELEASED",
            zone_id=zone_id,
            target_zone_id=None,
            quantity=qty,
            supplier_id=None,
            schema_version=schema_version,
            outcome=ProcessingOutcome.APPLIED.value,
            partition=partition,
            offset=offset,
            now=now,
        )
        self._repo.execute_batch(batch)
        return ProcessingOutcome.APPLIED

    def _handle_inventory_counted(
        self,
        event: dict[str, Any],
        event_id: str,
        event_ts: datetime,
        schema_version: int,
        partition: int,
        offset: int,
        now: datetime,
    ) -> ProcessingOutcome:
        product_id = _require_non_empty(event.get("product_id"), "product_id")
        zone_id = _require_non_empty(event.get("zone_id"), "zone_id")
        counted = event.get("counted_quantity")
        if not isinstance(counted, int) or isinstance(counted, bool) or counted < 0:
            raise DomainValidationError("VALIDATION_ERROR", f"Invalid counted_quantity: {counted} (must be >= 0)")

        pz = self._repo.get_product_zone(product_id, zone_id)
        if pz is not None and self._is_stale(pz.last_event_ts, event_ts):
            return self._record_out_of_order(
                product_id=product_id,
                event_ts=event_ts,
                event_id=event_id,
                event_type="INVENTORY_COUNTED",
                zone_id=zone_id,
                target_zone_id=None,
                quantity=counted,
                supplier_id=None,
                schema_version=schema_version,
                partition=partition,
                offset=offset,
                now=now,
            )

        cur_avail = pz.available_quantity if pz else 0
        cur_res = pz.reserved_quantity if pz else 0
        delta = counted - cur_avail
        prod = self._repo.get_product_total(product_id)
        total_avail = (prod.total_available if prod else cur_avail) + delta
        total_res = prod.total_reserved if prod else cur_res

        batch = self._repo.new_logged_batch()
        self._repo.add_inventory_zone_mutations(
            batch,
            product_id=product_id,
            zone_id=zone_id,
            available=counted,
            reserved=cur_res,
            supplier_id=pz.supplier_id if pz else None,
            last_event_ts=event_ts,
            now=now,
        )
        self._repo.add_inventory_product_mutation(
            batch,
            product_id=product_id,
            total_available=total_avail,
            total_reserved=total_res,
            supplier_id=prod.supplier_id if prod else None,
            last_event_ts=_max_ts(prod.last_event_ts if prod else None, event_ts),
            now=now,
        )
        self._repo.add_audit_and_processed(
            batch,
            product_id=product_id,
            event_ts=event_ts,
            event_id=event_id,
            event_type="INVENTORY_COUNTED",
            zone_id=zone_id,
            target_zone_id=None,
            quantity=counted,
            supplier_id=None,
            schema_version=schema_version,
            outcome=ProcessingOutcome.APPLIED.value,
            partition=partition,
            offset=offset,
            now=now,
        )
        self._repo.execute_batch(batch)
        return ProcessingOutcome.APPLIED

    def _handle_order_created(
        self,
        event: dict[str, Any],
        event_id: str,
        event_ts: datetime,
        schema_version: int,
        partition: int,
        offset: int,
        now: datetime,
    ) -> ProcessingOutcome:
        order_id = _require_non_empty(event.get("order_id"), "order_id")
        raw_items = event.get("items")
        if not isinstance(raw_items, list) or len(raw_items) == 0:
            raise DomainValidationError("VALIDATION_ERROR", "ORDER_CREATED requires at least one item")

        existing_order = self._repo.get_order(order_id)
        if existing_order is not None:
            raise DomainValidationError("ORDER_ALREADY_EXISTS", f"Order {order_id} already exists")

        zone_state: dict[tuple[str, str], dict[str, Any]] = {}
        prod_state: dict[str, dict[str, Any]] = {}
        allocated_items: list[OrderItemUDT] = []

        def ensure_product(pid: str) -> dict[str, Any]:
            if pid not in prod_state:
                p_row = self._repo.get_product_total(pid)
                prod_state[pid] = {
                    "avail": p_row.total_available if p_row else 0,
                    "res": p_row.total_reserved if p_row else 0,
                    "supplier_id": p_row.supplier_id if p_row else None,
                    "last_ts": p_row.last_event_ts if p_row else None,
                }
            return prod_state[pid]

        def ensure_zone(pid: str, zid: str) -> dict[str, Any]:
            if (pid, zid) not in zone_state:
                z_row = self._repo.get_product_zone(pid, zid)
                zone_state[(pid, zid)] = {
                    "avail": z_row.available_quantity if z_row else 0,
                    "res": z_row.reserved_quantity if z_row else 0,
                    "supplier_id": z_row.supplier_id if z_row else None,
                    "last_ts": z_row.last_event_ts if z_row else None,
                }
            return zone_state[(pid, zid)]

        for item in raw_items:
            pid = _require_non_empty(item.get("product_id"), "item.product_id")
            qty = _require_positive_int(item.get("quantity"), "item.quantity")
            specified_zone = item.get("zone_id")
            p_st = ensure_product(pid)

            if isinstance(specified_zone, str) and specified_zone.strip():
                zid = specified_zone.strip()
                z_st = ensure_zone(pid, zid)
                if z_st["avail"] < qty:
                    raise DomainValidationError(
                        "INSUFFICIENT_STOCK",
                        f"Order {order_id}: insufficient {pid} in {zid} (need {qty}, available={z_st['avail']})",
                    )
                z_st["avail"] -= qty
                z_st["res"] += qty
                p_st["avail"] -= qty
                p_st["res"] += qty
                allocated_items.append(OrderItemUDT(product_id=pid, zone_id=zid, quantity=qty))
            else:
                # Если зона не указана в заказе — подбираем зоны с наибольшим доступным остатком детерминированно
                for z_row in self._repo.get_product_all_zones(pid):
                    ensure_zone(pid, z_row.zone_id)
                candidates = sorted(
                    [(zid, st) for (p, zid), st in zone_state.items() if p == pid and st["avail"] > 0],
                    key=lambda pair: (-pair[1]["avail"], pair[0]),
                )
                need = qty
                for zid, z_st in candidates:
                    if need == 0:
                        break
                    take = min(need, z_st["avail"])
                    z_st["avail"] -= take
                    z_st["res"] += take
                    p_st["avail"] -= take
                    p_st["res"] += take
                    need -= take
                    allocated_items.append(OrderItemUDT(product_id=pid, zone_id=zid, quantity=take))
                if need > 0:
                    raise DomainValidationError(
                        "INSUFFICIENT_STOCK",
                        f"Order {order_id}: insufficient total {pid} across zones (short by {need})",
                    )

        batch = self._repo.new_logged_batch()
        self._repo.add_order_mutation(
            batch,
            order_id=order_id,
            status="CREATED",
            items=allocated_items,
            last_event_ts=event_ts,
            created_at=now,
            updated_at=now,
        )
        for (pid, zid), z_st in zone_state.items():
            self._repo.add_inventory_zone_mutations(
                batch,
                product_id=pid,
                zone_id=zid,
                available=z_st["avail"],
                reserved=z_st["res"],
                supplier_id=z_st["supplier_id"],
                last_event_ts=_max_ts(z_st["last_ts"], event_ts),
                now=now,
            )
        for pid, p_st in prod_state.items():
            self._repo.add_inventory_product_mutation(
                batch,
                product_id=pid,
                total_available=p_st["avail"],
                total_reserved=p_st["res"],
                supplier_id=p_st["supplier_id"],
                last_event_ts=_max_ts(p_st["last_ts"], event_ts),
                now=now,
            )

        first_item = allocated_items[0]
        self._repo.add_audit_and_processed(
            batch,
            product_id=first_item.product_id,
            event_ts=event_ts,
            event_id=event_id,
            event_type="ORDER_CREATED",
            zone_id=first_item.zone_id,
            target_zone_id=order_id,
            quantity=sum(i.quantity for i in allocated_items),
            supplier_id=None,
            schema_version=schema_version,
            outcome=ProcessingOutcome.APPLIED.value,
            partition=partition,
            offset=offset,
            now=now,
        )
        self._repo.execute_batch(batch)
        return ProcessingOutcome.APPLIED

    def _handle_order_completed(
        self,
        event: dict[str, Any],
        event_id: str,
        event_ts: datetime,
        schema_version: int,
        partition: int,
        offset: int,
        now: datetime,
    ) -> ProcessingOutcome:
        order_id = _require_non_empty(event.get("order_id"), "order_id")
        order = self._repo.get_order(order_id)
        if order is None:
            raise DomainValidationError("ORDER_NOT_FOUND", f"Order {order_id} does not exist")
        if self._is_stale(order.last_event_ts, event_ts):
            return self._record_out_of_order(
                product_id=None,
                event_ts=event_ts,
                event_id=event_id,
                event_type="ORDER_COMPLETED",
                zone_id=None,
                target_zone_id=order_id,
                quantity=None,
                supplier_id=None,
                schema_version=schema_version,
                partition=partition,
                offset=offset,
                now=now,
            )
        if order.status != "CREATED":
            raise DomainValidationError(
                "INVALID_ORDER_STATE",
                f"Order {order_id} cannot be completed from status={order.status}",
            )

        zone_state: dict[tuple[str, str], dict[str, Any]] = {}
        prod_state: dict[str, dict[str, Any]] = {}
        order_items = [OrderItemUDT(i.product_id, i.zone_id, i.quantity) for i in (order.items or [])]

        for item in order_items:
            if (item.product_id, item.zone_id) not in zone_state:
                z_row = self._repo.get_product_zone(item.product_id, item.zone_id)
                zone_state[(item.product_id, item.zone_id)] = {
                    "avail": z_row.available_quantity if z_row else 0,
                    "res": z_row.reserved_quantity if z_row else 0,
                    "supplier_id": z_row.supplier_id if z_row else None,
                    "last_ts": z_row.last_event_ts if z_row else None,
                }
            if item.product_id not in prod_state:
                p_row = self._repo.get_product_total(item.product_id)
                prod_state[item.product_id] = {
                    "avail": p_row.total_available if p_row else 0,
                    "res": p_row.total_reserved if p_row else 0,
                    "supplier_id": p_row.supplier_id if p_row else None,
                    "last_ts": p_row.last_event_ts if p_row else None,
                }

            z_st = zone_state[(item.product_id, item.zone_id)]
            p_st = prod_state[item.product_id]
            if z_st["res"] < item.quantity:
                raise DomainValidationError(
                    "INSUFFICIENT_RESERVED",
                    f"Order {order_id}: reserved={z_st['res']} < {item.quantity} for {item.product_id} in {item.zone_id}",
                )
            # available_quantity НЕ меняется — товар уже был вычтен из available при резервировании
            z_st["res"] -= item.quantity
            p_st["res"] -= item.quantity

        batch = self._repo.new_logged_batch()
        self._repo.add_order_mutation(
            batch,
            order_id=order_id,
            status="COMPLETED",
            items=order_items,
            last_event_ts=event_ts,
            created_at=to_utc_aware(order.created_at) or now,
            updated_at=now,
        )
        for (pid, zid), z_st in zone_state.items():
            self._repo.add_inventory_zone_mutations(
                batch,
                product_id=pid,
                zone_id=zid,
                available=z_st["avail"],
                reserved=z_st["res"],
                supplier_id=z_st["supplier_id"],
                last_event_ts=_max_ts(z_st["last_ts"], event_ts),
                now=now,
            )
        for pid, p_st in prod_state.items():
            self._repo.add_inventory_product_mutation(
                batch,
                product_id=pid,
                total_available=p_st["avail"],
                total_reserved=p_st["res"],
                supplier_id=p_st["supplier_id"],
                last_event_ts=_max_ts(p_st["last_ts"], event_ts),
                now=now,
            )

        first_pid = order_items[0].product_id if order_items else None
        first_zid = order_items[0].zone_id if order_items else None
        self._repo.add_audit_and_processed(
            batch,
            product_id=first_pid,
            event_ts=event_ts,
            event_id=event_id,
            event_type="ORDER_COMPLETED",
            zone_id=first_zid,
            target_zone_id=order_id,
            quantity=sum(i.quantity for i in order_items),
            supplier_id=None,
            schema_version=schema_version,
            outcome=ProcessingOutcome.APPLIED.value,
            partition=partition,
            offset=offset,
            now=now,
        )
        self._repo.execute_batch(batch)
        return ProcessingOutcome.APPLIED
