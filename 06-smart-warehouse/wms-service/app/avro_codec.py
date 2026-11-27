from __future__ import annotations

import io
import json
import struct
import threading
import urllib.request
from typing import Any

import fastavro

MAGIC_BYTE = 0

EVENT_SUBJECTS = {
    "PRODUCT_RECEIVED": "ProductReceived",
    "PRODUCT_SHIPPED": "ProductShipped",
    "PRODUCT_MOVED": "ProductMoved",
    "PRODUCT_RESERVED": "ProductReserved",
    "PRODUCT_RELEASED": "ProductReleased",
    "INVENTORY_COUNTED": "InventoryCounted",
    "ORDER_CREATED": "OrderCreated",
    "ORDER_COMPLETED": "OrderCompleted",
}


class SchemaRegistryCodec:
    """Confluent-совместимый Avro-сериализатор (0x00 + 4-byte schema_id + Avro binary)."""

    def __init__(self, registry_url: str) -> None:
        self._url = registry_url.rstrip("/")
        self._lock = threading.Lock()
        self._cache: dict[tuple[str, int | str], tuple[int, Any, int]] = {}

    def _get_json(self, path: str) -> Any:
        req = urllib.request.Request(
            f"{self._url}{path}",
            headers={"Accept": "application/vnd.schemaregistry.v1+json"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read())

    def get_schema(self, subject: str, version: int | str = "latest") -> tuple[int, Any, int]:
        if isinstance(version, int):
            key = (subject, version)
            with self._lock:
                if key in self._cache:
                    return self._cache[key]

        meta = self._get_json(f"/subjects/{subject}/versions/{version}")
        schema_id = int(meta["id"])
        resolved_version = int(meta["version"])
        with self._lock:
            cached = self._cache.get((subject, resolved_version))
            if cached is not None:
                return cached
        parsed = fastavro.parse_schema(json.loads(meta["schema"]))

        with self._lock:
            self._cache[(subject, resolved_version)] = (schema_id, parsed, resolved_version)
        return schema_id, parsed, resolved_version

    def encode(
        self,
        event_type: str,
        payload: dict[str, Any],
        version: int | str = "latest",
    ) -> tuple[bytes, int, int]:
        subject = EVENT_SUBJECTS.get(event_type)
        if not subject:
            raise ValueError(f"Unsupported event_type: {event_type}")

        schema_id, parsed_schema, resolved_version = self.get_schema(subject, version)
        buf = io.BytesIO()
        buf.write(struct.pack(">bI", MAGIC_BYTE, schema_id))
        fastavro.schemaless_writer(buf, parsed_schema, payload)
        return buf.getvalue(), schema_id, resolved_version

    def check_health(self) -> bool:
        try:
            self._get_json("/subjects")
            return True
        except Exception:
            return False

    def list_subjects_info(self) -> dict[str, Any]:
        subjects = self._get_json("/subjects")
        result: dict[str, Any] = {}
        for subj in sorted(subjects):
            versions = self._get_json(f"/subjects/{subj}/versions")
            result[subj] = [
                self._get_json(f"/subjects/{subj}/versions/{v}") for v in versions
            ]
        return result
