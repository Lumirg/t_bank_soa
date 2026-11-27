from __future__ import annotations

import io
import json
import struct
import threading
import urllib.request
from typing import Any

import fastavro

MAGIC_BYTE = 0


class DeserializationError(Exception):
    """Ошибка разбора бинарного пакета Avro / Schema Registry."""


class SchemaRegistryDecoder:
    """Декодер Confluent wire format с поддержкой эволюции Avro-схем (Schema Resolution V1 -> V2)."""

    def __init__(self, registry_url: str) -> None:
        self._url = registry_url.rstrip("/")
        self._lock = threading.Lock()
        self._writer_by_id: dict[int, tuple[dict[str, Any], Any, int | None]] = {}
        self._reader_by_subject: dict[str, Any] = {}

    def _get_json(self, path: str) -> Any:
        req = urllib.request.Request(
            f"{self._url}{path}",
            headers={"Accept": "application/vnd.schemaregistry.v1+json"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read())

    def _resolve_subject_version(self, subject: str, schema_id: int) -> int | None:
        try:
            versions = self._get_json(f"/subjects/{subject}/versions")
            for ver in versions:
                meta = self._get_json(f"/subjects/{subject}/versions/{ver}")
                if int(meta.get("id", -1)) == schema_id:
                    return int(meta["version"])
        except Exception:
            return None
        return None

    def _get_writer_schema(self, schema_id: int) -> tuple[dict[str, Any], Any, int | None, bool]:
        with self._lock:
            if schema_id in self._writer_by_id:
                raw_dict, parsed, ver = self._writer_by_id[schema_id]
                return raw_dict, parsed, ver, False

        meta = self._get_json(f"/schemas/ids/{schema_id}")
        raw_dict = json.loads(meta["schema"])
        parsed = fastavro.parse_schema(raw_dict)
        record_name = raw_dict.get("name", "").split(".")[-1]
        ver = self._resolve_subject_version(record_name, schema_id) if record_name else None
        with self._lock:
            self._writer_by_id[schema_id] = (raw_dict, parsed, ver)
        return raw_dict, parsed, ver, True

    def _get_latest_reader_schema(self, subject: str, *, force_refresh: bool = False) -> Any:
        with self._lock:
            if not force_refresh and subject in self._reader_by_subject:
                return self._reader_by_subject[subject]

        meta = self._get_json(f"/subjects/{subject}/versions/latest")
        raw_dict = json.loads(meta["schema"])
        parsed = fastavro.parse_schema(raw_dict)
        with self._lock:
            self._reader_by_subject[subject] = parsed
        return parsed

    def decode(self, raw_bytes: bytes | None) -> tuple[dict[str, Any], int, int]:
        """Возвращает (event_dict, schema_id, schema_version)."""
        if not raw_bytes or len(raw_bytes) < 5:
            raise DeserializationError("Payload is empty or shorter than 5-byte Confluent header")

        magic, schema_id = struct.unpack(">bI", raw_bytes[:5])
        if magic != MAGIC_BYTE:
            raise DeserializationError(f"Invalid magic byte {magic:#x} (expected 0x00)")

        try:
            writer_raw, writer_parsed, reg_version, is_new_writer = self._get_writer_schema(schema_id)
        except Exception as exc:
            raise DeserializationError(f"Failed to load writer schema id={schema_id}: {exc}") from exc

        # Короткое имя записи совпадает с именем subject в Schema Registry (например, ProductReceived)
        record_name = writer_raw.get("name", "").split(".")[-1]
        try:
            reader_parsed = self._get_latest_reader_schema(record_name, force_refresh=is_new_writer)
        except Exception:
            reader_parsed = writer_parsed

        try:
            buf = io.BytesIO(raw_bytes[5:])
            decoded = fastavro.schemaless_reader(buf, writer_parsed, reader_parsed)
        except Exception as exc:
            raise DeserializationError(f"Avro decode error (schema_id={schema_id}): {exc}") from exc

        if not isinstance(decoded, dict):
            raise DeserializationError("Decoded Avro payload is not a record")

        writer_field_names = {f.get("name") for f in writer_raw.get("fields", [])}
        if reg_version is not None:
            schema_version = reg_version
        elif record_name == "ProductReceived":
            schema_version = 2 if "supplier_id" in writer_field_names else 1
        else:
            schema_version = 1

        if record_name == "ProductReceived" and schema_version == 1:
            decoded.setdefault("supplier_id", None)

        return decoded, schema_id, schema_version
