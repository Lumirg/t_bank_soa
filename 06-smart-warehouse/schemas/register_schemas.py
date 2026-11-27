#!/usr/bin/env python3
"""Автоматическая регистрация Avro-схем в Schema Registry с проверкой BACKWARD-совместимости."""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8085").rstrip("/")
SCHEMAS_DIR = Path(os.getenv("SCHEMAS_DIR", "/schemas"))

HEADERS = {
    "Content-Type": "application/vnd.schemaregistry.v1+json",
    "Accept": "application/vnd.schemaregistry.v1+json",
}


def sr_request(method: str, path: str, payload: dict | None = None) -> dict | list:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(f"{REGISTRY_URL}{path}", data=data, headers=HEADERS, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = resp.read()
        return json.loads(raw) if raw else {}


def wait_registry(attempts: int = 60) -> None:
    for i in range(1, attempts + 1):
        try:
            sr_request("GET", "/subjects")
            print(f"[schema-init] Schema Registry is ready at {REGISTRY_URL}")
            return
        except Exception as exc:
            print(f"[schema-init] Waiting for Schema Registry ({i}/{attempts}): {exc}")
            time.sleep(2)
    raise SystemExit("[schema-init] Schema Registry did not become ready")


def register_schema(subject: str, schema_file: Path, check_compat: bool = False) -> int:
    schema_str = json.dumps(json.loads(schema_file.read_text(encoding="utf-8")))
    if check_compat:
        compat = sr_request(
            "POST",
            f"/compatibility/subjects/{subject}/versions/latest",
            {"schemaType": "AVRO", "schema": schema_str},
        )
        if not compat.get("is_compatible", False):
            raise SystemExit(
                f"[schema-init] Incompatible schema {schema_file.name} for subject {subject}: {compat}"
            )
        print(f"[schema-init] Compatibility check PASSED (BACKWARD) for {subject} <- {schema_file.name}")

    res = sr_request(
        "POST",
        f"/subjects/{subject}/versions",
        {"schemaType": "AVRO", "schema": schema_str},
    )
    schema_id = int(res["id"])
    print(f"[schema-init] Registered {subject} from {schema_file.name} -> schema_id={schema_id}")
    return schema_id


def main() -> None:
    wait_registry()

    sr_request("PUT", "/config", {"compatibility": "BACKWARD"})
    print("[schema-init] Global compatibility set to BACKWARD")

    # Эволюция схемы ProductReceived: V1 -> проверка BACKWARD -> V2
    register_schema("ProductReceived", SCHEMAS_DIR / "ProductReceived_v1.avsc", check_compat=False)
    sr_request("PUT", "/config/ProductReceived", {"compatibility": "BACKWARD"})
    register_schema("ProductReceived", SCHEMAS_DIR / "ProductReceived_v2.avsc", check_compat=True)

    versions = sr_request("GET", "/subjects/ProductReceived/versions")
    print(f"[schema-init] Subject ProductReceived versions in registry: {versions}")

    other_subjects = [
        ("ProductShipped", "ProductShipped_v1.avsc"),
        ("ProductMoved", "ProductMoved_v1.avsc"),
        ("ProductReserved", "ProductReserved_v1.avsc"),
        ("ProductReleased", "ProductReleased_v1.avsc"),
        ("InventoryCounted", "InventoryCounted_v1.avsc"),
        ("OrderCreated", "OrderCreated_v1.avsc"),
        ("OrderCompleted", "OrderCompleted_v1.avsc"),
    ]
    for subject, filename in other_subjects:
        register_schema(subject, SCHEMAS_DIR / filename, check_compat=False)

    print("[schema-init] All Avro schemas registered successfully.")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.HTTPError as exc:
        body = exc.read().decode(errors="replace")
        print(f"[schema-init] HTTP error {exc.code}: {body}", file=sys.stderr)
        raise SystemExit(1)
