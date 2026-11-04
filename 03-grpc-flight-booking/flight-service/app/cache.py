import json
import os
import time

from redis.sentinel import Sentinel

from app.logging import log

_master = None


def _hosts() -> list[tuple[str, int]]:
    raw = os.environ.get("REDIS_SENTINEL_HOSTS", "redis-sentinel:26379")
    hosts = []
    for item in raw.split(","):
        host, port = item.strip().split(":")
        hosts.append((host, int(port)))
    return hosts


def client():
    global _master
    if _master is not None:
        return _master
    name = os.environ.get("REDIS_MASTER_NAME", "mymaster")
    sentinel = Sentinel(_hosts(), socket_timeout=1, decode_responses=True)
    last_error = None
    for _ in range(30):
        try:
            sentinel.discover_master(name)
            _master = sentinel.master_for(name, decode_responses=True, socket_timeout=1)
            _master.ping()
            return _master
        except Exception as exc:  # noqa: BLE001 — ждём готовности Sentinel
            last_error = exc
            time.sleep(1)
    raise RuntimeError(f"Redis Sentinel is not ready: {last_error}")


def ttl() -> int:
    return int(os.environ.get("CACHE_TTL_SECONDS", "600"))


def get(key: str):
    value = client().get(key)
    if value is None:
        log.info("cache miss", extra={"event": "cache_miss", "cache_key": key})
        return None
    log.info("cache hit", extra={"event": "cache_hit", "cache_key": key})
    return json.loads(value)


def set_value(key: str, value) -> None:
    client().setex(key, ttl(), json.dumps(value, default=str))
    log.info("cache write", extra={"event": "cache_write", "cache_key": key})


def delete(*keys: str) -> None:
    existing = [key for key in keys if key]
    if not existing:
        return
    client().delete(*existing)
    for key in existing:
        log.info("cache invalidate", extra={"event": "cache_invalidate", "cache_key": key})


def flight_key(flight_id: str) -> str:
    return f"flight:{flight_id}"


def search_key(origin: str, destination: str, date: str | None) -> str:
    return f"search:{origin}:{destination}:{date or ''}"
