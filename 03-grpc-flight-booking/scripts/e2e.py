#!/usr/bin/env python3
"""Сценарий защиты: REST Booking Service + проверки кэша и circuit breaker."""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BASE = "http://localhost:8081"
ROOT = Path(__file__).resolve().parents[1]
SU1234 = "11111111-1111-1111-1111-111111111111"
TINY = "66666666-6666-6666-6666-666666666666"
USER = "99999999-9999-9999-9999-999999999999"
MISSING = "00000000-0000-0000-0000-000000000000"


def compose(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )


def request(method: str, path: str, body: dict | None = None, query: dict | None = None):
    url = BASE + path
    if query:
        url += "?" + urllib.parse.urlencode(query)
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            raw = response.read()
            payload = json.loads(raw) if raw else {}
            return response.status, payload
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        if not raw:
            return exc.code, {}
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"message": raw.decode(errors="replace")}


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise SystemExit(f"FAIL: {message}")
    print(f"OK  {message}")


def wait_health(url: str, attempts: int = 40) -> None:
    for _ in range(attempts):
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                if response.status == 200:
                    return
        except Exception:
            time.sleep(1)
    raise SystemExit(f"FAIL: {url} is not healthy")


def reset_demo_data() -> None:
    """Сбрасывает сиды и тестовые брони — e2e можно гонять повторно без compose down -v."""
    flight_sql = """
    DELETE FROM seat_reservations;
    UPDATE flights SET available_seats = total_seats;
    """
    booking_sql = f"DELETE FROM bookings WHERE user_id = '{USER}';"
    for service, user, db, sql in (
        ("postgres-flight", "flights", "flights", flight_sql),
        ("postgres-booking", "bookings", "bookings", booking_sql),
    ):
        result = compose("exec", "-T", service, "psql", "-U", user, "-d", db, "-c", sql)
        if result.returncode != 0:
            raise SystemExit(f"FAIL: reset {service}: {result.stderr.strip()}")
    restarted = compose("restart", "booking-service")
    if restarted.returncode != 0:
        raise SystemExit(f"FAIL: restart booking-service: {restarted.stderr.strip()}")
    wait_health(BASE + "/health")


def main() -> None:
    if "--fresh" in sys.argv:
        down = compose("down", "-v")
        if down.returncode != 0:
            raise SystemExit(f"FAIL: compose down: {down.stderr.strip()}")
        up = compose("up", "--build", "-d")
        if up.returncode != 0:
            raise SystemExit(f"FAIL: compose up: {up.stderr.strip()}")
        wait_health("http://localhost:8082/health", attempts=60)
    wait_health(BASE + "/health")
    reset_demo_data()
    status, body = request("GET", "/health")
    expect(status == 200 and body == {"status": "ok"}, "health")

    status, body = request("GET", "/flights", query={"origin": "SVO", "destination": "LED", "date": "2026-04-01"})
    expect(status == 200, "search flights")
    ids = {item["id"] for item in body["items"]}
    expect(SU1234 in ids, "seed SU1234 is searchable")
    expect("55555555-5555-5555-5555-555555555555" not in ids, "cancelled flight is hidden")
    expect(all(item["status"] == "SCHEDULED" for item in body["items"]), "search returns SCHEDULED only")

    status, body = request("GET", f"/flights/{SU1234}")
    expect(status == 200 and body["flight_number"] == "SU1234", "get flight")
    expect(body["price"] == 4500, "flight price snapshot source")
    request("GET", f"/flights/{SU1234}")

    status, body = request("GET", f"/flights/{MISSING}")
    expect(status == 404 and body["error_code"] == "FLIGHT_NOT_FOUND", "missing flight is 404")

    booking_body = {
        "user_id": USER,
        "flight_id": SU1234,
        "passenger_name": "Ivan Petrov",
        "passenger_email": "ivan@example.com",
        "seat_count": 2,
    }
    status, booking = request("POST", "/bookings", booking_body)
    expect(status == 201, "create booking")
    expect(booking["status"] == "CONFIRMED", "booking confirmed")
    expect(booking["total_price"] == 9000, "total_price = 2 * 4500")
    expect(booking["unit_price"] == 4500, "price snapshot")
    booking_id = booking["id"]

    status, again = request("GET", f"/bookings/{booking_id}")
    expect(status == 200 and again["id"] == booking_id, "get booking")

    status, listed = request("GET", "/bookings", query={"user_id": USER})
    expect(status == 200 and any(item["id"] == booking_id for item in listed["items"]), "list bookings")

    status, flight = request("GET", f"/flights/{SU1234}")
    expect(flight["available_seats"] == 178, "reserve decreased available_seats")

    status, cancelled = request("POST", f"/bookings/{booking_id}/cancel")
    expect(status == 200 and cancelled["status"] == "CANCELLED", "cancel booking")
    status, flight = request("GET", f"/flights/{SU1234}")
    expect(flight["available_seats"] == 180, "release restored seats")

    status, body = request("POST", f"/bookings/{booking_id}/cancel")
    expect(status == 409 and body["error_code"] == "BOOKING_NOT_CONFIRMED", "second cancel rejected")

    first = {
        "user_id": USER,
        "flight_id": TINY,
        "passenger_name": "Anna",
        "passenger_email": "anna@example.com",
        "seat_count": 2,
    }
    status, tiny_booking = request("POST", "/bookings", first)
    expect(status == 201, "tiny flight booked out")
    status, body = request("POST", "/bookings", {**first, "passenger_email": "other@example.com", "seat_count": 1})
    expect(status == 409 and body["error_code"] == "NOT_ENOUGH_SEATS", "resource exhausted mapped to 409")

    status, body = request("GET", "/bookings/not-a-uuid")
    expect(status == 400 and body["error_code"] == "VALIDATION_ERROR", "invalid uuid")

    code = compose(
        "exec",
        "-T",
        "flight-service",
        "python",
        "-c",
        "import grpc; from flight.v1 import flight_pb2, flight_pb2_grpc; "
        "s=flight_pb2_grpc.FlightServiceStub(grpc.insecure_channel('127.0.0.1:50051')); "
        "req=flight_pb2.GetFlightRequest(id='11111111-1111-1111-1111-111111111111');\n"
        "try:\n"
        "    s.GetFlight(req, timeout=3)\n"
        "    print('UNEXPECTED_SUCCESS')\n"
        "except grpc.RpcError as exc:\n"
        "    print(exc.code().name)\n",
    )
    expect(code.returncode == 0 and "UNAUTHENTICATED" in code.stdout, "grpc without api key is UNAUTHENTICATED")

    logs = compose("logs", "flight-service")
    expect("cache_hit" in logs.stdout and "cache_miss" in logs.stdout, "cache hit/miss logs")

    stopped = compose("stop", "flight-service")
    expect(stopped.returncode == 0, "stop flight-service")
    codes = []
    for _ in range(6):
        status, body = request("GET", f"/flights/{SU1234}")
        codes.append((status, body.get("error_code")))
    expect(any(code == 503 for code, _ in codes), "unavailable mapped to 503")
    expect(codes[-1] == (503, "FLIGHT_SERVICE_UNAVAILABLE"), "circuit open returns 503")

    started = compose("start", "flight-service")
    expect(started.returncode == 0, "start flight-service")
    wait_health("http://localhost:8082/health", attempts=40)
    recovered = False
    for _ in range(25):
        status, body = request("GET", f"/flights/{SU1234}")
        if status == 200 and body.get("id") == SU1234:
            recovered = True
            break
        time.sleep(2)
    expect(recovered, "circuit closed after probe")

    print("ALL PASSED")


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
