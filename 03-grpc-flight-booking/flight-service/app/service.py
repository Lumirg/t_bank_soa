import uuid
from datetime import datetime, timezone
from decimal import Decimal

import grpc
from google.protobuf.timestamp_pb2 import Timestamp
from psycopg.errors import UniqueViolation

from app import cache
from app.db import transaction
from app.logging import log
from flight.v1 import flight_pb2, flight_pb2_grpc

FLIGHT_SELECT = """
SELECT f.id, f.flight_number, a.iata_code AS airline_code, a.name AS airline_name,
       f.origin, f.destination, f.departure_time, f.arrival_time,
       f.total_seats, f.available_seats, f.price, f.status::text AS status,
       f.departure_date
FROM flights f
JOIN airlines a ON a.id = f.airline_id
"""

STATUS_TO_PROTO = {
    "SCHEDULED": flight_pb2.FLIGHT_STATUS_SCHEDULED,
    "DEPARTED": flight_pb2.FLIGHT_STATUS_DEPARTED,
    "CANCELLED": flight_pb2.FLIGHT_STATUS_CANCELLED,
    "COMPLETED": flight_pb2.FLIGHT_STATUS_COMPLETED,
}

PROTO_TO_STATUS = {value: key for key, value in STATUS_TO_PROTO.items()}

RESERVATION_TO_PROTO = {
    "ACTIVE": flight_pb2.RESERVATION_STATUS_ACTIVE,
    "RELEASED": flight_pb2.RESERVATION_STATUS_RELEASED,
    "EXPIRED": flight_pb2.RESERVATION_STATUS_EXPIRED,
}


def _abort(context, code, message):
    context.abort(code, message)


def _require_uuid(value: str, field: str, context) -> str:
    try:
        return str(uuid.UUID(value))
    except (ValueError, TypeError, AttributeError):
        _abort(context, grpc.StatusCode.INVALID_ARGUMENT, f"{field} must be a UUID")
        raise


def _require_iata(value: str, field: str, context) -> str:
    code = (value or "").strip().upper()
    if len(code) != 3 or not code.isalpha():
        _abort(context, grpc.StatusCode.INVALID_ARGUMENT, f"{field} must be a 3-letter IATA code")
    return code


def _timestamp(value: datetime) -> Timestamp:
    stamp = Timestamp()
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    stamp.FromDatetime(value)
    return stamp


def _money(value) -> str:
    return format(Decimal(value).quantize(Decimal("0.01")), "f")


def _row_to_cache(row: dict) -> dict:
    return {
        "id": str(row["id"]),
        "flight_number": row["flight_number"],
        "airline_code": row["airline_code"],
        "airline_name": row["airline_name"],
        "origin": row["origin"],
        "destination": row["destination"],
        "departure_time": row["departure_time"].isoformat(),
        "arrival_time": row["arrival_time"].isoformat(),
        "total_seats": row["total_seats"],
        "available_seats": row["available_seats"],
        "price": _money(row["price"]),
        "status": row["status"],
        "departure_date": str(row["departure_date"]),
    }


def _cached_to_proto(item: dict) -> flight_pb2.Flight:
    departure = datetime.fromisoformat(item["departure_time"])
    arrival = datetime.fromisoformat(item["arrival_time"])
    return flight_pb2.Flight(
        id=item["id"],
        flight_number=item["flight_number"],
        airline_code=item["airline_code"],
        airline_name=item["airline_name"],
        origin=item["origin"],
        destination=item["destination"],
        departure_time=_timestamp(departure),
        arrival_time=_timestamp(arrival),
        total_seats=item["total_seats"],
        available_seats=item["available_seats"],
        price=item["price"],
        status=STATUS_TO_PROTO[item["status"]],
    )


def _row_to_proto(row: dict) -> flight_pb2.Flight:
    return _cached_to_proto(_row_to_cache(row))


def _invalidate(row: dict) -> None:
    date = str(row["departure_date"])
    cache.delete(
        cache.flight_key(str(row["id"])),
        cache.search_key(row["origin"], row["destination"], date),
        cache.search_key(row["origin"], row["destination"], None),
    )


class FlightService(flight_pb2_grpc.FlightServiceServicer):
    def SearchFlights(self, request, context):
        origin = _require_iata(request.origin, "origin", context)
        destination = _require_iata(request.destination, "destination", context)
        date = None
        if request.HasField("date"):
            date = request.date.ToDatetime().astimezone(timezone.utc).date().isoformat()
        key = cache.search_key(origin, destination, date)
        cached = cache.get(key)
        if cached is not None:
            return flight_pb2.SearchFlightsResponse(flights=[_cached_to_proto(item) for item in cached])

        where = ["f.origin = %s", "f.destination = %s", "f.status = 'SCHEDULED'"]
        params: list = [origin, destination]
        if date is not None:
            where.append("f.departure_date = %s")
            params.append(date)
        query = (
            FLIGHT_SELECT
            + " WHERE "
            + " AND ".join(where)
            + " ORDER BY f.departure_time, f.flight_number"
        )
        with transaction() as connection:
            rows = connection.execute(query, params).fetchall()
        items = [_row_to_cache(row) for row in rows]
        cache.set_value(key, items)
        return flight_pb2.SearchFlightsResponse(flights=[_cached_to_proto(item) for item in items])

    def GetFlight(self, request, context):
        flight_id = _require_uuid(request.id, "id", context)
        key = cache.flight_key(flight_id)
        cached = cache.get(key)
        if cached is not None:
            return flight_pb2.GetFlightResponse(flight=_cached_to_proto(cached))
        with transaction() as connection:
            row = connection.execute(FLIGHT_SELECT + " WHERE f.id = %s", (flight_id,)).fetchone()
        if row is None:
            _abort(context, grpc.StatusCode.NOT_FOUND, "flight not found")
        item = _row_to_cache(row)
        cache.set_value(key, item)
        return flight_pb2.GetFlightResponse(flight=_cached_to_proto(item))

    def ReserveSeats(self, request, context):
        flight_id = _require_uuid(request.flight_id, "flight_id", context)
        booking_id = _require_uuid(request.booking_id, "booking_id", context)
        if request.seat_count < 1:
            _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "seat_count must be at least 1")
        try:
            with transaction() as connection:
                flight = connection.execute(
                    FLIGHT_SELECT + " WHERE f.id = %s FOR UPDATE OF f",
                    (flight_id,),
                ).fetchone()
                if flight is None:
                    _abort(context, grpc.StatusCode.NOT_FOUND, "flight not found")
                existing = connection.execute(
                    """
                    SELECT id, seat_count, status::text AS status
                    FROM seat_reservations
                    WHERE booking_id = %s
                    FOR UPDATE
                    """,
                    (booking_id,),
                ).fetchone()
                if existing is not None:
                    if existing["status"] == "ACTIVE" and existing["seat_count"] == request.seat_count:
                        log.info(
                            "idempotent reserve",
                            extra={"event": "reserve_idempotent", "booking_id": booking_id, "flight_id": flight_id},
                        )
                        return flight_pb2.ReserveSeatsResponse(
                            reservation_id=str(existing["id"]),
                            status=RESERVATION_TO_PROTO[existing["status"]],
                            reserved_seats=existing["seat_count"],
                        )
                    _abort(
                        context,
                        grpc.StatusCode.FAILED_PRECONDITION,
                        "reservation for this booking already exists",
                    )
                if flight["status"] != "SCHEDULED":
                    _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "flight is not open for booking")
                if flight["available_seats"] < request.seat_count:
                    _abort(context, grpc.StatusCode.RESOURCE_EXHAUSTED, "not enough seats")
                reservation_id = str(uuid.uuid4())
                connection.execute(
                    "UPDATE flights SET available_seats = available_seats - %s WHERE id = %s",
                    (request.seat_count, flight_id),
                )
                connection.execute(
                    """
                    INSERT INTO seat_reservations (id, flight_id, booking_id, seat_count, status)
                    VALUES (%s, %s, %s, %s, 'ACTIVE')
                    """,
                    (reservation_id, flight_id, booking_id, request.seat_count),
                )
        except UniqueViolation:
            with transaction() as connection:
                existing = connection.execute(
                    """
                    SELECT id, seat_count, status::text AS status
                    FROM seat_reservations
                    WHERE booking_id = %s
                    """,
                    (booking_id,),
                ).fetchone()
            if existing is not None and existing["status"] == "ACTIVE" and existing["seat_count"] == request.seat_count:
                return flight_pb2.ReserveSeatsResponse(
                    reservation_id=str(existing["id"]),
                    status=RESERVATION_TO_PROTO[existing["status"]],
                    reserved_seats=existing["seat_count"],
                )
            _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "reservation for this booking already exists")
        _invalidate(flight)
        log.info(
            "seats reserved",
            extra={"event": "reserve", "booking_id": booking_id, "flight_id": flight_id},
        )
        return flight_pb2.ReserveSeatsResponse(
            reservation_id=reservation_id,
            status=flight_pb2.RESERVATION_STATUS_ACTIVE,
            reserved_seats=request.seat_count,
        )

    def ReleaseReservation(self, request, context):
        booking_id = _require_uuid(request.booking_id, "booking_id", context)
        with transaction() as connection:
            reservation = connection.execute(
                """
                SELECT id, flight_id, seat_count, status::text AS status
                FROM seat_reservations
                WHERE booking_id = %s
                """,
                (booking_id,),
            ).fetchone()
            if reservation is None:
                _abort(context, grpc.StatusCode.NOT_FOUND, "reservation not found")
            flight = connection.execute(
                FLIGHT_SELECT + " WHERE f.id = %s FOR UPDATE OF f",
                (str(reservation["flight_id"]),),
            ).fetchone()
            locked = connection.execute(
                """
                SELECT id, seat_count, status::text AS status
                FROM seat_reservations
                WHERE id = %s
                FOR UPDATE
                """,
                (str(reservation["id"]),),
            ).fetchone()
            if locked["status"] == "RELEASED":
                return flight_pb2.ReleaseReservationResponse(
                    reservation_id=str(locked["id"]),
                    status=flight_pb2.RESERVATION_STATUS_RELEASED,
                )
            if locked["status"] != "ACTIVE":
                _abort(context, grpc.StatusCode.FAILED_PRECONDITION, "reservation is not active")
            connection.execute(
                "UPDATE flights SET available_seats = available_seats + %s WHERE id = %s",
                (locked["seat_count"], str(reservation["flight_id"])),
            )
            connection.execute(
                "UPDATE seat_reservations SET status = 'RELEASED' WHERE id = %s",
                (str(locked["id"]),),
            )
        _invalidate(flight)
        log.info(
            "reservation released",
            extra={"event": "release", "booking_id": booking_id, "flight_id": str(reservation["flight_id"])},
        )
        return flight_pb2.ReleaseReservationResponse(
            reservation_id=str(locked["id"]),
            status=flight_pb2.RESERVATION_STATUS_RELEASED,
        )

    def UpdateFlight(self, request, context):
        flight_id = _require_uuid(request.id, "id", context)
        if not request.HasField("status") and not request.HasField("price"):
            _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "status or price is required")
        with transaction() as connection:
            row = connection.execute(
                FLIGHT_SELECT + " WHERE f.id = %s FOR UPDATE OF f",
                (flight_id,),
            ).fetchone()
            if row is None:
                _abort(context, grpc.StatusCode.NOT_FOUND, "flight not found")
            if request.HasField("status"):
                status = PROTO_TO_STATUS.get(request.status)
                if status is None:
                    _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "unknown flight status")
                connection.execute(
                    "UPDATE flights SET status = CAST(%s AS flight_status) WHERE id = %s",
                    (status, flight_id),
                )
            if request.HasField("price"):
                try:
                    price = Decimal(request.price)
                except Exception:
                    _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "price must be a decimal")
                if price <= 0:
                    _abort(context, grpc.StatusCode.INVALID_ARGUMENT, "price must be greater than 0")
                connection.execute("UPDATE flights SET price = %s WHERE id = %s", (price, flight_id))
            row = connection.execute(FLIGHT_SELECT + " WHERE f.id = %s", (flight_id,)).fetchone()
        _invalidate(row)
        return flight_pb2.UpdateFlightResponse(flight=_row_to_proto(row))
