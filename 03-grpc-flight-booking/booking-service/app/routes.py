import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from fastapi import APIRouter, Query
from pydantic import BaseModel, EmailStr, Field

from app import flight_client
from app.db import transaction
from app.errors import ApiError, validation
from app.flight_client import STATUS_NAME

router = APIRouter()

BOOKING_SELECT = """
SELECT b.id, b.user_id, b.flight_id, p.name AS passenger_name, p.email AS passenger_email,
       b.seat_count, b.unit_price, b.total_price, b.status::text AS status,
       b.created_at, b.updated_at
FROM bookings b
JOIN passengers p ON p.id = b.passenger_id
"""


class CreateBookingRequest(BaseModel):
    user_id: str
    flight_id: str
    passenger_name: str = Field(min_length=1, max_length=255)
    passenger_email: EmailStr
    seat_count: int = Field(ge=1)


def _uuid(value: str, field: str) -> str:
    try:
        return str(uuid.UUID(value))
    except (ValueError, TypeError, AttributeError):
        raise validation(field, "must be a UUID") from None


def _money(value) -> int | float:
    quantized = Decimal(value).quantize(Decimal("0.01"))
    if quantized == quantized.to_integral():
        return int(quantized)
    return float(quantized)


def _iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def _flight_payload(flight) -> dict:
    departure = flight.departure_time.ToDatetime()
    if departure.tzinfo is None:
        departure = departure.replace(tzinfo=timezone.utc)
    arrival = flight.arrival_time.ToDatetime()
    if arrival.tzinfo is None:
        arrival = arrival.replace(tzinfo=timezone.utc)
    return {
        "id": flight.id,
        "flight_number": flight.flight_number,
        "airline_code": flight.airline_code,
        "airline_name": flight.airline_name,
        "origin": flight.origin,
        "destination": flight.destination,
        "departure_time": _iso(departure),
        "arrival_time": _iso(arrival),
        "total_seats": flight.total_seats,
        "available_seats": flight.available_seats,
        "price": _money(flight.price),
        "status": STATUS_NAME.get(flight.status, "UNKNOWN"),
    }


def _booking_payload(row) -> dict:
    return {
        "id": str(row["id"]),
        "user_id": str(row["user_id"]),
        "flight_id": str(row["flight_id"]),
        "passenger_name": row["passenger_name"],
        "passenger_email": row["passenger_email"],
        "seat_count": row["seat_count"],
        "unit_price": _money(row["unit_price"]),
        "total_price": _money(row["total_price"]),
        "status": row["status"],
        "created_at": _iso(row["created_at"]),
        "updated_at": _iso(row["updated_at"]),
    }


@router.get("/flights")
def search_flights(
    origin: str = Query(min_length=3, max_length=3),
    destination: str = Query(min_length=3, max_length=3),
    date: str | None = None,
):
    if date:
        try:
            datetime.strptime(date, "%Y-%m-%d")
        except ValueError as exc:
            raise validation("date", "must be YYYY-MM-DD") from exc
    response = flight_client.search_flights(origin.upper(), destination.upper(), date)
    return {"items": [_flight_payload(item) for item in response.flights]}


@router.get("/flights/{flight_id}")
def get_flight(flight_id: str):
    response = flight_client.get_flight(_uuid(flight_id, "id"))
    return _flight_payload(response.flight)


@router.post("/bookings", status_code=201)
def create_booking(body: CreateBookingRequest):
    user_id = _uuid(body.user_id, "user_id")
    flight_id = _uuid(body.flight_id, "flight_id")
    booking_id = str(uuid.uuid4())
    flight = flight_client.get_flight(flight_id).flight
    if STATUS_NAME.get(flight.status) != "SCHEDULED":
        raise ApiError(409, "FLIGHT_NOT_AVAILABLE", "flight is not open for booking")
    try:
        unit_price = Decimal(flight.price)
    except (InvalidOperation, TypeError) as exc:
        raise ApiError(502, "FLIGHT_SERVICE_ERROR", "flight price is invalid") from exc
    flight_client.reserve_seats(flight_id, body.seat_count, booking_id)
    total_price = (unit_price * body.seat_count).quantize(Decimal("0.01"))
    try:
        with transaction() as connection:
            passenger = connection.execute(
                "SELECT id FROM passengers WHERE email = %s FOR UPDATE",
                (str(body.passenger_email),),
            ).fetchone()
            if passenger is None:
                passenger_id = str(uuid.uuid4())
                connection.execute(
                    "INSERT INTO passengers (id, email, name) VALUES (%s, %s, %s)",
                    (passenger_id, str(body.passenger_email), body.passenger_name),
                )
            else:
                passenger_id = str(passenger["id"])
                connection.execute(
                    "UPDATE passengers SET name = %s WHERE id = %s",
                    (body.passenger_name, passenger_id),
                )
            connection.execute(
                """
                INSERT INTO bookings (
                    id, user_id, flight_id, passenger_id, seat_count, unit_price, total_price, status
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, 'CONFIRMED')
                """,
                (booking_id, user_id, flight_id, passenger_id, body.seat_count, unit_price, total_price),
            )
            row = connection.execute(BOOKING_SELECT + " WHERE b.id = %s", (booking_id,)).fetchone()
    except Exception:
        flight_client.release_reservation(booking_id)
        raise
    return _booking_payload(row)


@router.get("/bookings/{booking_id}")
def get_booking(booking_id: str):
    booking_id = _uuid(booking_id, "id")
    with transaction() as connection:
        row = connection.execute(BOOKING_SELECT + " WHERE b.id = %s", (booking_id,)).fetchone()
    if row is None:
        raise ApiError(404, "BOOKING_NOT_FOUND", "booking not found")
    return _booking_payload(row)


@router.post("/bookings/{booking_id}/cancel")
def cancel_booking(booking_id: str):
    booking_id = _uuid(booking_id, "id")
    with transaction() as connection:
        row = connection.execute(
            BOOKING_SELECT + " WHERE b.id = %s FOR UPDATE OF b",
            (booking_id,),
        ).fetchone()
        if row is None:
            raise ApiError(404, "BOOKING_NOT_FOUND", "booking not found")
        if row["status"] != "CONFIRMED":
            raise ApiError(409, "BOOKING_NOT_CONFIRMED", "booking is not confirmed")
        flight_client.release_reservation(booking_id)
        connection.execute("UPDATE bookings SET status = 'CANCELLED' WHERE id = %s", (booking_id,))
        row = connection.execute(BOOKING_SELECT + " WHERE b.id = %s", (booking_id,)).fetchone()
    return _booking_payload(row)


@router.get("/bookings")
def list_bookings(user_id: str = Query()):
    user_id = _uuid(user_id, "user_id")
    with transaction() as connection:
        rows = connection.execute(
            BOOKING_SELECT + " WHERE b.user_id = %s ORDER BY b.created_at DESC",
            (user_id,),
        ).fetchall()
    return {"items": [_booking_payload(row) for row in rows]}
