from datetime import datetime, timezone

from google.protobuf.timestamp_pb2 import Timestamp

import grpc

from app.circuit_breaker import CircuitOpenError
from app.errors import ApiError
from app.grpc_channel import stub
from app.interceptors import middleware
from flight.v1 import flight_pb2

STATUS_NAME = {
    flight_pb2.FLIGHT_STATUS_SCHEDULED: "SCHEDULED",
    flight_pb2.FLIGHT_STATUS_DEPARTED: "DEPARTED",
    flight_pb2.FLIGHT_STATUS_CANCELLED: "CANCELLED",
    flight_pb2.FLIGHT_STATUS_COMPLETED: "COMPLETED",
}

def _map_error(exc: grpc.RpcError, not_found_code: str) -> ApiError:
    code = exc.code()
    message = exc.details() or code.name
    if code == grpc.StatusCode.NOT_FOUND:
        return ApiError(404, not_found_code, message)
    if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        return ApiError(409, "NOT_ENOUGH_SEATS", message)
    if code == grpc.StatusCode.FAILED_PRECONDITION:
        return ApiError(409, "FLIGHT_NOT_AVAILABLE", message)
    if code == grpc.StatusCode.INVALID_ARGUMENT:
        return ApiError(400, "VALIDATION_ERROR", message)
    if code == grpc.StatusCode.UNAUTHENTICATED:
        return ApiError(502, "FLIGHT_AUTH_FAILED", "Flight service rejected credentials")
    if code == grpc.StatusCode.DEADLINE_EXCEEDED:
        return ApiError(504, "FLIGHT_SERVICE_TIMEOUT", "Flight service deadline exceeded")
    if code == grpc.StatusCode.UNAVAILABLE:
        return ApiError(503, "FLIGHT_SERVICE_UNAVAILABLE", "Flight service is unavailable")
    return ApiError(502, "FLIGHT_SERVICE_ERROR", message)


def _call(method, request, rpc_name: str, not_found_code: str):
    try:
        return middleware.invoke(method, request, rpc_name)
    except CircuitOpenError as exc:
        raise ApiError(503, "FLIGHT_SERVICE_UNAVAILABLE", str(exc)) from exc
    except grpc.RpcError as exc:
        raise _map_error(exc, not_found_code) from exc


def _date_timestamp(date_value: str) -> Timestamp:
    parsed = datetime.strptime(date_value, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    stamp = Timestamp()
    stamp.FromDatetime(parsed)
    return stamp


def search_flights(origin: str, destination: str, date: str | None):
    request = flight_pb2.SearchFlightsRequest(origin=origin, destination=destination)
    if date:
        request.date.CopyFrom(_date_timestamp(date))
    return _call(stub().SearchFlights, request, "SearchFlights", "FLIGHT_NOT_FOUND")


def get_flight(flight_id: str):
    return _call(stub().GetFlight, flight_pb2.GetFlightRequest(id=flight_id), "GetFlight", "FLIGHT_NOT_FOUND")


def reserve_seats(flight_id: str, seat_count: int, booking_id: str):
    return _call(
        stub().ReserveSeats,
        flight_pb2.ReserveSeatsRequest(flight_id=flight_id, seat_count=seat_count, booking_id=booking_id),
        "ReserveSeats",
        "FLIGHT_NOT_FOUND",
    )


def release_reservation(booking_id: str):
    return _call(
        stub().ReleaseReservation,
        flight_pb2.ReleaseReservationRequest(booking_id=booking_id),
        "ReleaseReservation",
        "RESERVATION_NOT_FOUND",
    )
