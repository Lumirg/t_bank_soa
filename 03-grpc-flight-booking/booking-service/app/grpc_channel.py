import os

import grpc

from flight.v1 import flight_pb2_grpc

_channel = None
_stub = None


def reset_channel() -> None:
    """Закрывает канал после падения Flight Service — иначе клиент остаётся на мёртвом соединении."""
    global _channel, _stub
    _stub = None
    if _channel is not None:
        _channel.close()
        _channel = None


def stub() -> flight_pb2_grpc.FlightServiceStub:
    global _channel, _stub
    if _stub is None:
        _channel = grpc.insecure_channel(os.environ["FLIGHT_GRPC_TARGET"])
        _stub = flight_pb2_grpc.FlightServiceStub(_channel)
    return _stub
