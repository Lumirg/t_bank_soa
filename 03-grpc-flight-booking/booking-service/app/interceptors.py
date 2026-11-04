import os
import time

import grpc

from app.circuit_breaker import CircuitOpenError, breaker
from app.grpc_channel import reset_channel
from app.logging import log

RETRYABLE = {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED}
FAILURE_CODES = {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.INTERNAL}


class FlightCallMiddleware:
    """Retry и circuit breaker вокруг gRPC-клиента, вне REST-обработчиков."""

    def __init__(self):
        self.max_attempts = int(os.environ.get("GRPC_RETRY_MAX_ATTEMPTS", "3"))
        self.initial_backoff = int(os.environ.get("GRPC_RETRY_INITIAL_BACKOFF_MS", "100")) / 1000
        self.timeout = float(os.environ.get("GRPC_TIMEOUT_SECONDS", "3"))
        self.api_key = os.environ["FLIGHT_API_KEY"]

    def invoke(self, method, request, rpc_name: str):
        breaker.before_call()
        delay = self.initial_backoff
        last_error = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                response = method(
                    request,
                    timeout=self.timeout,
                    metadata=(("x-api-key", self.api_key),),
                )
                breaker.on_success()
                return response
            except CircuitOpenError:
                raise
            except grpc.RpcError as exc:
                last_error = exc
                retryable = exc.code() in RETRYABLE and attempt < self.max_attempts
                log.info(
                    "grpc call finished",
                    extra={
                        "event": "grpc_retry" if retryable else "grpc_error",
                        "rpc": rpc_name,
                        "attempt": attempt,
                        "status": exc.code().name,
                    },
                )
                if exc.code() in FAILURE_CODES:
                    if retryable:
                        if exc.code() == grpc.StatusCode.UNAVAILABLE:
                            reset_channel()
                        time.sleep(delay)
                        delay *= 2
                        continue
                    if exc.code() in {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED}:
                        reset_channel()
                    breaker.on_failure()
                    raise
                breaker.on_success()
                raise
            except Exception:
                breaker.on_failure()
                raise
        breaker.on_failure()
        raise last_error


middleware = FlightCallMiddleware()
