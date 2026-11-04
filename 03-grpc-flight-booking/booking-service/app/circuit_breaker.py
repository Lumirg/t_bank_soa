import os
import threading
import time

from app.logging import log

CLOSED = "CLOSED"
OPEN = "OPEN"
HALF_OPEN = "HALF_OPEN"


class CircuitOpenError(Exception):
    pass


class CircuitBreaker:
    def __init__(
        self,
        failure_threshold: int | None = None,
        open_seconds: float | None = None,
        window_seconds: float | None = None,
    ):
        self.failure_threshold = failure_threshold or int(os.environ.get("CB_FAILURE_THRESHOLD", "5"))
        self.open_seconds = open_seconds or float(os.environ.get("CB_OPEN_SECONDS", "15"))
        self.window_seconds = window_seconds or float(os.environ.get("CB_WINDOW_SECONDS", "60"))
        self.state = CLOSED
        self.failures: list[float] = []
        self.opened_at = 0.0
        self.probe_inflight = False
        self._lock = threading.Lock()

    def _transition(self, new_state: str) -> None:
        if self.state == new_state:
            return
        log.info(
            "circuit breaker transition",
            extra={"event": "circuit_breaker", "from_state": self.state, "to_state": new_state},
        )
        self.state = new_state
        if new_state == OPEN:
            self.opened_at = time.monotonic()
            self.probe_inflight = False
        if new_state == CLOSED:
            self.failures.clear()
            self.probe_inflight = False

    def before_call(self) -> None:
        with self._lock:
            now = time.monotonic()
            if self.state == OPEN:
                if now - self.opened_at >= self.open_seconds:
                    self._transition(HALF_OPEN)
                    self.probe_inflight = True
                    return
                raise CircuitOpenError("flight service circuit is open")
            if self.state == HALF_OPEN:
                if self.probe_inflight:
                    raise CircuitOpenError("flight service circuit is half-open")
                self.probe_inflight = True

    def on_success(self) -> None:
        with self._lock:
            self.probe_inflight = False
            self.failures.clear()
            if self.state != CLOSED:
                self._transition(CLOSED)

    def on_failure(self) -> None:
        with self._lock:
            now = time.monotonic()
            self.probe_inflight = False
            if self.state == HALF_OPEN:
                self._transition(OPEN)
                return
            self.failures.append(now)
            self.failures = [stamp for stamp in self.failures if now - stamp <= self.window_seconds]
            if len(self.failures) >= self.failure_threshold:
                self._transition(OPEN)


breaker = CircuitBreaker()
