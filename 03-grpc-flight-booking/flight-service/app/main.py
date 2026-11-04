import os
from concurrent import futures
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import grpc

from app.auth import ApiKeyInterceptor
from app.cache import client as redis_client
from app.db import pool
from app.logging import log
from app.service import FlightService
from flight.v1 import flight_pb2_grpc


class _HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/health":
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"status":"ok"}')

    def log_message(self, *_args):
        return


def _serve_health() -> None:
    port = int(os.environ.get("HEALTH_PORT", "8082"))
    ThreadingHTTPServer(("0.0.0.0", port), _HealthHandler).serve_forever()


def main() -> None:
    pool()
    redis_client()
    Thread(target=_serve_health, daemon=True).start()
    port = os.environ.get("GRPC_PORT", "50051")
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=8),
        interceptors=[ApiKeyInterceptor()],
    )
    flight_pb2_grpc.add_FlightServiceServicer_to_server(FlightService(), server)
    server.add_insecure_port(f"0.0.0.0:{port}")
    server.start()
    log.info("flight service started", extra={"event": "startup"})
    server.wait_for_termination()


if __name__ == "__main__":
    main()
