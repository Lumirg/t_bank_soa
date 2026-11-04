import os
from collections import namedtuple

import grpc

from app.logging import log

_Unauthenticated = namedtuple("_Unauthenticated", "code details")


class ApiKeyInterceptor(grpc.ServerInterceptor):
    def __init__(self, expected: str | None = None):
        self.expected = expected or os.environ["FLIGHT_API_KEY"]

    def intercept_service(self, continuation, handler_call_details):
        metadata = dict(handler_call_details.invocation_metadata or ())
        key = metadata.get("x-api-key")
        if key != self.expected:
            log.info(
                "unauthenticated grpc call",
                extra={"event": "unauthenticated", "rpc": handler_call_details.method},
            )

            def deny(_request, context):
                context.abort(grpc.StatusCode.UNAUTHENTICATED, "missing or invalid x-api-key")

            return grpc.unary_unary_rpc_method_handler(deny)
        return continuation(handler_call_details)
