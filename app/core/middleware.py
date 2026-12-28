"""Pure ASGI middleware (no BaseHTTPMiddleware: it buffers streams and costs throughput under load).

Order, outermost first: request-id/instance header + metrics -> body-size cap -> (route) auth + rate limit as dependencies.
"""
from __future__ import annotations

import json
import time
import uuid

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core import metrics


def _route_label(scope: Scope) -> str:
    route = scope.get("route")
    return getattr(route, "path", None) or "unmatched"


class RequestMetaMiddleware:
    """Adds X-Request-ID and X-Instance (which replica answered: visible when load-balancing) and records metrics."""

    def __init__(self, app: ASGIApp, instance_id: str):
        self.app, self.instance_id = app, instance_id

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        rid = uuid.uuid4().hex[:16]
        started = time.perf_counter()
        status = {"code": 500}
        metrics.IN_FLIGHT.inc()

        async def send_wrapper(message: Message) -> None:
            if message["type"] == "http.response.start":
                status["code"] = message["status"]
                headers = list(message.get("headers", []))
                headers += [(b"x-request-id", rid.encode()), (b"x-instance", self.instance_id.encode())]
                message["headers"] = headers
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            metrics.IN_FLIGHT.dec()
            route = _route_label(scope)
            metrics.HTTP_REQUESTS.labels(scope["method"], route, str(status["code"])).inc()
            metrics.HTTP_LATENCY.labels(route).observe(time.perf_counter() - started)


class BodyLimitMiddleware:
    """Refuses bodies over ``max_bytes`` with 413: by Content-Length when present, by counting bytes when streamed."""

    def __init__(self, app: ASGIApp, max_bytes: int):
        self.app, self.max_bytes = app, max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        for k, v in scope.get("headers", []):
            if k == b"content-length":
                try:
                    if int(v) > self.max_bytes:
                        return await self._reject(send)
                except ValueError:
                    return await self._reject(send, 400, "invalid_request", "invalid Content-Length")
        seen = 0
        too_big = False
        replied = False

        async def limited_receive() -> Message:
            nonlocal seen, too_big
            msg = await receive()
            if msg["type"] == "http.request" and not too_big:
                seen += len(msg.get("body", b""))
                if seen > self.max_bytes:
                    # do not raise: FastAPI turns exceptions from the body reader into a 400. Hand the app an empty
                    # body and replace whatever it answers with the 413 below.
                    too_big = True
            if too_big and msg["type"] == "http.request":
                return {"type": "http.request", "body": b"", "more_body": False}
            return msg

        async def guarded_send(message: Message) -> None:
            nonlocal replied
            if too_big:
                if not replied:
                    replied = True
                    await self._reject(send)
                return
            await send(message)

        await self.app(scope, limited_receive, guarded_send)

    async def _reject(self, send: Send, status: int = 413, code: str = "payload_too_large",
                      message: str | None = None) -> None:
        body = json.dumps({"error": {"code": code, "message": message or f"request body exceeds {self.max_bytes} bytes"}}).encode()
        await send({"type": "http.response.start", "status": status,
                    "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode())]})
        await send({"type": "http.response.body", "body": body})


class InFlightLimitMiddleware:
    """Load shedding: at most ``limit`` requests being handled per worker; the next one gets an immediate 503 + Retry-After
    instead of joining an unbounded queue (found by the ramp test: without it p95 grew to 12 s at 400 callers and nothing was
    ever refused). Probes and /metrics are exempt so a saturated worker still answers its health checks."""

    EXEMPT = ("/health", "/ready", "/metrics")

    def __init__(self, app: ASGIApp, limit: int):
        self.app, self.limit, self.in_flight = app, limit, 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in self.EXEMPT or self.limit <= 0:
            return await self.app(scope, receive, send)
        if self.in_flight >= self.limit:
            metrics.SHED.inc()
            body = json.dumps({"error": {"code": "busy", "message": "server is at its concurrency limit; retry shortly"}}).encode()
            await send({"type": "http.response.start", "status": 503, "headers": [
                (b"content-type", b"application/json"), (b"content-length", str(len(body)).encode()), (b"retry-after", b"1")]})
            await send({"type": "http.response.body", "body": body})
            return
        self.in_flight += 1
        try:
            await self.app(scope, receive, send)
        finally:
            self.in_flight -= 1
