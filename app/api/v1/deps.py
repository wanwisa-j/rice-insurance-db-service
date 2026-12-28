from __future__ import annotations

import hmac

from fastapi import Header, Request

from app.common.errors import NotFound, Unauthorized
from app.core.context import Context
from app.pipeline.spec import TableSpec
from app.pipeline.tables import REGISTRY


def ctx(request: Request) -> Context:
    return request.app.state.ctx


def client_key(request: Request) -> str:
    return request.headers.get("x-real-ip") or (request.client.host if request.client else "unknown")


async def guard(request: Request, x_service_token: str | None = Header(default=None)) -> None:
    """Rate limit first (so a flood of bad tokens is throttled too), then authenticate."""
    c = ctx(request)
    c.limiter.check(client_key(request))
    expected = c.settings.service_token
    if expected:
        if not x_service_token or not hmac.compare_digest(x_service_token.encode(), expected.encode()):
            raise Unauthorized("missing or invalid X-Service-Token")


def get_spec(table: str) -> TableSpec:
    spec = REGISTRY.get(table)
    if spec is None:
        raise NotFound("unknown table; see GET /api/v1/tables")
    return spec
