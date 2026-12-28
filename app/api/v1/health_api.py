from __future__ import annotations

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.api.v1.deps import ctx
from app.common.errors import ServiceError
from app.core import metrics
from app.core.gate import db_write_allowed

router = APIRouter(tags=["ops"])


@router.get("/health", summary="Liveness: the process is up. Touches no database.")
async def health(request: Request):
    return {"status": "ok", "instance": ctx(request).settings.instance_id}


@router.get("/ready", summary="Readiness for the load balancer: 503 only when the PLATFORM is unreachable")
async def ready(request: Request):
    c = ctx(request)
    platform_ok, source_ok = True, True
    try:
        await c.writer.ping()
    except ServiceError:
        platform_ok = False
    try:
        await c.reader.ping()
    except ServiceError:
        source_ok = False      # degraded, not unready: direct payload writes still work without the rice DB
    body = {"status": "ready" if platform_ok else "not_ready", "instance": c.settings.instance_id,
            "platform": "ok" if platform_ok else "down", "source": "ok" if source_ok else "down",
            "breakers": {"source": c.source_breaker.snapshot(), "platform": c.platform_breaker.snapshot()},
            "db_write_enabled": db_write_allowed()}
    return JSONResponse(body, status_code=200 if platform_ok else 503)


@router.get("/metrics", include_in_schema=False)
async def prometheus(request: Request):
    c = ctx(request)
    for name, br in (("source", c.source_breaker), ("platform", c.platform_breaker)):
        metrics.BREAKER_OPEN.labels(name).set(0 if br.state == "closed" else 1)
    for b in (c.run_slots, c.payload_slots):
        metrics.BULKHEAD_IN_FLIGHT.labels(b.name).set(b.in_flight)
        metrics.BULKHEAD_WAITING.labels(b.name).set(b.waiting)
    return Response(generate_latest(metrics.REGISTRY), media_type=CONTENT_TYPE_LATEST)
