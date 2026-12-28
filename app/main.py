"""rice-insurance-db-service: the only writer between the rice DB and the platform DB."""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.api.v1 import health_api, ingest_api
from app.common.errors import ServiceError
from app.common.log import log, setup_logging
from app.core.config import Settings, get_settings
from app.core.context import Context, build_context
from app.core.gate import db_write_allowed
from app.core.middleware import BodyLimitMiddleware, InFlightLimitMiddleware, RequestMetaMiddleware


def _error(status: int, code: str, message: str, details=None, headers=None) -> JSONResponse:
    body: dict = {"error": {"code": code, "message": message}}
    if details is not None:
        body["error"]["details"] = details
    return JSONResponse(body, status_code=status, headers=headers)


def create_app(settings: Settings | None = None, context: Context | None = None) -> FastAPI:
    settings = settings or get_settings()
    setup_logging()
    if settings.auth_required and not settings.service_token:
        raise RuntimeError("SERVICE_TOKEN must be set unless ENV is 'local' or 'test'")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.ctx = context or build_context(settings)
        log.info("started instance={} env={} db_write_enabled={}", settings.instance_id, settings.env, db_write_allowed())
        try:
            yield
        finally:
            await app.state.ctx.dispose()

    app = FastAPI(title="Rice Insurance DB Service", version="0.1.0", lifespan=lifespan,
                  description="Buffer between the rice-insurance DB and the platform DB: validates, guards and upserts.")
    app.add_middleware(BodyLimitMiddleware, max_bytes=settings.max_body_bytes)
    app.add_middleware(InFlightLimitMiddleware, limit=settings.max_in_flight_requests)
    app.add_middleware(RequestMetaMiddleware, instance_id=settings.instance_id)
    app.include_router(health_api.router)
    app.include_router(ingest_api.router)

    @app.exception_handler(ServiceError)
    async def _service_error(_: Request, exc: ServiceError):
        return _error(exc.status_code, exc.code, exc.message, exc.details, exc.headers)

    @app.exception_handler(RequestValidationError)
    async def _validation(_: Request, exc: RequestValidationError):
        # location + message only: never echo the submitted value back (it may be personal data or megabytes of junk)
        errs = [{"loc": [str(p)[:40] for p in e["loc"]][:6], "message": str(e["msg"])[:200]} for e in exc.errors()[:20]]
        return _error(422, "invalid_request", "request body or parameters are invalid", errs)

    @app.exception_handler(StarletteHTTPException)
    async def _http(_: Request, exc: StarletteHTTPException):
        return _error(exc.status_code, "http_error", str(exc.detail)[:200])

    @app.exception_handler(DBAPIError)
    async def _db_error(_: Request, exc: DBAPIError):
        # reached only by errors no layer converted. Log the class and SQLSTATE, never the statement or parameters.
        code = getattr(getattr(exc, "orig", None), "sqlstate", None)
        log.warning("unconverted database error: {} sqlstate={}", type(exc).__name__, code)
        if code in ("40P01", "40001", "55P03", "57014"):
            return _error(503, "busy", "database is busy; retry later", headers={"Retry-After": "5"})
        return _error(502, "database_error", "a database operation failed")

    @app.exception_handler(Exception)
    async def _unexpected(_: Request, exc: Exception):
        log.exception("unhandled error: {}", type(exc).__name__)
        return _error(500, "internal_error", "unexpected error")

    return app


def app_factory() -> FastAPI:       # gunicorn/uvicorn: app.main:app_factory
    return create_app()
