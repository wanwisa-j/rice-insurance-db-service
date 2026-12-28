"""One error shape for every failure: {"error": {"code", "message", "details"?}}. Details never echo raw input back."""
from __future__ import annotations

from typing import Any


class ServiceError(Exception):
    status_code = 500
    code = "internal_error"

    def __init__(self, message: str, *, details: Any = None, headers: dict[str, str] | None = None):
        super().__init__(message)
        self.message = message
        self.details = details
        self.headers = headers or {}


class InvalidRequest(ServiceError):
    status_code, code = 422, "invalid_request"


class Unauthorized(ServiceError):
    status_code, code = 401, "unauthorized"


class NotFound(ServiceError):
    status_code, code = 404, "not_found"


class Conflict(ServiceError):
    status_code, code = 409, "conflict"


class PayloadTooLarge(ServiceError):
    status_code, code = 413, "payload_too_large"


class RateLimited(ServiceError):
    status_code, code = 429, "rate_limited"


class WriteDisabled(ServiceError):
    """ALLOW_DB_WRITE is not '1': the platform is never touched."""
    status_code, code = 403, "write_disabled"


class GuardRejected(ServiceError):
    """A safety guard refused the run (too many rejected rows, too large a delete ...). Nothing was written."""
    status_code, code = 422, "guard_rejected"


class Busy(ServiceError):
    status_code, code = 503, "busy"


class SourceUnavailable(ServiceError):
    status_code, code = 503, "source_unavailable"


class PlatformUnavailable(ServiceError):
    status_code, code = 503, "platform_unavailable"
