"""Classify the exceptions that the giant-squid library (mwa_giant_squid) raises.

The library raises typed exceptions. An error reply from the MWA ASVO server is an
MwaAsvoApiErrorServer with the server's machine-readable error code in ``error_code``
(the ErrorCode of the MWA ASVO OpenAPI schema). The functions here read only the
exception type, the error code and the HTTP status. They never read a message.

Callers catch the library exceptions themselves. These functions only tell them
what kind of failure it is:

- is_outage(): MWA ASVO is in an outage. Stop sending requests for a time.
- is_transient(): a short failure (the MWA ASVO database or web server, or the
  network). Try the request again.
- is_job_already_submitted(): the same job is already in MWA ASVO.
"""

from http import HTTPStatus

import mwa_giant_squid as gs

# Server error codes (the ErrorCode of the MWA ASVO OpenAPI schema).
ERROR_CODE_OUTAGE_IN_PROGRESS = "OUTAGE_IN_PROGRESS"
ERROR_CODE_EXT_SERVICE_UNAVAILABLE = "EXT_SERVICE_UNAVAILABLE"
ERROR_CODE_DB_CONNECTION_FAILED = "DB_CONNECTION_FAILED"
ERROR_CODE_DB_QUERY_FAILED = "DB_QUERY_FAILED"
ERROR_CODE_INTERNAL_ERROR = "INTERNAL_ERROR"
ERROR_CODE_JOB_ALREADY_SUBMITTED = "JOB_ALREADY_SUBMITTED"

# MWA ASVO is in an outage.
OUTAGE_ERROR_CODES = frozenset({ERROR_CODE_OUTAGE_IN_PROGRESS, ERROR_CODE_EXT_SERVICE_UNAVAILABLE})

# The MWA ASVO database or web server failed. The same request can work later.
TRANSIENT_ERROR_CODES = frozenset(
    {ERROR_CODE_DB_CONNECTION_FAILED, ERROR_CODE_DB_QUERY_FAILED, ERROR_CODE_INTERNAL_ERROR}
)

# HTTP 5xx (server error) statuses are from 500 up to, but not including, this value.
HTTP_SERVER_ERROR_END = 600


def api_error_of(exc: BaseException) -> gs.MwaAsvoApiError | None:
    """Get the API error of a giant-squid exception.

    An MwaAsvoErrorApi (a job check, a download or the login failed in an API
    call) holds the API error in ``source``.

    Args:
        exc: Any exception.

    Returns:
        The MwaAsvoApiError, or None if exc is not an API error and does not hold one.
    """
    if isinstance(exc, gs.MwaAsvoApiError):
        return exc
    if isinstance(exc, gs.MwaAsvoErrorApi):
        source = getattr(exc, "source", None)
        if isinstance(source, gs.MwaAsvoApiError):
            return source
    return None


def server_error_code(exc: BaseException) -> str | None:
    """Get the MWA ASVO server's error code of a giant-squid exception.

    Args:
        exc: Any exception.

    Returns:
        The error code (for example "OUTAGE_IN_PROGRESS"), or None if exc is not an
        error reply from the server.
    """
    api_error = api_error_of(exc)
    if isinstance(api_error, gs.MwaAsvoApiErrorServer):
        return getattr(api_error, "error_code", None)
    return None


def is_outage(exc: BaseException) -> bool:
    """Is exc an MWA ASVO outage?

    Args:
        exc: Any exception.

    Returns:
        True if the server replied with an error code in OUTAGE_ERROR_CODES.
    """
    return server_error_code(exc) in OUTAGE_ERROR_CODES


def is_job_already_submitted(exc: BaseException) -> bool:
    """Did MWA ASVO refuse a submission because the same job is already there?

    The reply does not give the Job ID of the existing job.

    Args:
        exc: Any exception.

    Returns:
        True if the server replied with JOB_ALREADY_SUBMITTED.
    """
    return server_error_code(exc) == ERROR_CODE_JOB_ALREADY_SUBMITTED


def is_transient(exc: BaseException) -> bool:
    """Is exc a short failure, so that the same request can work if it is sent again?

    These are transient:

    - An error reply from the server with an error code in TRANSIENT_ERROR_CODES.
    - MwaAsvoApiErrorHttp: the request did not get a reply (timeout, connection failure).
    - MwaAsvoApiErrorBadStatus with HTTP status 429 or 5xx: a reply that is not an
      MWA ASVO error reply, for example an HTML page from a proxy.

    An outage is not transient: see is_outage().

    Args:
        exc: Any exception.

    Returns:
        True if the request can be sent again.
    """
    api_error = api_error_of(exc)
    if api_error is None:
        return False

    if isinstance(api_error, gs.MwaAsvoApiErrorServer):
        return getattr(api_error, "error_code", None) in TRANSIENT_ERROR_CODES

    if isinstance(api_error, gs.MwaAsvoApiErrorHttp):
        return True

    if isinstance(api_error, gs.MwaAsvoApiErrorBadStatus):
        status = getattr(api_error, "status", None)
        return isinstance(status, int) and (
            status == HTTPStatus.TOO_MANY_REQUESTS or HTTPStatus.INTERNAL_SERVER_ERROR <= status < HTTP_SERVER_ERROR_END
        )

    return False
