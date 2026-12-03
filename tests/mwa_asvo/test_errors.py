"""Tests for mwa_asvo.errors: the classification of giant-squid library exceptions."""

import mwa_giant_squid as gs
import pytest

from mwax_mover.mwa_asvo.errors import (
    ERROR_CODE_DB_CONNECTION_FAILED,
    ERROR_CODE_DB_QUERY_FAILED,
    ERROR_CODE_EXT_SERVICE_UNAVAILABLE,
    ERROR_CODE_INTERNAL_ERROR,
    ERROR_CODE_JOB_ALREADY_SUBMITTED,
    ERROR_CODE_OUTAGE_IN_PROGRESS,
    is_job_already_submitted,
    is_outage,
    is_transient,
    server_error_code,
)
from tests_fake_giant_squid import (
    HTTP_STATUS_CONFLICT,
    HTTP_STATUS_NOT_FOUND,
    HTTP_STATUS_SERVICE_UNAVAILABLE,
    HTTP_STATUS_TOO_MANY_REQUESTS,
    make_bad_status_error,
    make_server_error,
    make_wrapped_api_error,
)


@pytest.mark.parametrize("error_code", [ERROR_CODE_OUTAGE_IN_PROGRESS, ERROR_CODE_EXT_SERVICE_UNAVAILABLE])
def test_outage_error_codes_are_outages_and_not_transient(error_code):
    error = make_server_error(error_code)

    assert is_outage(error)
    assert not is_transient(error)
    assert not is_job_already_submitted(error)


@pytest.mark.parametrize(
    "error_code", [ERROR_CODE_DB_CONNECTION_FAILED, ERROR_CODE_DB_QUERY_FAILED, ERROR_CODE_INTERNAL_ERROR]
)
def test_transient_error_codes_are_transient(error_code):
    error = make_server_error(error_code)

    assert is_transient(error)
    assert not is_outage(error)


def test_job_already_submitted():
    error = make_server_error(ERROR_CODE_JOB_ALREADY_SUBMITTED, HTTP_STATUS_CONFLICT)

    assert is_job_already_submitted(error)
    assert not is_transient(error)
    assert not is_outage(error)


def test_other_server_error_codes_are_definitive():
    # A 5xx status does not make a server error transient: only its error code does.
    error = make_server_error("EXT_STAGING_SERVICE_ERROR", HTTP_STATUS_SERVICE_UNAVAILABLE)

    assert not is_transient(error)
    assert not is_outage(error)
    assert not is_job_already_submitted(error)


def test_http_errors_are_transient():
    assert is_transient(gs.MwaAsvoApiErrorHttp("connection refused"))


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (HTTP_STATUS_SERVICE_UNAVAILABLE, True),
        (HTTP_STATUS_TOO_MANY_REQUESTS, True),
        (HTTP_STATUS_NOT_FOUND, False),
    ],
)
def test_bad_status_is_transient_only_for_429_and_5xx(status, expected):
    assert is_transient(make_bad_status_error(status)) is expected


def test_wrapped_api_errors_are_classified_by_their_source():
    assert is_outage(make_wrapped_api_error(make_server_error(ERROR_CODE_OUTAGE_IN_PROGRESS)))
    assert is_transient(make_wrapped_api_error(make_server_error(ERROR_CODE_INTERNAL_ERROR)))
    assert server_error_code(make_wrapped_api_error(make_server_error(ERROR_CODE_DB_QUERY_FAILED))) == (
        ERROR_CODE_DB_QUERY_FAILED
    )


def test_other_exceptions_are_not_classified():
    for error in (ValueError("x"), gs.MwaAsvoErrorJobExpired("expired"), gs.MwaAsvoApiErrorMissingAuthKey("no key")):
        assert not is_outage(error)
        assert not is_transient(error)
        assert not is_job_already_submitted(error)
        assert server_error_code(error) is None
