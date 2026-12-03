"""Tests for mwa_asvo.client: making the giant-squid client, and the retry of transient errors."""

import os
from configparser import ConfigParser
from unittest.mock import patch

import mwa_giant_squid as gs
import pytest
from tests_fake_giant_squid import make_server_error

from mwax_mover.mwa_asvo.client import (
    ENV_HTTPS_PROXY,
    ENV_NO_PROXY,
    api_key_is_set,
    call_with_retry,
    create_client,
    read_api_timeout_seconds,
)
from mwax_mover.mwa_asvo.errors import (
    ERROR_CODE_INTERNAL_ERROR,
    ERROR_CODE_JOB_ALREADY_SUBMITTED,
    ERROR_CODE_OUTAGE_IN_PROGRESS,
)

TEST_ATTEMPTS = 4
NO_WAIT = 0.0
TEST_API_KEY = "test-api-key"
TEST_PROXY = "http://localhost:3128"
TEST_NO_PROXY = "asvo.mwatelescope.org"


class Request:
    """A request that raises the given exceptions in order, then returns 'ok'."""

    def __init__(self, *errors: BaseException):
        self.errors = list(errors)
        self.calls = 0

    def __call__(self) -> str:
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return "ok"


def retry(request: Request) -> str:
    return call_with_retry(
        "test", request, attempts=TEST_ATTEMPTS, initial_wait_seconds=NO_WAIT, jitter_seconds=NO_WAIT
    )


def test_transient_errors_are_retried_until_the_request_works():
    request = Request(make_server_error(ERROR_CODE_INTERNAL_ERROR), gs.MwaAsvoApiErrorHttp("timeout"))

    assert retry(request) == "ok"
    assert request.calls == 3


def test_the_last_transient_error_is_raised_after_all_attempts():
    errors = [make_server_error(ERROR_CODE_INTERNAL_ERROR) for _ in range(TEST_ATTEMPTS)]
    request = Request(*errors)

    with pytest.raises(gs.MwaAsvoApiErrorServer) as excinfo:
        retry(request)

    assert excinfo.value is errors[-1]
    assert request.calls == TEST_ATTEMPTS


@pytest.mark.parametrize(
    "error",
    [
        make_server_error(ERROR_CODE_OUTAGE_IN_PROGRESS),
        make_server_error(ERROR_CODE_JOB_ALREADY_SUBMITTED),
        gs.MwaAsvoApiErrorInvalidParameter("bad"),
        ValueError("not a library error"),
    ],
)
def test_other_errors_are_not_retried(error):
    request = Request(error)

    with pytest.raises(type(error)):
        retry(request)

    assert request.calls == 1


def test_create_client_sets_the_proxy_only_while_it_makes_the_client(monkeypatch):
    monkeypatch.setenv(gs.ENV_MWA_ASVO_API_KEY, TEST_API_KEY)
    monkeypatch.delenv(ENV_HTTPS_PROXY, raising=False)
    monkeypatch.delenv(ENV_NO_PROXY, raising=False)
    seen: dict = {}

    def fake_client(config):
        seen["timeout"] = config.api_timeout
        seen["https_proxy"] = os.environ.get(ENV_HTTPS_PROXY)
        seen["no_proxy"] = os.environ.get(ENV_NO_PROXY)
        return "client"

    with patch("mwax_mover.mwa_asvo.client.gs.MwaAsvoClient", side_effect=fake_client):
        client = create_client(30, proxy_env_vars={ENV_HTTPS_PROXY: TEST_PROXY, ENV_NO_PROXY: TEST_NO_PROXY})

    assert client == "client"
    assert seen == {"timeout": 30.0, "https_proxy": TEST_PROXY, "no_proxy": TEST_NO_PROXY}
    assert ENV_HTTPS_PROXY not in os.environ
    assert ENV_NO_PROXY not in os.environ


def test_create_client_without_an_api_key_raises(monkeypatch):
    monkeypatch.delenv(gs.ENV_MWA_ASVO_API_KEY, raising=False)

    with pytest.raises(gs.MwaAsvoErrorApi):
        create_client(30)


def test_api_key_is_set(monkeypatch):
    monkeypatch.delenv(gs.ENV_MWA_ASVO_API_KEY, raising=False)
    assert not api_key_is_set()

    monkeypatch.setenv(gs.ENV_MWA_ASVO_API_KEY, "")
    assert not api_key_is_set()

    monkeypatch.setenv(gs.ENV_MWA_ASVO_API_KEY, TEST_API_KEY)
    assert api_key_is_set()


def make_config(value: str | None) -> ConfigParser:
    config = ConfigParser()
    config.add_section("giant squid")
    if value is not None:
        config.set("giant squid", "api_timeout_seconds", value)
    return config


def test_read_api_timeout_seconds():
    assert read_api_timeout_seconds(make_config("15")) == 15.0
    assert read_api_timeout_seconds(make_config(None)) == gs.DEFAULT_API_TIMEOUT


@pytest.mark.parametrize("value", ["0", "-1", "abc"])
def test_read_api_timeout_seconds_refuses_bad_values(value):
    with pytest.raises(ValueError):
        read_api_timeout_seconds(make_config(value))
