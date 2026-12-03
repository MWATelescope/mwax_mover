"""Make an MWA ASVO client with the giant-squid library, and send requests with retries.

create_client() makes an mwa_giant_squid.MwaAsvoClient. It reads the environment as the
giant-squid command does (MWA_ASVO_API_KEY is required, MWA_ASVO_HOST is optional) and
caches the session in $HOME/.mwa-asvo/tokens.json, which the command also uses. MWA ASVO
allows only a few logins each minute, so make one client and keep it.

call_with_retry() sends a request again when it fails with a transient error (see
mwa_asvo.errors.is_transient). Other errors, and the last transient error, are raised as
the library raised them.

read_api_timeout_seconds() reads the API timeout from the [giant squid] section of a
config file.
"""

import logging
import os
from collections.abc import Callable
from configparser import ConfigParser
from typing import TypeVar

import mwa_giant_squid as gs
from tenacity import RetryCallState, Retrying, retry_if_exception, stop_after_attempt, wait_exponential_jitter

from mwax_mover.constants import CONFIG_KEY_GIANT_SQUID_API_TIMEOUT_SECONDS, SECTION_GIANT_SQUID
from mwax_mover.core.config import read_optional_config
from mwax_mover.core.env import scoped_env_vars
from mwax_mover.mwa_asvo.errors import is_transient

logger = logging.getLogger(__name__)

# How many times call_with_retry() sends a request that fails with a transient error,
# the first time included.
MWA_ASVO_RETRY_ATTEMPTS = 4

# The wait before the first retry, in seconds. Each wait is double the one before
# (10, 20, 40 s), plus a random jitter of up to MWA_ASVO_RETRY_JITTER_SECONDS.
MWA_ASVO_RETRY_INITIAL_WAIT_SECONDS = 10.0
MWA_ASVO_RETRY_JITTER_SECONDS = 1.0

# The proxy environment variables that the HTTP clients of the library read.
ENV_HTTPS_PROXY = "HTTPS_PROXY"
ENV_NO_PROXY = "NO_PROXY"

T = TypeVar("T")


def api_key_is_set() -> bool:
    """Is the MWA ASVO API key in the environment?

    Returns:
        True if MWA_ASVO_API_KEY is set and not empty.
    """
    return bool(os.environ.get(gs.ENV_MWA_ASVO_API_KEY))


def create_client(api_timeout_seconds: float, proxy_env_vars: dict[str, str] | None = None) -> gs.MwaAsvoClient:
    """Make an MWA ASVO client. It logs in to MWA ASVO.

    Args:
        api_timeout_seconds: The time limit, in seconds, for one API request. In a
            download it is the longest time to wait for the next data, not a limit
            on the whole download.
        proxy_env_vars: Proxy environment variables for the HTTP clients of this
            client, for example {"HTTPS_PROXY": ..., "NO_PROXY": ...}, or None. The
            library reads them only when it makes the client, so they are set only
            while it does. The rest of the process does not see them.

    Returns:
        The client.

    Raises:
        MwaAsvoErrorApi: MWA_ASVO_API_KEY is not set, or the login failed. Its
            ``source`` is the MwaAsvoApiError.
        MwaAsvoError: MWA_ASVO_API_TIMEOUT is set but not valid.
    """
    config = gs.client_config_from_env()
    config.api_timeout = float(api_timeout_seconds)

    with scoped_env_vars(proxy_env_vars or {}):
        return gs.MwaAsvoClient(config)


def call_with_retry(
    description: str,
    request: Callable[[], T],
    attempts: int = MWA_ASVO_RETRY_ATTEMPTS,
    initial_wait_seconds: float = MWA_ASVO_RETRY_INITIAL_WAIT_SECONDS,
    jitter_seconds: float = MWA_ASVO_RETRY_JITTER_SECONDS,
) -> T:
    """Send an MWA ASVO request, and send it again if it fails with a transient error.

    Args:
        description: What the request is, for the log.
        request: The function that sends the request.
        attempts: How many times to send the request, the first time included.
        initial_wait_seconds: The wait before the first retry. Each wait is double
            the one before.
        jitter_seconds: The most random time to add to each wait.

    Returns:
        What request returns.

    Raises:
        Exception: The exception of the request, as the library raised it: an error
            that is not transient at once, or the last transient error.
    """

    def log_retry(retry_state: RetryCallState) -> None:
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        wait = retry_state.next_action.sleep if retry_state.next_action else 0.0
        logger.warning(
            f"{description}: attempt {retry_state.attempt_number}/{attempts} failed with a transient"
            f" error. Retrying in {wait:.1f}s. Error: {type(exc).__name__}: {exc}"
        )

    retrying = Retrying(
        retry=retry_if_exception(is_transient),
        stop=stop_after_attempt(attempts),
        wait=wait_exponential_jitter(multiplier=initial_wait_seconds, jitter=jitter_seconds),
        before_sleep=log_retry,
        reraise=True,
    )
    return retrying(request)


def read_api_timeout_seconds(config: ConfigParser) -> float:
    """Read the MWA ASVO API timeout from the [giant squid] section of a config file.

    Args:
        config: The config file, already read.

    Returns:
        The value of api_timeout_seconds, or the library's DEFAULT_API_TIMEOUT if the
        key is not there.

    Raises:
        ValueError: The value is not a number, or is not more than 0.
    """
    value = read_optional_config(config, SECTION_GIANT_SQUID, CONFIG_KEY_GIANT_SQUID_API_TIMEOUT_SECONDS)
    if value is None:
        return gs.DEFAULT_API_TIMEOUT

    timeout_seconds = float(value)
    if timeout_seconds <= 0:
        raise ValueError(
            f"[{SECTION_GIANT_SQUID}] {CONFIG_KEY_GIANT_SQUID_API_TIMEOUT_SECONDS} must be more than 0, not {value}."
        )
    return timeout_seconds
