"""
tests/cli/conftest.py

Fixtures for the tests of the command line programs.
"""

import mwa_giant_squid as gs
import pytest

# A dummy MWA ASVO API key. No test sends it: the tests never connect to MWA ASVO.
TEST_MWA_ASVO_API_KEY = "test-mwa-asvo-api-key"


@pytest.fixture(autouse=True)
def mwa_asvo_api_key(monkeypatch):
    """Set MWA_ASVO_API_KEY, which mwax_calvin_controller needs at start-up.

    The giant-squid library reads the key from the environment. The controller
    quits at start-up if it is not set, as it did if the giant-squid binary
    was not there.
    """
    monkeypatch.setenv(gs.ENV_MWA_ASVO_API_KEY, TEST_MWA_ASVO_API_KEY)
