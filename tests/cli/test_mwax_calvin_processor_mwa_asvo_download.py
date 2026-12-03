"""Tests for the MWA ASVO download of mwax_calvin_processor with the giant-squid library."""

import os
import tarfile
from unittest.mock import patch

import mwa_giant_squid as gs
import tests_common
from tests_fake_giant_squid import ACACIA_URL_TEMPLATE, FakeMwaAsvoClient
from tests_fakedb import FakeMWAXDBHandler

from mwax_mover.calvin.pipeline import CalvinJobType
from mwax_mover.cli.mwax_calvin_processor import MWAXCalvinProcessor
from mwax_mover.mwa_asvo.client import ENV_HTTPS_PROXY, ENV_NO_PROXY

CHECK_REMOTE_FILE_EXISTS = "mwax_mover.cli.mwax_calvin_processor.check_remote_file_exists"
CREATE_CLIENT = "mwax_mover.cli.mwax_calvin_processor.create_client"

OBS_ID = 1444927824
JOB_ID = 1021186
MEMBER_NAME = f"{OBS_ID}_metafits.fits"
TEST_RETRY_SECONDS = 120.0
TEST_PROXY = "http://localhost:3128"
TEST_NO_PROXY = "asvo.mwatelescope.org"


def make_processor(input_path: str) -> tuple[MWAXCalvinProcessor, FakeMwaAsvoClient]:
    mcal = MWAXCalvinProcessor()
    mcal.obs_id = OBS_ID
    mcal.asvo_job_id = JOB_ID
    mcal.mwa_asvo_download_url = ACACIA_URL_TEMPLATE.format(obs_id=OBS_ID, job_id=JOB_ID)
    mcal.cfg_proc_job_input_path = input_path
    mcal.cfg_download_mwa_asvo_retry_seconds = TEST_RETRY_SECONDS
    mcal.acacia_projects_profile = "profile"
    mcal.acacia_projects_bucket = "bucket"
    client = FakeMwaAsvoClient()
    mcal.mwa_asvo_client = client  # ty: ignore[invalid-assignment]
    return mcal, client


def write_tar(input_path: str) -> None:
    """Write the tar file that a download of the job makes."""
    member = os.path.join(input_path, "member.src")
    with open(member, "w", encoding="UTF-8") as f:
        f.write("data")
    with tarfile.open(os.path.join(input_path, f"{OBS_ID}_{JOB_ID}_vis.tar"), "w") as tar:
        tar.add(member, arcname=MEMBER_NAME)
    os.remove(member)


def test_download_uses_the_library_and_extracts_the_tar(tmp_path):
    mcal, client = make_processor(str(tmp_path))
    calls = []

    def download(job_id, options):
        calls.append((job_id, options))
        write_tar(str(tmp_path))
        return "job"

    client.download_job = download

    with patch(CHECK_REMOTE_FILE_EXISTS, return_value=True):
        success, message, retry = mcal.download_mwa_asvo_data()

    assert (success, message, retry) == (True, "", True)
    job_id, options = calls[0]
    assert job_id == JOB_ID
    assert options.keep_tar is True
    assert options.job_subdirectory is False
    assert options.retry_duration == TEST_RETRY_SECONDS
    assert str(options.download_dir) == str(tmp_path)
    # Extracted, and the tar file is removed
    assert os.path.exists(os.path.join(tmp_path, MEMBER_NAME))
    assert not os.path.exists(os.path.join(tmp_path, f"{OBS_ID}_{JOB_ID}_vis.tar"))


def test_expired_job_is_not_retried(tmp_path):
    mcal, client = make_processor(str(tmp_path))
    client.download_results = [gs.MwaAsvoErrorJobExpired("expired")]

    with patch(CHECK_REMOTE_FILE_EXISTS, return_value=True):
        success, message, retry = mcal.download_mwa_asvo_data()

    assert not success
    assert not retry
    assert "has expired" in message


def test_missing_job_is_not_retried(tmp_path):
    mcal, client = make_processor(str(tmp_path))
    client.download_results = [gs.MwaAsvoErrorNoMwaAsvoJob("no job")]

    with patch(CHECK_REMOTE_FILE_EXISTS, return_value=True):
        success, _message, retry = mcal.download_mwa_asvo_data()

    assert not success
    assert not retry


def test_other_download_errors_are_retried(tmp_path):
    mcal, client = make_processor(str(tmp_path))
    client.download_results = [gs.MwaAsvoErrorHashMismatch("hash")]

    with patch(CHECK_REMOTE_FILE_EXISTS, return_value=True):
        success, message, retry = mcal.download_mwa_asvo_data()

    assert not success
    assert retry
    assert "MwaAsvoErrorHashMismatch" in message


def test_client_is_made_once_with_the_download_proxy(tmp_path):
    mcal, _client = make_processor(str(tmp_path))
    mcal.mwa_asvo_client = None
    mcal.cfg_gs_api_timeout_seconds = 30.0
    mcal.cfg_download_https_proxy = TEST_PROXY
    mcal.cfg_download_no_proxy = TEST_NO_PROXY

    with patch(CREATE_CLIENT, return_value="client") as mock_create:
        assert mcal.get_mwa_asvo_client() == "client"
        assert mcal.get_mwa_asvo_client() == "client"

    mock_create.assert_called_once_with(30.0, proxy_env_vars={ENV_HTTPS_PROXY: TEST_PROXY, ENV_NO_PROXY: TEST_NO_PROXY})


def test_processor_reads_the_giant_squid_settings():
    tests_common.setup_test_directories("mwax_calvin_processor")
    mcal = MWAXCalvinProcessor()
    mcal.hostname = "calvin99"
    mcal.initialise(
        tests_common.render_test_config("mwax_calvin_processor"),
        1234567890,
        1234,
        None,
        CalvinJobType.realtime,
        "https//test.test",
        [123],
        FakeMWAXDBHandler(),
    )

    assert mcal.cfg_gs_api_timeout_seconds == 60.0
    assert mcal.cfg_download_mwa_asvo_retry_seconds == 900.0
    assert mcal.mwa_asvo_client is None
