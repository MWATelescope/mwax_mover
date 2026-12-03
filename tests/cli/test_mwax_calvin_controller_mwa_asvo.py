"""Tests for how mwax_calvin_controller handles MWA ASVO results from the giant-squid library."""

from datetime import UTC, datetime
from unittest.mock import patch

import mwa_giant_squid as gs
import pytest
import tests_common
from tests_fake_giant_squid import FakeMwaAsvoClient, make_job, make_server_error, submitted
from tests_fakedb import FakeMWAXDBHandler

from mwax_mover.cli.mwax_calvin_controller import MWAXCalvinController
from mwax_mover.mwa_asvo.errors import (
    ERROR_CODE_DB_CONNECTION_FAILED,
    ERROR_CODE_EXT_SERVICE_UNAVAILABLE,
)
from mwax_mover.mwa_asvo.jobs import MWAASVOJob

UPDATE_JOB_STATUS = "mwax_mover.cli.mwax_calvin_controller.update_calibration_request_mwa_asvo_job_status"
CREATE_SBATCH = "mwax_mover.cli.mwax_calvin_controller.create_sbatch_script"

OBS_ID = 1115977528
REQUEST_ID = 42
JOB_ID = 1001
NO_WAIT = 0.0


def make_controller() -> tuple[MWAXCalvinController, FakeMwaAsvoClient]:
    mcal = MWAXCalvinController()
    mcal.db_handler = FakeMWAXDBHandler()
    helper = mcal.mwa_asvo_helper
    helper.retry_initial_wait_seconds = NO_WAIT
    helper.retry_jitter_seconds = NO_WAIT
    client = FakeMwaAsvoClient()
    helper.client = client  # ty: ignore[invalid-assignment]
    return mcal, client


def test_new_job_is_recorded_in_the_database():
    mcal, client = make_controller()
    client.submit_results = [submitted(JOB_ID)]

    with patch(UPDATE_JOB_STATUS) as mock_update:
        assert mcal.mwa_asvo_add_new_asvo_job(REQUEST_ID, OBS_ID, bulk_request=False)

    args = mock_update.call_args.args
    assert args[1] == [REQUEST_ID]
    assert args[2] == JOB_ID
    assert args[5] is None  # no error


def test_outage_does_not_fail_the_request():
    mcal, client = make_controller()
    client.submit_results = [make_server_error(ERROR_CODE_EXT_SERVICE_UNAVAILABLE)]

    with patch(UPDATE_JOB_STATUS) as mock_update:
        assert not mcal.mwa_asvo_add_new_asvo_job(REQUEST_ID, OBS_ID, bulk_request=False)

    mock_update.assert_not_called()
    assert mcal.mwa_asvo_helper.mwa_asvo_outage_datetime is not None
    assert mcal.giant_squid_errors == 0


def test_transient_error_after_all_retries_does_not_fail_the_request():
    mcal, client = make_controller()
    attempts = mcal.mwa_asvo_helper.retry_attempts
    client.submit_results = [make_server_error(ERROR_CODE_DB_CONNECTION_FAILED) for _ in range(attempts)]

    with patch(UPDATE_JOB_STATUS) as mock_update:
        assert not mcal.mwa_asvo_add_new_asvo_job(REQUEST_ID, OBS_ID, bulk_request=False)

    mock_update.assert_not_called()
    assert len(client.submit_calls) == attempts
    assert mcal.giant_squid_errors == 1
    assert not mcal.mwa_asvo_helper.does_request_exist(REQUEST_ID)


def test_definitive_error_fails_the_request():
    mcal, client = make_controller()
    client.submit_results = [make_server_error("VALID_OBS_NOT_FOUND")]

    with patch(UPDATE_JOB_STATUS) as mock_update:
        assert not mcal.mwa_asvo_add_new_asvo_job(REQUEST_ID, OBS_ID, bulk_request=False)

    args = mock_update.call_args.args
    assert args[1] == [REQUEST_ID]
    assert "VALID_OBS_NOT_FOUND" in args[5]
    assert mcal.giant_squid_errors == 1


def test_update_tracked_jobs_outage_is_not_counted_as_an_error():
    mcal, client = make_controller()
    mcal.running = True
    track(mcal, gs.JobState.Queued)
    client.get_jobs_results = [make_server_error(ERROR_CODE_EXT_SERVICE_UNAVAILABLE)]

    mcal.mwa_asvo_update_tracked_jobs()

    assert mcal.giant_squid_errors == 0
    assert mcal.mwa_asvo_helper.mwa_asvo_outage_datetime is not None


def track(mcal: MWAXCalvinController, job_state: gs.JobState, is_expired: bool = False) -> MWAASVOJob:
    job = MWAASVOJob(request_id=REQUEST_ID, obs_id=OBS_ID, job_id=JOB_ID, bulk_request=False)
    job.submitted_datetime = datetime.now(UTC)
    asvo_job = make_job(JOB_ID, OBS_ID, job_state, is_expired=is_expired, error_text="no files", error_code=7)
    job.job_state = asvo_job.job_state
    job.is_expired = asvo_job.is_expired
    job.error_text = asvo_job.error_text
    job.error_code = asvo_job.error_code
    if asvo_job.product is not None:
        job.download_url = asvo_job.product.files[0].url
    mcal.mwa_asvo_helper.current_asvo_jobs.append(job)
    return job


@pytest.mark.parametrize(
    ("job_state", "is_expired", "expected_text"),
    [
        (gs.JobState.Error, False, "Error code: 7. Error: no files"),
        (gs.JobState.Completed, True, "download links have expired"),
    ],
)
def test_failed_or_expired_jobs_fail_the_request(job_state, is_expired, expected_text):
    mcal, _client = make_controller()
    job = track(mcal, job_state, is_expired)

    with patch(UPDATE_JOB_STATUS) as mock_update, patch(CREATE_SBATCH) as mock_create:
        mcal.mwa_asvo_submit_ready_asvo_jobs_to_slurm()

    mock_create.assert_not_called()
    assert expected_text in mock_update.call_args.args[5]
    assert job.remove_from_list
    assert mcal.mwa_asvo_errors == 1


def test_ready_job_is_submitted_to_slurm_with_its_url_and_job_id():
    mcal, _client = make_controller()
    job = track(mcal, gs.JobState.Completed)

    with (
        patch(UPDATE_JOB_STATUS) as mock_update,
        patch(CREATE_SBATCH, return_value="script") as mock_create,
        # The submit fails, so no database is needed. Only the script arguments matter here.
        patch("mwax_mover.cli.mwax_calvin_controller.submit_sbatch", side_effect=OSError("no sbatch")),
    ):
        mcal.mwa_asvo_submit_ready_asvo_jobs_to_slurm()

    mock_update.assert_not_called()
    extra_args = mock_create.call_args.args[6]
    assert f'--mwa-asvo-download-url="{job.download_url}"' in extra_args
    assert f"--asvo-job-id={JOB_ID}" in extra_args


def test_in_progress_job_is_not_submitted_to_slurm():
    mcal, _client = make_controller()
    track(mcal, gs.JobState.Queued)

    with patch(UPDATE_JOB_STATUS) as mock_update, patch(CREATE_SBATCH) as mock_create:
        mcal.mwa_asvo_submit_ready_asvo_jobs_to_slurm()

    mock_update.assert_not_called()
    mock_create.assert_not_called()


def test_controller_quits_at_start_up_without_an_api_key(monkeypatch):
    monkeypatch.delenv(gs.ENV_MWA_ASVO_API_KEY, raising=False)
    tests_common.setup_test_directories("mwax_calvin_controller")
    mcal = MWAXCalvinController()
    mcal.hostname = "calvin99"

    with pytest.raises(SystemExit):
        mcal.initialise(tests_common.render_test_config("mwax_calvin_controller"), FakeMWAXDBHandler())


def test_controller_reads_the_api_timeout():
    tests_common.setup_test_directories("mwax_calvin_controller")
    mcal = MWAXCalvinController()
    mcal.hostname = "calvin99"

    mcal.initialise(tests_common.render_test_config("mwax_calvin_controller"), FakeMWAXDBHandler())

    assert mcal.cfg_gs_api_timeout_seconds == 60.0
    assert mcal.mwa_asvo_helper.api_timeout_seconds == 60.0
    # The client is made only when it is first needed
    assert mcal.mwa_asvo_helper.client is None
