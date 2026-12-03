"""Tests for mwa_asvo.jobs: MWAASVOHelper and MWAASVOJob, with a fake giant-squid client."""

import logging
import time
from datetime import UTC, datetime

import mwa_giant_squid as gs
import pytest
from tests_fake_giant_squid import (
    FakeMwaAsvoClient,
    make_job,
    make_server_error,
    submitted,
)

from mwax_mover.mwa_asvo.errors import (
    ERROR_CODE_INTERNAL_ERROR,
    ERROR_CODE_JOB_ALREADY_SUBMITTED,
    ERROR_CODE_OUTAGE_IN_PROGRESS,
)
from mwax_mover.mwa_asvo.jobs import MWAASVOHelper, MWAASVOJob, get_acacia_download_url, is_reusable_job

logger = logging.getLogger(__name__)

OBS_ID = 1115977528
OTHER_OBS_ID = 1115977600
REQUEST_ID = 42
JOB_ID = 1001
OLDER_JOB_ID = 990
NEWER_JOB_ID = 995
RESUBMITTED_JOB_ID = 1002
NO_WAIT = 0.0


def make_helper() -> tuple[MWAASVOHelper, FakeMwaAsvoClient]:
    helper = MWAASVOHelper()
    helper.retry_initial_wait_seconds = NO_WAIT
    helper.retry_jitter_seconds = NO_WAIT
    client = FakeMwaAsvoClient()
    helper.client = client  # ty: ignore[invalid-assignment]
    return helper, client


#
# submit_download_job
#
def test_submit_download_job_tracks_the_new_job():
    helper, client = make_helper()
    client.submit_results = [submitted(JOB_ID)]

    job = helper.submit_download_job(REQUEST_ID, OBS_ID, bulk_request=False)

    assert job.job_id == JOB_ID
    assert job.request_ids == [REQUEST_ID]
    assert helper.current_asvo_jobs == [job]
    assert helper.does_request_exist(REQUEST_ID)

    params = client.submit_calls[0]
    assert params.obs_id == OBS_ID
    assert params.delivery == gs.DeliveryDestination.Acacia
    assert params.allow_resubmit is False


def test_submit_download_job_retries_transient_errors():
    helper, client = make_helper()
    client.submit_results = [make_server_error(ERROR_CODE_INTERNAL_ERROR), submitted(JOB_ID)]

    job = helper.submit_download_job(REQUEST_ID, OBS_ID, bulk_request=False)

    assert job.job_id == JOB_ID
    assert len(client.submit_calls) == 2


def test_submit_download_job_outage_is_raised_and_recorded():
    helper, client = make_helper()
    client.submit_results = [make_server_error(ERROR_CODE_OUTAGE_IN_PROGRESS)]

    with pytest.raises(gs.MwaAsvoApiErrorServer):
        helper.submit_download_job(REQUEST_ID, OBS_ID, bulk_request=False)

    assert helper.mwa_asvo_outage_datetime is not None
    assert helper.current_asvo_jobs == []
    assert len(client.submit_calls) == 1


def test_submit_download_job_already_submitted_uses_the_newest_reusable_job():
    helper, client = make_helper()
    client.submit_results = [make_server_error(ERROR_CODE_JOB_ALREADY_SUBMITTED)]
    client.get_jobs_results = [
        [
            make_job(OLDER_JOB_ID, OBS_ID, gs.JobState.Queued, created=datetime(2026, 11, 1, tzinfo=UTC)),
            make_job(NEWER_JOB_ID, OBS_ID, gs.JobState.Completed, created=datetime(2026, 11, 2, tzinfo=UTC)),
            make_job(JOB_ID, OBS_ID, gs.JobState.Error, created=datetime(2026, 11, 3, tzinfo=UTC)),
        ]
    ]

    job = helper.submit_download_job(REQUEST_ID, OBS_ID, bulk_request=True)

    assert job.job_id == NEWER_JOB_ID
    assert job.bulk_request is True
    assert len(client.submit_calls) == 1
    jobs_filter = client.get_jobs_calls[0]
    assert jobs_filter is not None
    assert list(jobs_filter.obs_ids) == [OBS_ID]
    assert list(jobs_filter.job_types) == [gs.JobType.Visibility]


def test_submit_download_job_already_submitted_resubmits_when_no_job_is_reusable():
    helper, client = make_helper()
    client.submit_results = [make_server_error(ERROR_CODE_JOB_ALREADY_SUBMITTED), submitted(RESUBMITTED_JOB_ID)]
    client.get_jobs_results = [[make_job(OLDER_JOB_ID, OBS_ID, gs.JobState.Completed, is_expired=True)]]

    job = helper.submit_download_job(REQUEST_ID, OBS_ID, bulk_request=False)

    assert job.job_id == RESUBMITTED_JOB_ID
    assert [params.allow_resubmit for params in client.submit_calls] == [False, True]


def test_submit_download_job_definitive_error_is_raised_at_once():
    helper, client = make_helper()
    client.submit_results = [make_server_error("VALID_OBS_NOT_FOUND")]

    with pytest.raises(gs.MwaAsvoApiErrorServer):
        helper.submit_download_job(REQUEST_ID, OBS_ID, bulk_request=False)

    assert len(client.submit_calls) == 1
    assert helper.mwa_asvo_outage_datetime is None


#
# is_reusable_job / get_acacia_download_url
#
def test_is_reusable_job():
    assert is_reusable_job(make_job(JOB_ID, OBS_ID, gs.JobState.Queued))
    assert is_reusable_job(make_job(JOB_ID, OBS_ID, gs.JobState.Completed))
    assert not is_reusable_job(make_job(JOB_ID, OBS_ID, gs.JobState.Completed, is_expired=True))
    assert not is_reusable_job(make_job(JOB_ID, OBS_ID, gs.JobState.Error))
    assert not is_reusable_job(make_job(JOB_ID, OBS_ID, gs.JobState.Cancelled))
    assert not is_reusable_job(make_job(JOB_ID, OBS_ID, gs.JobState.Queued, delivery=gs.DeliveryDestination.Scratch))


def test_get_acacia_download_url():
    completed = make_job(JOB_ID, OBS_ID, gs.JobState.Completed)
    assert completed.product is not None
    assert get_acacia_download_url(completed) == completed.product.files[0].url

    assert get_acacia_download_url(make_job(JOB_ID, OBS_ID, gs.JobState.Queued)) is None
    scratch = make_job(JOB_ID, OBS_ID, gs.JobState.Completed, delivery=gs.DeliveryDestination.Scratch)
    assert get_acacia_download_url(scratch) is None


#
# update_all_job_status
#
def track(helper: MWAASVOHelper, job_id: int, obs_id: int) -> MWAASVOJob:
    job = MWAASVOJob(request_id=REQUEST_ID, obs_id=obs_id, job_id=job_id, bulk_request=False)
    job.submitted_datetime = datetime.now(UTC)
    helper.current_asvo_jobs.append(job)
    return job


def test_update_all_job_status_updates_and_removes_jobs():
    helper, client = make_helper()
    ready = track(helper, JOB_ID, OBS_ID)
    failed = track(helper, NEWER_JOB_ID, OTHER_OBS_ID)
    gone = track(helper, OLDER_JOB_ID, OTHER_OBS_ID)
    asvo_ready = make_job(JOB_ID, OBS_ID, gs.JobState.Completed)
    client.get_jobs_results = [
        [asvo_ready, make_job(NEWER_JOB_ID, OTHER_OBS_ID, gs.JobState.Error, error_text="failed", error_code=7)]
    ]

    helper.update_all_job_status()

    jobs_filter = client.get_jobs_calls[0]
    assert jobs_filter is not None
    assert list(jobs_filter.job_ids) == sorted([JOB_ID, NEWER_JOB_ID, OLDER_JOB_ID])
    assert asvo_ready.product is not None

    assert ready.job_state == gs.JobState.Completed
    assert ready.download_url == asvo_ready.product.files[0].url
    assert ready.is_ready()
    assert not ready.is_in_progress()

    assert failed.job_state == gs.JobState.Error
    assert failed.error_text == "failed"
    assert failed.error_code == 7
    assert not failed.is_ready()

    # Not returned by MWA ASVO any more, so no longer tracked
    assert helper.current_asvo_jobs == [ready, failed]
    assert gone not in helper.current_asvo_jobs


def test_update_all_job_status_expired_job_is_not_ready():
    helper, client = make_helper()
    job = track(helper, JOB_ID, OBS_ID)
    client.get_jobs_results = [[make_job(JOB_ID, OBS_ID, gs.JobState.Completed, is_expired=True)]]

    helper.update_all_job_status()

    assert job.is_expired
    assert not job.is_ready()
    assert job.state_text() == "completed (expired)"


def test_update_all_job_status_with_no_tracked_jobs_sends_no_request():
    helper, client = make_helper()

    helper.update_all_job_status()

    assert client.get_jobs_calls == []


def test_update_all_job_status_outage_is_raised_and_recorded():
    helper, client = make_helper()
    job = track(helper, JOB_ID, OBS_ID)
    client.get_jobs_results = [make_server_error(ERROR_CODE_OUTAGE_IN_PROGRESS)]

    with pytest.raises(gs.MwaAsvoApiErrorServer):
        helper.update_all_job_status()

    assert helper.mwa_asvo_outage_datetime is not None
    # The jobs are kept
    assert helper.current_asvo_jobs == [job]


#
# MWAASVOJob
#
def test_new_job_state():
    job = MWAASVOJob(request_id=REQUEST_ID, obs_id=OBS_ID, job_id=JOB_ID, bulk_request=False)
    job.submitted_datetime = datetime.now(UTC)

    assert job.job_state is None
    assert job.state_text() == "unknown"
    assert job.is_in_progress()
    assert not job.is_ready()
    assert job.get_status()["state"] == "unknown"


#
# Integration: the real MWA ASVO. Needs MWA_ASVO_API_KEY.
#
@pytest.mark.integration
def test_mwa_asvo_helper():
    asvo: MWAASVOHelper = MWAASVOHelper()

    asvo.initialise(api_timeout_seconds=gs.DEFAULT_API_TIMEOUT)
    asvo.submit_download_job(0, OBS_ID, False)

    time.sleep(5)

    asvo.update_all_job_status()

    job_found = False

    for job in asvo.current_asvo_jobs:
        if job.obs_id == OBS_ID:
            job_found = True

    assert job_found
