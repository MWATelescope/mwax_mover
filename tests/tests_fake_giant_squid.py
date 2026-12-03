"""Fakes of the giant-squid library objects, for tests that must not use the network.

make_server_error() and the other make_* functions make real library exception objects
with the attributes that the server sets. FakeMwaAsvoClient stands in for
mwa_giant_squid.MwaAsvoClient: each method returns, or raises, the next item of its queue.
"""

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import cast

import mwa_giant_squid as gs

HTTP_STATUS_SERVICE_UNAVAILABLE = 503
HTTP_STATUS_CONFLICT = 409
HTTP_STATUS_NOT_FOUND = 404
HTTP_STATUS_TOO_MANY_REQUESTS = 429

ACACIA_URL_TEMPLATE = "https://projects.pawsey.org.au/mwa-asvo/{obs_id}_{job_id}_vis.tar?Expires=1777533409"


def make_server_error(error_code: str, status: int = HTTP_STATUS_SERVICE_UNAVAILABLE) -> gs.MwaAsvoApiErrorServer:
    """Make an error reply of the MWA ASVO server."""
    error = gs.MwaAsvoApiErrorServer(f"{error_code}: test error")
    error.error_code = error_code
    error.status = status
    return error


def make_bad_status_error(status: int) -> gs.MwaAsvoApiErrorBadStatus:
    """Make a reply that is not an MWA ASVO error reply (for example from a proxy)."""
    error = gs.MwaAsvoApiErrorBadStatus(f"HTTP {status}")
    error.status = status
    return error


def make_wrapped_api_error(source: gs.MwaAsvoApiError) -> gs.MwaAsvoErrorApi:
    """Make an MwaAsvoErrorApi (an API call that failed in a login, check or download)."""
    error = gs.MwaAsvoErrorApi(f"API call failed: {source}")
    error.source = source
    return error


def make_job(
    job_id: int,
    obs_id: int,
    job_state: gs.JobState,
    is_expired: bool = False,
    delivery: gs.DeliveryDestination = gs.DeliveryDestination.Acacia,
    created: datetime | None = None,
    error_text: str | None = None,
    error_code: int | None = None,
) -> gs.MwaAsvoJob:
    """Make an object with the attributes of an mwa_giant_squid.MwaAsvoJob."""
    product = None
    if job_state == gs.JobState.Completed:
        url = (
            ACACIA_URL_TEMPLATE.format(obs_id=obs_id, job_id=job_id)
            if delivery == gs.DeliveryDestination.Acacia
            else None
        )
        product = SimpleNamespace(files=[SimpleNamespace(type=delivery, url=url)])

    job = SimpleNamespace(
        job_id=job_id,
        obs_id=obs_id,
        job_type=gs.JobType.Visibility,
        job_state=job_state,
        is_expired=is_expired,
        product=product,
        job_params={"delivery": str(delivery), "obs_id": obs_id},
        created=created or datetime(2026, 12, 1, tzinfo=UTC),
        error_text=error_text,
        error_code=error_code,
    )
    return cast(gs.MwaAsvoJob, job)


class FakeMwaAsvoClient:
    """Stands in for mwa_giant_squid.MwaAsvoClient.

    Put return values or exceptions in submit_results, get_jobs_results and
    download_results. Each call takes the next one, and raises it if it is an exception.
    The arguments of each call are recorded.
    """

    def __init__(self):
        self.submit_results: list = []
        self.get_jobs_results: list = []
        self.download_results: list = []
        self.submit_calls: list[gs.DownloadJobParams] = []
        self.get_jobs_calls: list[gs.JobsFilter | None] = []
        self.download_calls: list[tuple[int, gs.DownloadOptions]] = []

    @staticmethod
    def _next(results: list):
        result = results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result

    def submit_download_job(self, params: gs.DownloadJobParams):
        self.submit_calls.append(params)
        return self._next(self.submit_results)

    def get_jobs(self, jobs_filter: gs.JobsFilter | None = None):
        self.get_jobs_calls.append(jobs_filter)
        return self._next(self.get_jobs_results)

    def download_job(self, job_id: int, options: gs.DownloadOptions):
        self.download_calls.append((job_id, options))
        return self._next(self.download_results)


def submitted(job_id: int) -> SimpleNamespace:
    """Make an object with the attributes of a JobSubmittedResponse."""
    return SimpleNamespace(job_id=job_id, message="submitted", status=gs.Status.Success)
