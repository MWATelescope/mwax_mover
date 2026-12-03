"""Helper classes for managing MWA ASVO download jobs with the giant-squid library.

MWAASVOHelper keeps a list of in-flight MWA ASVO jobs. It submits new visibility download
jobs and gets their states with an mwa_giant_squid.MwaAsvoClient. MWAASVOJob tracks one
job: its state, request IDs, submission time and download URL.

Errors are the giant-squid library's exceptions. Use mwa_asvo.errors to find out if one
is an outage or a transient error.
"""

import logging
import threading
from datetime import UTC, datetime

import mwa_giant_squid as gs

from mwax_mover.mwa_asvo.client import (
    MWA_ASVO_RETRY_ATTEMPTS,
    MWA_ASVO_RETRY_INITIAL_WAIT_SECONDS,
    MWA_ASVO_RETRY_JITTER_SECONDS,
    call_with_retry,
    create_client,
)
from mwax_mover.mwa_asvo.errors import is_job_already_submitted, is_outage

logger = logging.getLogger(__name__)

# The job states of an MWA ASVO job that is finished: it will not change state again.
FINISHED_JOB_STATES = frozenset({gs.JobState.Completed, gs.JobState.Error, gs.JobState.Cancelled})

# The job states of an existing job that a new submission of the same job can use instead.
# A Completed job can be used only if its download links have not expired.
REUSABLE_JOB_EXCLUDED_STATES = frozenset({gs.JobState.Error, gs.JobState.Cancelled})

# The state text of a job whose state is not known yet.
UNKNOWN_JOB_STATE_TEXT = "unknown"

# Calvin downloads the visibilities from Acacia.
CALVIN_DELIVERY = gs.DeliveryDestination.Acacia

# The key of the delivery destination in MwaAsvoJob.job_params.
JOB_PARAMS_DELIVERY_KEY = "delivery"


class MWAASVOJob:
    """
    This class represents a single MWA ASVO job. We use this
    to track its progress from submission to completion
    """

    def __init__(self, request_id: int, obs_id: int, job_id: int, bulk_request: bool):
        """Initialize an MWA ASVO job instance.

        Args:
            request_id: The calibration solution request ID.
            obs_id: The observation ID.
            job_id: The MWA ASVO job ID.
            bulk_request: Is this request an ASVO cal request (bulk_request=False)
                or an MWA Ops Team bulk calibration (bulk_request=True)
        """
        self.request_ids: list[int] = []
        self.request_ids.append(request_id)
        self.bulk_request: bool = bulk_request

        self.obs_id = obs_id
        self.job_id = job_id
        # None until MWA ASVO tells us the state
        self.job_state: gs.JobState | None = None
        # True if the job is Completed but its download links have expired
        self.is_expired: bool = False
        # For a job in the Error state: the server's error message and code
        self.error_text: str | None = None
        self.error_code: int | None = None
        self.submitted_datetime: datetime
        self.download_error_datetime: datetime | None = None
        self.download_error_message: str | None = None
        self.last_seen_datetime: datetime | None = None
        self.download_url: str | None = None
        self.download_slurm_job_submitted: bool = False
        self.download_slurm_job_id: int | None = None
        self.download_slurm_job_submitted_datetime: datetime | None = None
        # A flag used to build a new list without the ones needing to be removed.
        # Bypasses the classic mutating-a-list-while-iterating issue! See
        # https://rednafi.com/python/modify-iterables-while-iterating/
        self.remove_from_list: bool = False

    def __str__(self):
        return f"JobID: {self.job_id}; ObsID: {self.obs_id}; RequestIDs: {self.request_ids}"

    def __repr__(self):
        return f"{self.get_status()}"

    def state_text(self) -> str:
        """Get the job state as text, as giant-squid list shows it.

        Returns:
            The state (for example "queued", "completed (ready)" or "completed (expired)"),
            or "unknown" if the state is not known yet.
        """
        if self.job_state is None:
            return UNKNOWN_JOB_STATE_TEXT
        if self.job_state == gs.JobState.Completed:
            return f"{self.job_state} ({'expired' if self.is_expired else 'ready'})"
        return str(self.job_state)

    def elapsed_time_seconds(self) -> int:
        """Get the number of seconds between now and the submission time.

        Returns:
            The elapsed time in seconds, or 0 if not yet submitted.
        """
        if self.submitted_datetime is not None:
            return int((datetime.now(UTC) - self.submitted_datetime).total_seconds())
        else:
            return 0

    def is_in_progress(self) -> bool:
        """Determine if a tracked MWA ASVO job is still in progress

        Returns:
            A bool indicating if the job is in progress (i.e. not complete or failed)
        """
        return self.job_state not in FINISHED_JOB_STATES

    def is_ready(self) -> bool:
        """Is the job ready to download?

        Returns:
            True if the job is Completed, its download links have not expired, and it
            has a download URL.
        """
        return self.job_state == gs.JobState.Completed and not self.is_expired and self.download_url is not None

    def get_status(self) -> dict:
        """Get the current status of the job as a dictionary.

        Returns:
            A dictionary containing job ID, observation ID, state, timestamps,
            and error information.
        """
        return {
            "job_id": str(self.job_id),
            "obs_id": str(self.obs_id),
            "state": self.state_text(),
            "bulk": str(self.bulk_request),
            "MWA ASVO Job submitted": (
                self.submitted_datetime.strftime("%Y-%m-%d %H:%M:%S") if self.submitted_datetime else ""
            ),
            "last_seen": self.last_seen_datetime.strftime("%Y-%m-%d %H:%M:%S") if self.last_seen_datetime else "",
            "download_slurm_job_submitted_datetime": (
                self.download_slurm_job_submitted_datetime if self.download_slurm_job_submitted else ""
            ),
            "download_error_datetime": (self.download_error_datetime if self.download_error_datetime else ""),
            "download_error_message": (self.download_error_message if self.download_error_message else ""),
            "request_ids": " ,".join(str(r) for r in self.request_ids),
        }


def get_acacia_download_url(job: gs.MwaAsvoJob) -> str | None:
    """Get the Acacia download URL of an MWA ASVO job.

    Args:
        job: The job, from the giant-squid library.

    Returns:
        The URL of the first Acacia file of the job, or None if the job has none.
    """
    if job.product is None:
        return None
    for job_file in job.product.files:
        if job_file.type == CALVIN_DELIVERY and job_file.url is not None:
            return job_file.url
    return None


def is_reusable_job(job: gs.MwaAsvoJob) -> bool:
    """Can a new submission of the same Calvin download job use this existing job?

    Args:
        job: An existing job, from the giant-squid library.

    Returns:
        True if the job is delivered to Acacia, is not in Error or Cancelled state, and
        is not a Completed job whose download links have expired.
    """
    if job.job_params.get(JOB_PARAMS_DELIVERY_KEY) != str(CALVIN_DELIVERY):
        return False
    if job.job_state in REUSABLE_JOB_EXCLUDED_STATES:
        return False
    return not job.is_expired


class MWAASVOHelper:
    """
    This class is the main helper to allow the CalvinController to interact with MWA ASVO
    via the giant-squid library
    """

    def __init__(self):
        """Initialize the MWA ASVO helper instance.

        The client is made when it is first needed, so that a failed login does not stop
        the controller at start-up. The next request tries the login again.
        """
        # The time limit, in seconds, for one MWA ASVO API request
        self.api_timeout_seconds: float = gs.DEFAULT_API_TIMEOUT

        # The retry of requests that fail with a transient error. See call_with_retry().
        self.retry_attempts: int = MWA_ASVO_RETRY_ATTEMPTS
        self.retry_initial_wait_seconds: float = MWA_ASVO_RETRY_INITIAL_WAIT_SECONDS
        self.retry_jitter_seconds: float = MWA_ASVO_RETRY_JITTER_SECONDS

        # The MWA ASVO client. None until it is first needed.
        self.client: gs.MwaAsvoClient | None = None
        self.client_lock = threading.Lock()

        # List of Jobs and obs_ids the helper is keeping track of
        self.current_asvo_jobs: list[MWAASVOJob] = []
        self.current_asvo_jobs_lock = threading.Lock()

        self.mwa_asvo_outage_datetime: datetime | None = None

    def initialise(self, api_timeout_seconds: float):
        """Initialize the helper with configuration parameters.

        Args:
            api_timeout_seconds: The time limit, in seconds, for one MWA ASVO API request.
        """
        self.api_timeout_seconds = api_timeout_seconds

    def get_client(self) -> gs.MwaAsvoClient:
        """Get the MWA ASVO client. Make it (and log in) if there is none yet.

        Returns:
            The client.

        Raises:
            MwaAsvoErrorApi: MWA_ASVO_API_KEY is not set, or the login failed.
        """
        with self.client_lock:
            if self.client is None:
                logger.info("Connecting to MWA ASVO...")
                self.client = create_client(self.api_timeout_seconds)
            return self.client

    def _call(self, description: str, request):
        """Send an MWA ASVO request with the client, with retries of transient errors.

        If the error is an outage, record the time of the outage.

        Args:
            description: What the request is, for the log.
            request: A function that takes the client and sends the request.

        Returns:
            What request returns.

        Raises:
            MwaAsvoApiError, MwaAsvoError: The request failed (see call_with_retry()).
        """
        try:
            return call_with_retry(
                description,
                lambda: request(self.get_client()),
                attempts=self.retry_attempts,
                initial_wait_seconds=self.retry_initial_wait_seconds,
                jitter_seconds=self.retry_jitter_seconds,
            )
        except (gs.MwaAsvoApiError, gs.MwaAsvoError) as e:
            if is_outage(e):
                self.mwa_asvo_outage_datetime = datetime.now().astimezone()
            raise

    def does_request_exist(self, request_id: int) -> bool:
        """Check if a request ID is already being handled.

        Args:
            request_id: The request ID to search for.

        Returns:
            True if the request is being tracked, False otherwise.
        """
        with self.current_asvo_jobs_lock:
            for job in self.current_asvo_jobs:
                if request_id in job.request_ids:
                    return True

        # not found
        return False

    def get_in_progress_asvo_job_count(self) -> int:
        """A helper function to get the count of in progress ASVO jobs

        Returns:
            the number of ASVO jobs which are in progress"""
        try:
            with self.current_asvo_jobs_lock:
                return sum(1 for item in self.current_asvo_jobs if item.is_in_progress())
        except Exception:
            logger.exception("get_in_progress_asvo_job_count() failed")
            return -1

    def _submit(self, obs_id: int, allow_resubmit: bool) -> int:
        """Submit a visibility download job, delivered to Acacia.

        Args:
            obs_id: The observation ID.
            allow_resubmit: Submit the job even if an identical job is already completed.

        Returns:
            The Job ID of the new job.

        Raises:
            MwaAsvoApiError, MwaAsvoError: The submission failed.
        """
        params = gs.DownloadJobParams(obs_id, delivery=CALVIN_DELIVERY, allow_resubmit=allow_resubmit)
        reply = self._call(f"{obs_id}: submit MWA ASVO job", lambda client: client.submit_download_job(params))
        return reply.job_id

    def _find_reusable_job_id(self, obs_id: int) -> int | None:
        """Find an existing job of this observation that a new submission can use instead.

        Args:
            obs_id: The observation ID.

        Returns:
            The Job ID of the newest reusable job (see is_reusable_job()), or None.

        Raises:
            MwaAsvoApiError, MwaAsvoError: The job list request failed.
        """
        jobs_filter = gs.JobsFilter(obs_ids=[obs_id], job_types=[gs.JobType.Visibility])
        jobs = self._call(f"{obs_id}: get MWA ASVO jobs of obs", lambda client: client.get_jobs(jobs_filter))

        reusable = [job for job in jobs if is_reusable_job(job)]
        if not reusable:
            return None
        return max(reusable, key=lambda job: job.created).job_id

    def submit_download_job(self, request_id: int, obs_id: int, bulk_request: bool) -> MWAASVOJob:
        """Submit an MWA ASVO download job and track it internally.

        If MWA ASVO already has the same job (JOB_ALREADY_SUBMITTED), use that job if it
        is in progress or ready. If it is not (for example, its download links have
        expired), submit the job again with allow_resubmit.

        Args:
            request_id: The calibration solution request ID.
            obs_id: The observation ID for which to download files.
            bulk_request: Is this an ASVO job (False) or a bulk request from Ops team (True)

        Returns:
            A new MWAASVOJob instance with submission details.

        Raises:
            MwaAsvoApiError, MwaAsvoError: The submission failed. Use mwa_asvo.errors to
                find out if it is an outage or a transient error.
        """
        logger.info(f"{obs_id}: Submitting MWA ASVO job to download for request {request_id}")

        try:
            job_id = self._submit(obs_id, allow_resubmit=False)
            logger.info(f"{obs_id}: MWA ASVO job {job_id} submitted successfully")

        except (gs.MwaAsvoApiError, gs.MwaAsvoError) as e:
            if not is_job_already_submitted(e):
                raise

            existing_job_id = self._find_reusable_job_id(obs_id)
            if existing_job_id is not None:
                job_id = existing_job_id
                logger.info(f"{obs_id}: MWA ASVO job {job_id} already exists.")
            else:
                logger.info(
                    f"{obs_id}: MWA ASVO has the same job, but it cannot be used (for example, it has"
                    " expired). Submitting it again with allow_resubmit."
                )
                job_id = self._submit(obs_id, allow_resubmit=True)
                logger.info(f"{obs_id}: MWA ASVO job {job_id} resubmitted successfully")

        # add a new job to be tracked
        job = MWAASVOJob(
            request_id=request_id,
            obs_id=obs_id,
            job_id=job_id,
            bulk_request=bulk_request,
        )
        job.submitted_datetime = datetime.now(UTC)
        with self.current_asvo_jobs_lock:
            self.current_asvo_jobs.append(job)
            logger.info(f"{obs_id}: Added JobID {job_id}. Now tracking {len(self.current_asvo_jobs)} MWA ASVO jobs")

        return job

    def update_all_job_status(self):
        """Update the status of all tracked jobs from MWA ASVO.

        Gets the tracked jobs from MWA ASVO and updates their state. Removes tracked
        jobs that MWA ASVO no longer returns (the job list has the jobs of the last
        30 days only).

        Raises:
            MwaAsvoApiError, MwaAsvoError: The job list request failed. Use
                mwa_asvo.errors to find out if it is an outage or a transient error.
        """
        with self.current_asvo_jobs_lock:
            tracked_job_ids = sorted({job.job_id for job in self.current_asvo_jobs})

        if not tracked_job_ids:
            logger.debug("No MWA ASVO jobs are tracked, so there is nothing to update")
            return

        jobs_filter = gs.JobsFilter(job_ids=tracked_job_ids)
        asvo_jobs = self._call("get MWA ASVO jobs", lambda client: client.get_jobs(jobs_filter))

        logger.debug(f"MWA ASVO returned {len(asvo_jobs)} of {len(tracked_job_ids)} tracked jobs")

        # We'll set all the jobs we see to this exact datetime so
        # we can figure out if one of our in memory jobs is no longer
        # reported by MWA ASVO
        update_datetime = datetime.now().astimezone()

        for asvo_job in asvo_jobs:
            download_url = get_acacia_download_url(asvo_job)

            # Find the job in our in memory list
            with self.current_asvo_jobs_lock:
                for job in self.current_asvo_jobs:
                    if job.job_id == asvo_job.job_id:
                        changed: bool = False

                        if job.job_state != asvo_job.job_state or job.is_expired != asvo_job.is_expired:
                            job.job_state = asvo_job.job_state
                            job.is_expired = asvo_job.is_expired
                            changed = True

                        if download_url is not None and job.download_url != download_url:
                            job.download_url = download_url
                            changed = True

                        job.error_text = asvo_job.error_text
                        job.error_code = asvo_job.error_code
                        job.last_seen_datetime = update_datetime

                        if changed:
                            logger.info(
                                f"{job}: updated - {job.state_text()}"
                                f"{'' if job.download_url is None else ' ' + job.download_url}"
                            )
                        # Do not break here because in theory there could be >1 request for this asvo job.

        # Finally, we need to check for any jobs in memory which were not seen anymore
        # in MWA ASVO
        #
        # TODO: hmm we may want to update the database to say it's failed?
        #
        with self.current_asvo_jobs_lock:
            for job in self.current_asvo_jobs:
                if job.last_seen_datetime != update_datetime:
                    # We didn't see this job
                    # We should log it and remove it
                    job.remove_from_list = True
                    logger.warning(
                        f"{job}: removed - {job.state_text()} {job.download_url} as it was no longer "
                        f"returned by MWA ASVO. {update_datetime} vs {job.last_seen_datetime}"
                    )

            # This is the safest way to remove jobs from the list as it bypasses the classic python mutating
            # a list while iterating problem
            self.current_asvo_jobs = [j for j in self.current_asvo_jobs if not j.remove_from_list]
