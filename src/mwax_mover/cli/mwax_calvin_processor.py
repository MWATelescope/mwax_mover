"""Entry point and main class for the mwax_calvin_processor SLURM job.

MWAXCalvinProcessor is launched on a Calvin HPC node by a SLURM job submitted by
mwax_calvin_controller. It downloads calibrator observation data (either by rsyncing
from MWAX boxes for realtime jobs, or downloading from MWA ASVO), preprocesses with
Birli, calibrates with hyperdrive, uploads the resulting solution to the MWA
metadata database via process_solutions(), then signals each MWAX host to release
the calibrator visibility files for archiving or discard.
"""

import argparse
import dataclasses
import datetime
import glob
import logging
import os
import shutil
import signal
import sys
import threading
import time
from configparser import ConfigParser
from itertools import repeat
from multiprocessing import Pool
from subprocess import CalledProcessError

import mwa_giant_squid as gs
import mwalib
from mwalib import MetafitsContext

from mwax_mover import (
    version,
)
from mwax_mover.archive.archiver import copy_file_rsync
from mwax_mover.calvin.birli import estimate_birli_output_bytes, estimate_working_space_gb, run_birli
from mwax_mover.calvin.hyperdrive import run_hyperdrive
from mwax_mover.calvin.imaging import ImagingSettings, run_imaging_steps
from mwax_mover.calvin.pipeline import CalvinJobType, process_solutions
from mwax_mover.calvin.plots.index import extend_plot_index, generate_plot_index_file
from mwax_mover.calvin.sky_model import (
    SkyModel,
    SkyModelError,
    select_sky_model_for_metafits,
    sky_model_file_problems,
    sky_models_from_config,
)
from mwax_mover.calvin.wsclean import (
    ArrayImageSettings,
    WSCleanArgs,
    array_image_settings_from_metafits,
    calculate_abs_mem_gib,
    read_compact_array_baseline_max_length,
    read_compact_image_size,
    read_extended_image_size,
    wsclean_args_from_config,
)
from mwax_mover.calvin.solution_files import (
    export_calibration_solutions,
    reap_orphaned_staging_dirs,
    find_image_files,
    upload_image_files,
    upload_plot_files,
)
from mwax_mover.constants import (
    CONFIG_KEY_LOG_LEVEL,
    EXIT_FAILURE,
    IMAGES_DIR_SUFFIX,
    EXT_MS,
    HEALTH_THREAD_NAME,
    INDEX_JSON_FILENAME,
    LOG_FORMAT,
    SECONDS_PER_HOUR,
    SECTION_BIRLI,
    SECTION_DOWNLOADING,
    SECTION_HYPERDRIVE,
    SECTION_WSCLEAN,
    SECTION_MWAX_MOVER,
    SECTION_PROCESSING,
    SOLUTIONS_FITS_GLOB,
    WORKING_PATH_MAX_GB,
    WSCLEAN_COMPACT_IMAGE_SIZE,
    WSCLEAN_EXTENDED_IMAGE_SIZE,
)
from mwax_mover.core.config import read_config, read_config_bool, read_optional_config
from mwax_mover.core.env import get_hostname
from mwax_mover.core.gpstime import get_gpstime_of_now
from mwax_mover.core.timing import sleep
from mwax_mover.core.units import bytes_to_gigabytes, get_gbps, gigabyte_to_gibibyte, is_int
from mwax_mover.db.calibration import (
    update_calibration_request_assign_hostname_start_download,
    update_calibration_request_calibration_complete_status,
    update_calibration_request_calibration_started_status,
    update_calibration_request_download_complete_status,
)
from mwax_mover.db.handler import MWAXDBHandler
from mwax_mover.filesystem.files import extract_tar, remove_file
from mwax_mover.filesystem.naming import get_data_files_with_hostname_for_obsid_from_webservice
from mwax_mover.fits.metafits import download_metafits_file
from mwax_mover.mwa_asvo.client import ENV_HTTPS_PROXY, ENV_NO_PROXY, create_client, read_api_timeout_seconds
from mwax_mover.mwa_asvo.signed_url import extract_filename_from_mwa_asvo_signed_url
from mwax_mover.net.s3 import check_remote_file_exists, rclone_delete_file
from mwax_mover.net.webservice import call_webservice
from mwax_mover.processors.daemon import MWAXDaemon

# [downloading] key: how long the giant-squid library retries a failing MWA ASVO download, in seconds.
CONFIG_KEY_MWA_ASVO_DOWNLOAD_RETRY_SECONDS = "mwaasvo_download_retry_seconds"

# Setup root logger
handler = logging.StreamHandler()
handler.setFormatter(logging.Formatter(LOG_FORMAT))
logger = logging.getLogger()
logger.setLevel(logging.DEBUG)
logger.addHandler(handler)
logging.getLogger("matplotlib").setLevel(logging.WARNING)
# font_manager's "failed to find font weight X, using Y instead" notices
# are cosmetic font-substitution fallbacks, not signs of a problem --
# silence that specific logger rather than raising "matplotlib"'s whole
# threshold (which would hide other, potentially useful warnings).
logging.getLogger("matplotlib.font_manager").setLevel(logging.ERROR)


def _pool_worker_init() -> None:
    """Reset inherited signal handlers in multiprocessing Pool worker processes.

    When Pool forks workers from the main process they inherit all registered
    signal handlers, including the application-level SIGTERM/SIGINT/SIGUSR1
    shutdown handler.  When Pool.__exit__() calls terminate() after all tasks
    complete, idle workers receive SIGTERM and would otherwise run that handler
    — logging spurious errors and writing a failure record to the database.

    Resetting handlers here (to SIG_DFL for SIGTERM/SIGUSR1 so the OS kills
    the worker cleanly, and SIG_IGN for SIGINT so Ctrl-C doesn't propagate)
    ensures workers die quietly without triggering any application logic.
    """
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGUSR1, signal.SIG_DFL)


class MWAXCalvinProcessor(MWAXDaemon):
    """The main class processing calibration solutions"""

    DESCRIPTION = (
        "A command line tool which is part of the"
        " MWA correlator for the MWA. It will be launched via a SLURM "
        " job and either download a realtime calibrator obs from MWAX or "
        "download data from an MWA ASVO URL. Either way it will then run "
        "Birli and Hyperdrive and then upload the calibration solution."
    )

    def __init__(
        self,
    ):
        """Initialize MWAXCalvinProcessor with default values.

        Sets up instance variables for job parameters, data paths, processing
        configuration, and status tracking.
        """
        super().__init__()

        # General
        self.cfg_log_path: str = ""
        self.db_handler: MWAXDBHandler

        # Metadata
        self.current_task_name: str = "unknown"
        self.job_type: CalvinJobType
        self.mwa_asvo_download_url: str = ""
        self.obs_id: int = 0
        self.asvo_job_id: int = 0
        self.slurm_job_id: int = 0
        self.request_id_list: list[int] = []
        self.metafits_name: str = ""
        self.metafits_filename: str = ""
        self.ms_filename: str = ""
        self.ws_filenames: list[str] = []
        self.mwax_download_filenames: list[str] = []  # Only applicable for realtime
        self.data_downloaded: bool = False
        # True once the calibration solution is in the database. After that
        # nothing (e.g. imaging running out of walltime) may fail the job.
        self.job_succeeded: bool = False
        # The index.json of the first publish (solutions and plots). Only set if that
        # publish worked. The imaging publish extends it.
        self.published_index: dict | None = None
        self.metafits_context: MetafitsContext

        # downloading
        self.cfg_download_retries: int = 0
        self.cfg_download_retry_wait: int = 0
        self.cfg_download_realtime_file_timeout: int = 0
        self.cfg_download_mwa_asvo_retry_seconds: float = 0.0
        self.cfg_gs_api_timeout_seconds: float = 0.0
        # The MWA ASVO client. None until the first MWA ASVO download needs it.
        self.mwa_asvo_client: gs.MwaAsvoClient | None = None

        # processing
        self.cfg_proc_job_input_path: str = (
            ""  # this is just /data/calvin/jobs/SLURM_JOB_ID_OBSID - where the visibility files are stored
        )
        self.working_path: str = (
            ""  # where does Birli write to? /data/calvin/jobs/SLURM_JOB_ID_OBSID or /tmp if the obs is small enough
        )
        self.cfg_proc_job_output_path: str = ""  # e.g. /data/calvin/jobs/SLURM_JOB_ID_OBSID
        # All the sky models in the config. The next three are those of the sky model chosen for the current
        # observation (set in start() once the metafits is read; cfg_hyperdrive_num_sources starts as the
        # [hyperdrive] num_sources default).
        self.cfg_hyperdrive_sky_models: list[SkyModel] = []
        self.cfg_hyperdrive_source_list_filename: str = ""
        self.cfg_hyperdrive_source_list_type: str = ""
        self.cfg_hyperdrive_num_sources: int = 0
        self.cfg_proc_keep_completed_visibility_files: bool = False
        self.cfg_proc_cal_export_path: str | None = None
        self.cfg_proc_cal_export_max_age_hours: int = 24  # default to 24 hours
        self.cfg_proc_plot_upload_path = ""  # where we move plots and stats to on successful calibration
        self.cfg_proc_plot_front_end_url = ""
        self.gains_cut_off_max: float | None = None
        self.acacia_projects_profile: str = ""
        self.acacia_projects_bucket: str = ""
        # Hardcoded to false for now, but could be set to true if we want to
        # delete the file from acacia after processing
        self.delete_acacia_file: bool = False

        self.gain_outlier_poly_degree: int
        self.gain_outlier_mad_residual_threshold: float
        self.gain_outlier_modify_gains: bool
        self.gain_outlier_plot_n_tiles_per_page: int
        self.tile_bad_channel_fraction: float
        self.cfg_proc_phase_fit_niter: int = 0
        self.cfg_proc_phase_outlier_nstd: float

        # birli
        self.cfg_birli_timeout: int = 0
        self.cfg_birli_binary_path: str = ""
        self.cfg_birli_max_mem_gib: int = 0
        self.cfg_birli_freq_res_khz: int = 0
        self.cfg_birli_int_time_res_sec: float = 0.0
        self.estimated_vis_GB: int = 0

        # hyperdrive
        self.cfg_hyperdrive_timeout: int = 0
        self.cfg_hyperdrive_apply_timeout: int = 0
        self.cfg_wsclean_enabled: bool = False
        self.cfg_wsclean_binary_path: str = ""
        self.cfg_wsclean_timeout: int = 0
        self.cfg_wsclean_max_mem_gib: int = 0
        self.cfg_wsclean_compact_array_baseline_max_length: float = 0.0
        self.cfg_wsclean_compact_image_size: int = WSCLEAN_COMPACT_IMAGE_SIZE
        self.cfg_wsclean_extended_image_size: int = WSCLEAN_EXTENDED_IMAGE_SIZE
        # The options from the [wsclean] config. The job's name, temp_dir and memory limit are added when it runs.
        self.cfg_wsclean_args: WSCleanArgs = WSCleanArgs(name="", temp_dir="")
        # The WSClean image size and pixel scale for this observation. None until start() works it out.
        self.wsclean_image_settings: ArrayImageSettings | None = None
        # The WSClean memory limit (-abs-mem) for this job. None until start() works it out.
        self.wsclean_abs_mem_gib: int | None = None
        self.cfg_hyperdrive_binary_path: str = ""
        self.hyperdrive_extra_args: str = ""

    def start(self):
        """Start the processor and execute calibration workflow.

        Downloads visibility data, runs Birli and Hyperdrive, processes solutions,
        and manages job lifecycle including error handling and MWAX file release.
        """
        self.current_task_name = "Initialising"
        self.running = True

        try:
            # create a health thread
            logger.info("Starting health_thread...")
            health_thread = threading.Thread(name=HEALTH_THREAD_NAME, target=self.health_loop, daemon=True)
            health_thread.start()

            # Cleaning up /tmp in case there is a left over failed job that wasn't cleaned up
            if os.path.exists(self.cfg_proc_temp_working_path):
                logger.info(f"Cleaning old working path ({self.cfg_proc_temp_working_path}/)")
                shutil.rmtree(f"{self.cfg_proc_temp_working_path}/")

            # Clean up any .staging-* plot dirs orphaned by a previously crashed
            # job on this host. This process is the only writer of those dirs, so
            # it is the right place to reap them. Anything younger than the
            # threshold is left alone so a concurrently running job is never
            # affected.
            reap_orphaned_staging_dirs(self.cfg_proc_plot_upload_path)

            # creating database connection pool(s)
            logger.info("Starting database connection pool...")
            self.db_handler.start_database_pool()

            logger.info("Started process...")

            # Update this request with the slurm job_id
            logger.info(f"Assigning request to this host {self.hostname}")
            update_calibration_request_assign_hostname_start_download(
                self.db_handler,
                self.slurm_job_id,
                self.hostname,
                datetime.datetime.now().astimezone(),
            )

            # Set the data path and metadata
            # will be something like: /data/calvin/jobs/SLURM_JOB_ID_OBSID
            self.cfg_proc_job_input_path = os.path.join(
                self.cfg_proc_job_input_path, f"{self.slurm_job_id!s}_{self.obs_id!s}"
            )

            # Ensure input data path exists
            os.makedirs(name=self.cfg_proc_job_input_path, exist_ok=True)
            logger.info(f"Job Input Data will be downloaded to: {self.cfg_proc_job_input_path}")

            self.metafits_filename = os.path.join(self.cfg_proc_job_input_path, f"{self.obs_id}_metafits.fits")
            logger.info(f"Job metafits filename: {self.metafits_filename}")

            # Output dirs
            self.cfg_proc_job_output_path = os.path.join(
                self.cfg_proc_job_output_path, f"{self.slurm_job_id!s}_{self.obs_id!s}"
            )

            # Ensure output path exists
            os.makedirs(name=self.cfg_proc_job_output_path, exist_ok=True)
            logger.info(f"Job Output Data will be written to: {self.cfg_proc_job_output_path}")

            # Get metafits file
            self.current_task_name = "Get metafits"
            logger.info(f"Downloading metafits file: {self.metafits_filename}")
            try:
                download_metafits_file(self.obs_id, self.cfg_proc_job_input_path)
            except Exception as catch_all_exception:
                # NOTE: the continuation lines here were previously separate
                # statements rather than an implicit concatenation, so
                # error_message contained only the first fragment and the
                # exception detail never reached the log or the DB failure
                # record. Parenthesised so they actually join.
                error_message = (
                    f"Metafits file {self.metafits_filename} did not exist and"
                    " could not download one from web service. Exiting."
                    f" {catch_all_exception}"
                )
                logger.exception(error_message)
                self.fail_job_downloading(error_message)
                self.stop(exit_code=EXIT_FAILURE)

            # Create metafits context
            logger.info(f"Reading metafits file {self.metafits_filename} with mwalib...")
            self.metafits_context = MetafitsContext(self.metafits_filename, None)

            # Choose the sky model from the centre channel. Do it now, before the download, so that a job that
            # has no sky model fails straight away.
            try:
                self.select_sky_model()
            except SkyModelError as sky_model_error:
                error_message = f"Could not choose a sky model: {sky_model_error}"
                logger.error(error_message)
                self.fail_job_downloading(error_message)
                self.stop(exit_code=EXIT_FAILURE)

            # The WSClean image size and pixel scale depend on the array configuration and the frequency.
            # If this fails, imaging is skipped later: the calibration itself does not need it.
            if self.cfg_wsclean_enabled:
                try:
                    self.wsclean_image_settings = array_image_settings_from_metafits(
                        self.metafits_context,
                        self.cfg_wsclean_compact_array_baseline_max_length,
                        compact_image_size=self.cfg_wsclean_compact_image_size,
                        extended_image_size=self.cfg_wsclean_extended_image_size,
                    )
                except Exception:  # noqa: BLE001 - imaging is optional; the calibration must not fail because of it
                    logger.exception(f"{self.obs_id}: could not work out the WSClean image size and scale.")

            # Get list of expected files from web service- wait if obs is still in progress!
            self.current_task_name = "Get file list"
            logger.info("Getting observation file list from web service...")
            result, error_message = self.get_observation_file_list()
            if not result:
                self.fail_job_downloading(error_message)
                self.stop(exit_code=EXIT_FAILURE)

            # next step depends on jobtype
            data_download_attempt: int = 1

            while not self.data_downloaded and data_download_attempt <= self.cfg_download_retries:
                self.current_task_name = f"Download ({data_download_attempt}/{self.cfg_download_retries})"
                logger.info(f"Download attempt {data_download_attempt} of {self.cfg_download_retries}...")
                if self.job_type == CalvinJobType.realtime:
                    # Download from MWAX boxes
                    self.data_downloaded, error_message = self.download_realtime_data()
                    retry_download = True

                elif self.job_type == CalvinJobType.mwa_asvo:
                    # Download from MWA ASVO URL
                    self.data_downloaded, error_message, retry_download = self.download_mwa_asvo_data()

                else:
                    error_message = f"Error- unknown job_type {self.job_type}. Aborting"
                    logger.error(error_message)
                    self.fail_job_downloading(error_message)
                    self.stop(exit_code=EXIT_FAILURE)

                if retry_download:
                    data_download_attempt += 1

                    # Wait before trying again if we failed
                    if not self.data_downloaded:
                        self.sleep(self.cfg_download_retry_wait)
                else:
                    break

            if not self.data_downloaded:
                self.fail_job_downloading(
                    f"Failed to download data after {self.cfg_download_retries} attempts. Error: {error_message}"
                )
                self.stop(exit_code=EXIT_FAILURE)

            # Working path for Birli / measurement set output is determined by calculating the size of the output visibilites:
            logger.info("Calculating observation output size...")
            self.estimated_vis_GB = int(
                estimate_birli_output_bytes(
                    self.metafits_context,
                    self.cfg_birli_freq_res_khz,
                    self.cfg_birli_int_time_res_sec,
                )
                / (1000**3)
            )
            # Round up
            self.estimated_vis_GB = max(self.estimated_vis_GB, 1)

            logger.info(
                f"Observation measurement set output is estimated to be : {self.estimated_vis_GB} GB "
                f"({int(gigabyte_to_gibibyte(self.estimated_vis_GB))} GiB)"
            )

            working_space_gb = estimate_working_space_gb(self.estimated_vis_GB, self.cfg_wsclean_enabled)
            if self.cfg_wsclean_enabled:
                logger.info(
                    f"Imaging is enabled, so the working space needed is estimated to be: {working_space_gb} GB"
                )

            if working_space_gb < WORKING_PATH_MAX_GB:
                # Use temp_working_dir
                self.working_path = os.path.join(
                    self.cfg_proc_temp_working_path, f"{self.slurm_job_id!s}_{self.obs_id!s}"
                )
                # Ensure input data path exists
                os.makedirs(name=self.working_path, exist_ok=True)

                # Override the birli allowed memory
                self.cfg_birli_max_mem_gib -= int(gigabyte_to_gibibyte(working_space_gb))
                logger.info(
                    f"Using temporary work dir {self.cfg_proc_temp_working_path} for Birli output. Reduced "
                    f"allowed Birli memory to: {self.cfg_birli_max_mem_gib} GiB"
                )

                # The temp working path is RAM-backed, so WSClean gets the same reduction
                if self.cfg_wsclean_enabled:
                    self.wsclean_abs_mem_gib = calculate_abs_mem_gib(self.cfg_wsclean_max_mem_gib, working_space_gb)
                    logger.info(f"Reduced allowed WSClean memory to: {self.wsclean_abs_mem_gib} GiB")
            else:
                # Use output_dir
                self.working_path = self.cfg_proc_job_output_path
                logger.info(f"Using work dir {self.working_path} for Birli output.")

                # The measurement sets are on disk, so WSClean can have all of its memory
                if self.cfg_wsclean_enabled:
                    self.wsclean_abs_mem_gib = self.cfg_wsclean_max_mem_gib

            # Set measurement set name. For a picket fence observation Birli adds
            # a _chN or _chN-M suffix, creating one measurement set per band.
            self.ms_filename = os.path.join(self.working_path, f"{self.obs_id}{EXT_MS}")
            logger.info(f"Job Output measurement set(s) will be created as: {self.ms_filename}")

            # All files we could get are now in the processing_path
            logger.info("Ensuring all data is ready for processing...")
            result, error_message = self.check_obs_is_ready_to_process()

            # Update database that we are processing this obsid and we finished the download
            if result:
                update_calibration_request_calibration_started_status(
                    self.db_handler,
                    self.slurm_job_id,
                    datetime.datetime.now().astimezone(),
                )
            else:
                self.fail_job_downloading(error_message)
                self.stop(exit_code=EXIT_FAILURE)

            # We have all the files, so run birli
            self.current_task_name = "Birli"
            result, error_message = self.run_birli()

            if not result:
                self.fail_job_processing(error_message)
                self.stop(exit_code=EXIT_FAILURE)

            # Birli was successful so run hyperdrive!
            self.current_task_name = "Hyperdrive"
            result, error_message, calibration_command = self.run_hyperdrive(self.metafits_context)

            if not result:
                self.fail_job_processing(error_message)
                self.stop(exit_code=EXIT_FAILURE)

            # Get the solution files (still needed below for the export step)
            solution_files = glob.glob(os.path.join(self.cfg_proc_job_output_path, SOLUTIONS_FITS_GLOB))

            # If that worked, process the solutions and insert into db
            self.current_task_name = "Processing"
            logger.info("Processing solutions for db")
            result, error_message, fit_id = process_solutions(
                self.db_handler,
                self.obs_id,
                self.cfg_proc_job_input_path,
                self.cfg_proc_job_output_path,
                self.cfg_proc_phase_fit_niter,
                os.path.basename(self.cfg_hyperdrive_source_list_filename),
                self.cfg_hyperdrive_num_sources,
                calibration_command,
                self.gains_cut_off_max,
                self.gain_outlier_poly_degree,
                self.gain_outlier_mad_residual_threshold,
                self.gain_outlier_modify_gains,
                self.gain_outlier_plot_n_tiles_per_page,
                self.tile_bad_channel_fraction,
                self.cfg_hyperdrive_binary_path,
                self.cfg_proc_phase_outlier_nstd,
            )

            if result:
                # Now export the calibration solution FITS files to the export directory if configured
                if self.cfg_proc_cal_export_path is not None:
                    self.current_task_name = "Export solutions"
                    export_calibration_solutions(
                        solution_files, self.cfg_proc_cal_export_path, self.cfg_proc_cal_export_max_age_hours
                    )

                if fit_id:
                    self.succeed_job_processing(fit_id)
                    self.job_succeeded = True

                    # Ensure all mwax boxes know they can remove their files for this obs
                    if self.job_type == CalvinJobType.realtime:
                        self.current_task_name = "Releasing MWAX files"
                        self.release_mwax_files()

                    # Try and generate an index file
                    # NOTE: generate_plot_index_file returns a (success, index)
                    # tuple. Unpack it- a bare `if` on the tuple is always True.
                    index_success, index = generate_plot_index_file(
                        fit_id,
                        self.cfg_proc_plot_front_end_url,
                        self.cfg_proc_job_output_path,
                        os.path.join(self.cfg_proc_job_output_path, INDEX_JSON_FILENAME),
                    )
                    if index_success:
                        plot_upload_path = os.path.join(self.cfg_proc_plot_upload_path, str(fit_id))

                        # Go and upload all the files (including the index)
                        if upload_plot_files(self.cfg_proc_job_output_path, plot_upload_path):
                            self.published_index = index
                        else:
                            logger.warning(
                                f"{self.obs_id}: could not publish plots to {plot_upload_path}."
                                " Calibration itself succeeded; continuing."
                            )
                    else:
                        logger.warning(
                            f"{self.obs_id}: index.json generation failed, so plots were not"
                            " published for upload. Calibration itself succeeded; continuing."
                        )

                else:
                    # We returned True (no unexpected errors occurred)
                    # but we didn't get a fit_id. This is due to
                    # things like "no unflagged tiles found" which is
                    # an error, however there is nothing more we can do
                    # so update db as an error, but release any obs from
                    # mwax if this is realtime
                    if self.job_type == CalvinJobType.realtime:
                        self.current_task_name = "Releasing MWAX files"
                        self.release_mwax_files()

                    self.fail_job_processing(error_message)
                    self.stop(exit_code=EXIT_FAILURE)
            else:
                # Something unexpected went wrong
                self.fail_job_processing(error_message)
                self.stop(exit_code=EXIT_FAILURE)

            #
            # These clean ups only happens on success
            #
            # if this was asvo then delete the file from Acacia (Projects)
            # Get the filename from the url
            if self.job_type == CalvinJobType.mwa_asvo and self.delete_acacia_file:
                try:
                    acacia_filename = extract_filename_from_mwa_asvo_signed_url(self.mwa_asvo_download_url)

                    try:
                        rclone_delete_file(
                            rclone_profile=self.acacia_projects_profile,
                            bucket=self.acacia_projects_bucket,
                            filename=acacia_filename,
                        )
                        logger.info(
                            f"Successfully deleted {acacia_filename} from"
                            f" {self.acacia_projects_profile}:{self.acacia_projects_bucket}."
                        )
                    except CalledProcessError as cp:
                        if cp.returncode == 4:
                            # File didn't exist — this is ok- it might have been automatically cleaned up
                            logger.warning(
                                f"Tried to delete {acacia_filename} from"
                                f" {self.acacia_projects_profile}:{self.acacia_projects_bucket}"
                                " but rclone reports FileNotFound. Ignoring."
                            )
                        else:
                            logger.warning(
                                f"CalledProcessError deleting {acacia_filename} from"
                                f" {self.acacia_projects_profile}:{self.acacia_projects_bucket}. Ignoring."
                            )
                    except Exception:  # noqa: BLE001 - best-effort Acacia cleanup; ignored either way
                        logger.warning(
                            f"Error deleting {acacia_filename} from"
                            f" {self.acacia_projects_profile}:{self.acacia_projects_bucket}. Ignoring."
                        )
                except Exception:  # noqa: BLE001 - best-effort URL parse for cleanup; ignored either way
                    logger.warning(
                        f"Could not parse MWA ASVO presigned url {self.mwa_asvo_download_url}"
                        f" to get the filename to delete from {self.acacia_projects_profile}. Ignoring."
                    )

            # if we get here, the whole calibration solution was inserted ok.
            if not self.cfg_proc_keep_completed_visibility_files:
                # Remove visibilitiy files
                visibility_files = glob.glob(os.path.join(self.cfg_proc_job_input_path, f"{self.obs_id}_*_*_*.fits"))
                for file_to_delete in visibility_files:
                    remove_file(file_to_delete, False)

            # The solutions and plots are published, so now do the optional imaging.
            # A failure here is logged only; the job stays successful.
            if self.cfg_wsclean_enabled and fit_id and self.run_imaging():
                self.publish_images(fit_id)

            # Now remove the measurement sets too. Birli wrote them to
            # working_path (not job_input_path). Each one is a directory.
            self.remove_measurement_sets()

            # Final log message
            self.current_task_name = "Complete"
            self.stop(exit_code=0)

        except Exception as e:  # noqa: BLE001 - top-level SLURM job boundary; must not crash uncaught
            # Something really bad went wrong!
            error_message = f"Unhandled Exception: {e!s}"
            if self.job_succeeded:
                # The solution is already in the database, so this must not fail the job.
                logger.exception(f"{self.obs_id}: {error_message} after the job succeeded. Ignoring.")
                self.remove_measurement_sets()
                self.stop(exit_code=0)
            if self.data_downloaded:
                self.fail_job_processing(error_message)
            else:
                self.fail_job_downloading(error_message)
            self.stop(exit_code=EXIT_FAILURE)

    def release_mwax_files(self):
        """Release visibility files from MWAX boxes after processing.

        Calls webservices on each MWAX host to signal they can release the
        calibration observation files.
        """
        hostnames = set()
        # Loop through all the hosts and filenames and just get the set of hostnames
        for mwax_host_and_filename in self.mwax_download_filenames:
            # The filenames are in format: mwa@mwaxNN:/path_to_file/filename.fits
            at_pos = mwax_host_and_filename.index("@") + 1
            colon_pos = mwax_host_and_filename.index(":")
            hostname = mwax_host_and_filename[at_pos:colon_pos]
            hostnames.add(hostname)

        RETRY_WAIT_SECONDS = 10
        MAX_WAIT_FOR_MWAX_SECONDS = SECONDS_PER_HOUR
        start_time = datetime.datetime.now().astimezone()

        # Do this while there are hosts to release and we have not exceeded our MAX_WAIT_FOR_MWAX_SECONDS
        while (
            len(hostnames) > 0
            and (datetime.datetime.now().astimezone() - start_time).total_seconds() < MAX_WAIT_FOR_MWAX_SECONDS
        ):
            logger.info(f"Attempting to release {len(hostnames)} files from MWAX boxes...")
            successful_hosts = set()

            for hostname in hostnames:
                # call webservice for each host to release the obsid's files
                try:
                    call_webservice(
                        self.obs_id,
                        [
                            f"http://{hostname}:9999/release_cal_obs?obs_id={self.obs_id!s}",
                        ],
                        None,
                        max_retries=1,
                        timeout=60,
                        # /release_cal_obs changes state, so it is POST-only.
                        method="POST",
                    )
                    # success
                    successful_hosts.add(hostname)

                except ValueError as e:
                    # This is a 400<->500 error - so maybe just try again
                    logger.error(
                        f"{hostname}: ValueError calling release_cal_obs, will retry in {RETRY_WAIT_SECONDS} secs: {e}"
                    )

                except Exception as e:  # noqa: BLE001 - release_cal_obs retry loop; any failure just retries next pass
                    # A much worse error occurred- definitely try again
                    logger.error(
                        f"{hostname}: unexpected error calling release_cal_obs, will retry in {RETRY_WAIT_SECONDS} secs: {e}"
                    )

            # All remaining hosts have been tried- remove the successful ones from the set
            for hostname in successful_hosts:
                hostnames.remove(hostname)

            if len(hostnames) > 0:
                # We still have some hosts remaining, wait before trying again
                sleep(RETRY_WAIT_SECONDS)

    def select_sky_model(self) -> SkyModel:
        """Choose the hyperdrive sky model for this observation, from its centre channel.

        Sets cfg_hyperdrive_source_list_filename, cfg_hyperdrive_source_list_type and
        cfg_hyperdrive_num_sources to those of the chosen model.

        Returns:
            The chosen sky model.

        Raises:
            SkyModelError: If no sky model is for the observation's centre channel.
        """
        sky_model = select_sky_model_for_metafits(self.cfg_hyperdrive_sky_models, self.metafits_context)
        self.cfg_hyperdrive_source_list_filename = sky_model.filename
        self.cfg_hyperdrive_source_list_type = sky_model.source_list_type
        self.cfg_hyperdrive_num_sources = sky_model.num_sources
        return sky_model

    def fail_job_downloading(self, error_message: str):
        """Mark a job as failed during the download phase.

        Updates the database with error information and stops the processor.

        Args:
            error_message: Description of the error that occurred.
        """
        error_datetime = datetime.datetime.now().astimezone()
        # Update database
        try:
            update_calibration_request_download_complete_status(
                self.db_handler,
                self.slurm_job_id,
                self.request_id_list,
                None,
                error_datetime,
                error_message,
            )
        except Exception as e:  # noqa: BLE001 - best-effort DB status update; failure is only logged
            if logger:
                logger.info(
                    "Failed to update_calibration_request_download_complete_status. "
                    f"Params: {self.request_id_list}, None, {error_datetime}, {error_message}. "
                    f"Error: {e!s}"
                )

    def fail_job_processing(self, error_message: str):
        """Mark a job as failed during the processing phase.

        Updates the database with error information and stops the processor.

        Args:
            error_message: Description of the error that occurred.
        """
        error_datetime = datetime.datetime.now().astimezone()

        # Update database
        try:
            update_calibration_request_calibration_complete_status(
                self.db_handler,
                self.slurm_job_id,
                None,
                None,
                error_datetime,
                error_message,
            )
        except Exception as e:  # noqa: BLE001 - best-effort DB status update; failure is only logged
            if logger:
                logger.info(
                    "Failed to update_calibration_request_calibration_complete_status. "
                    f"Params: {self.obs_id}, None,  None, None, {error_datetime}, {error_message}. "
                    f"Error: {e!s}"
                )

    def succeed_job_processing(self, fit_id: int):
        """Mark a job as successfully completed.

        Updates the database with the completed status and fit_id.

        Args:
            fit_id: The ID of the fit/solution that was created.
        """
        # Update database
        update_calibration_request_calibration_complete_status(
            self.db_handler,
            self.slurm_job_id,
            datetime.datetime.now().astimezone(),
            fit_id,
            None,
            None,
        )

    def get_observation_file_list(self) -> tuple[bool, str]:
        """Get list of data files for the observation from the webservice.

        Waits for the observation to complete and then queries the webservice
        for the list of visibility files and their host locations.

        Returns:
            A tuple of (success, error_message). If successful, error_message is empty.
        """
        # Get the duration of the obs from the metafits and only proceed
        # if the current gps time is > the obs_id + duration + a constant
        exp_time = int(self.metafits_context.sched_duration_ms / 1000.0)
        current_gpstime: int = get_gpstime_of_now()

        # We need to allow for some time for the observation to update the database,
        # so add an additional 180 seconds before we check
        OBS_FINISH_DELAY_SECONDS = 180
        OBS_FINISH_WAIT_SECONDS = 10
        while current_gpstime < (self.obs_id + exp_time + OBS_FINISH_DELAY_SECONDS):
            if not self.running:
                return (
                    False,
                    "get_observation_file_list cancelled due to processor shutdown",
                )

            logger.warning(
                f"{self.obs_id} Observation is still in progress:"
                f" {current_gpstime} < ({self.obs_id} - {int(self.obs_id) + exp_time + OBS_FINISH_DELAY_SECONDS})"
                f". Sleeping for {OBS_FINISH_WAIT_SECONDS} seconds..."
            )
            self.sleep(OBS_FINISH_WAIT_SECONDS)
            current_gpstime = get_gpstime_of_now()

        # Ok, should be safe to get the list of files and hosts
        if self.running:
            try:
                ws_filenames_and_hosts: list[tuple[str, str]] = get_data_files_with_hostname_for_obsid_from_webservice(
                    self.obs_id
                )
            except Exception:  # noqa: BLE001 - webservice call already retries/logs internally
                # The previous call would have already logged tonnes of errors so no need to log anything specific here
                error_message = f"{self.obs_id} No webservice was able to provide list of data files."
                logger.error(error_message)
                return False, error_message

            # Assemble the filenames
            self.ws_filenames = []  # this is just filename
            self.mwax_download_filenames = []  # this is the full rsync user@host:/path/filename

            for filename, hostname in ws_filenames_and_hosts:
                # To use the 100G nic, we need to translate the hostname e.g. mwax01
                # to 192.168.120.201
                host_ip = hostname.replace("mwax", "192.168.120.2")

                self.mwax_download_filenames.append(f"mwa@{host_ip}:/{os.path.join('visdata/cal_outgoing/', filename)}")
                self.ws_filenames.append(filename)

            return True, ""
        else:
            return (
                False,
                "get_observation_file_list cancelled due to processor shutdown",
            )

    def get_mwa_asvo_client(self) -> gs.MwaAsvoClient:
        """Get the MWA ASVO client. Make it (and log in) if there is none yet.

        The client's HTTP clients use the [downloading] https_proxy and no_proxy, so the
        download goes via haproxy->mwacache->squid->Pawsey to use the 100G link, and the
        MWA ASVO API calls do not. Only the client uses them: the rest of the process
        (web service calls, rclone) does not.

        Returns:
            The client.

        Raises:
            MwaAsvoErrorApi: MWA_ASVO_API_KEY is not set, or the login failed.
        """
        if self.mwa_asvo_client is None:
            self.mwa_asvo_client = create_client(
                self.cfg_gs_api_timeout_seconds,
                proxy_env_vars={
                    ENV_HTTPS_PROXY: self.cfg_download_https_proxy,
                    ENV_NO_PROXY: self.cfg_download_no_proxy,
                },
            )
        return self.mwa_asvo_client

    def download_mwa_asvo_data(self) -> tuple[bool, str, bool]:
        """Download and extract MWA ASVO observation data from URL. The caller will try this X times.

        Downloads a tarball from the MWA ASVO download URL and extracts it to
        the job input path. Checks for its existence first.

        Returns:
            A tuple of (success, error_message, retry_this_download). If successful, error_message is empty.
        """
        # Given the URL from command line args, download and untar the MWA ASVO data
        retry_this_download = True  # We only don't try again if the issue is unrecoverable- e.g. the download expired
        try:
            # Determine what the filename will be
            tar_filename = extract_filename_from_mwa_asvo_signed_url(self.mwa_asvo_download_url)
            full_tar_filename = os.path.join(self.cfg_proc_job_input_path, tar_filename)

            if not check_remote_file_exists(self.acacia_projects_profile, self.acacia_projects_bucket, tar_filename):
                message = (
                    "MWA ASVO data no longer exists. It might have expired or been"
                    " deleted by a recent request for this obsid. Erroring job."
                )
                logger.warning(f"{self.obs_id}: {message}")

                return False, message, False

            logger.info(
                f"{self.obs_id}: Attempting to download MWA ASVO data"
                f" {self.mwa_asvo_download_url} to {full_tar_filename}..."
            )

            # old was: cmdline = f'wget -q -O - "{self.mwa_asvo_download_url}"
            #   | tar -x -C {self.cfg_proc_job_input_path}'
            #
            # Do the download. The library keeps the tar file (we extract it below),
            # retries a failing transfer for cfg_download_mwa_asvo_retry_seconds and
            # resumes a partial file. If the download fails, it raises an exception.
            #
            start_time = time.monotonic()

            client = self.get_mwa_asvo_client()
            options = gs.DownloadOptions(
                self.cfg_proc_job_input_path,
                keep_tar=True,
                job_subdirectory=False,
                retry_duration=self.cfg_download_mwa_asvo_retry_seconds,
            )
            client.download_job(self.asvo_job_id, options)
            elapsed_seconds = time.monotonic() - start_time

            file_size_bytes = os.stat(full_tar_filename).st_size
            gbps = get_gbps(bytes_to_gigabytes(file_size_bytes), elapsed_seconds)
            logger.info(
                f"{self.obs_id!s} Download of {full_tar_filename} complete."
                f" Size: {bytes_to_gigabytes(file_size_bytes):.1f} GB"
                f" Time: {elapsed_seconds:.1f}s"
                f" Rate: {gbps:.1f} Gbps"
            )

        except (gs.MwaAsvoErrorJobExpired, gs.MwaAsvoErrorNoMwaAsvoJob) as e:
            # The job has expired, or MWA ASVO does not have it. Downloading again cannot help.
            error_message = (
                f"Failed to download observation {self.obs_id} (MWA ASVO job {self.asvo_job_id}):"
                " The MWA ASVO job download has expired. This calibration request"
                f" will be readded to the table and retried. {type(e).__name__}: {e}"
            )
            logger.warning(error_message)
            return False, error_message, False

        except Exception as e:
            error_message = (
                f"Failed to download observation {self.obs_id} (MWA ASVO job {self.asvo_job_id})"
                f" from {self.mwa_asvo_download_url}. {type(e).__name__}: {e}"
            )
            logger.exception(error_message)
            return False, error_message, retry_this_download

        # now extract the tar
        exit_error_message = ""
        try:
            self.current_task_name = "Untaring files"
            logger.info(f"Extracting {full_tar_filename} to {self.cfg_proc_job_input_path}")
            extract_tar(full_tar_filename, self.cfg_proc_job_input_path)
            logger.info(f"Extracted {full_tar_filename} successfully.")
            exit_bool = True

        except Exception:
            exit_error_message = f"Failed to untar {tar_filename}."
            logger.exception(exit_error_message)
            exit_bool = False
        finally:
            # delete the tar file
            logger.info(f"Cleaning up {full_tar_filename}")
            remove_file(full_tar_filename, raise_error=False)

        return exit_bool, exit_error_message, retry_this_download

    def download_realtime_data(self) -> tuple[bool, str]:
        """Download realtime visibility files from MWAX boxes via rsync.

        Performs parallel rsync operations to download files from multiple MWAX
        hosts using a worker pool.

        Returns:
            A tuple of (success, error_message). If successful, error_message is empty.
        """
        # In parallel download all the files

        # Now download the files
        COPY_WORKERS = 24

        try:
            with Pool(processes=COPY_WORKERS, initializer=_pool_worker_init) as pool:
                results = pool.starmap(
                    copy_file_rsync,
                    zip(
                        self.mwax_download_filenames,
                        repeat(self.cfg_proc_job_input_path),
                        repeat(self.cfg_download_realtime_file_timeout),
                    ),
                )

            all_errors = ""
            for index, result in enumerate(results):
                if not result:
                    all_errors += f"{self.ws_filenames[index]} "

            if all_errors != "":
                error_message = f"Error downloading files: {all_errors}"
                logger.error(error_message)
                return False, error_message

            return True, ""
        except Exception as e:  # noqa: BLE001 - top-level file-download boundary; reported via return value
            error_message = f"Exception downloading files: {e!s}"
            logger.error(error_message)
            return False, error_message

    def check_obs_is_ready_to_process(self) -> tuple[bool, str]:
        """Verify that all expected data files are present and ready to process.

        Checks that the number of downloaded visibility files matches the expected
        count from the webservice file list.

        Returns:
            A tuple of (success, message). Message contains diagnostic information.
        """
        # we need a list of files from the work dir
        # this first list has the full path
        # put a basic UNIX pattern so we don't pick up the metafits

        try:
            # Check for gpubox files (mwax OR legacy)
            glob_spec = f"{self.obs_id}_*_*_*.fits"
            data_dir_full_path_files = glob.glob(os.path.join(self.cfg_proc_job_input_path, glob_spec))
            data_dir_filenames = [os.path.basename(i) for i in data_dir_full_path_files]
            data_dir_filenames.sort()

            # How does what we need compare to what we have?
            return_value = len(data_dir_filenames) == len(self.ws_filenames)

            message = (
                f"{self.obs_id} check_obs_is_ready_to_process() == {return_value}"
                f" (WS: {len(self.ws_filenames)}, data_dir: {len(data_dir_filenames)})"
            )

            logger.info(message)

            return return_value, message

        except Exception as e:  # noqa: BLE001 - top-level readiness-check boundary; reported via return value
            return False, f"Exception in check_obs_is_ready_to_process: {e!s}"

    def run_birli(self) -> tuple[bool, str]:
        """Execute Birli preprocessing to produce CASA measurement set(s).

        Runs Birli with appropriate parameters to preprocess visibility data
        and create measurement set output (one per contiguous coarse channel band).

        Returns:
            A tuple of (success, error_message). If successful, error_message is empty.
        """
        birli_success: bool = False

        # Determine if the obs is oversampled
        oversampled = self.metafits_context.oversampled

        # Run Birli
        logger.info(f"{self.obs_id}: Running Birli...")
        birli_success = run_birli(
            self.cfg_proc_job_input_path,
            self.metafits_filename,
            self.ms_filename,
            self.cfg_proc_job_output_path,
            self.obs_id,
            oversampled,
            self.cfg_birli_binary_path,
            self.cfg_birli_max_mem_gib,
            self.cfg_birli_timeout,
            self.cfg_birli_freq_res_khz * 1000,
            self.cfg_birli_int_time_res_sec,
            self.cfg_birli_edge_width_khz * 1000,
        )

        if birli_success:
            return True, ""
        else:
            return False, "Birli run failed. See logs"

    def run_hyperdrive(self, metafits_context: mwalib.MetafitsContext) -> tuple[bool, str, str]:
        """Execute Hyperdrive calibration to produce calibration solutions.

        Runs Hyperdrive calibration on preprocessed measurement sets, generates
        statistics and plots, and exports solutions to configured directories.

        Args:
            metafits_context: Metafits context for translating ant no to tileid and name

        Returns:
            A tuple of (success, error_message, calibration_command). If successful, error_message is empty.
        """
        hyperdrive_success = False

        # If all good run hyperdrive- once per measurement set created
        # N (where N>1) measurement sets are generated if Birli sees the obs is picket fence
        # Therefore we need to run hyperdrive N times too
        #
        # get a list of the measurement sets (directories)
        ms_files = sorted(glob.glob(os.path.join(self.working_path, f"*{EXT_MS}")))

        # Run hyperdrive (might be multiple times if picket fence)
        hyperdrive_success, calibration_command = run_hyperdrive(
            ms_files,
            self.metafits_filename,
            metafits_context,
            self.cfg_proc_job_output_path,
            self.obs_id,
            self.cfg_hyperdrive_binary_path,
            self.cfg_hyperdrive_source_list_filename,
            self.cfg_hyperdrive_source_list_type,
            self.cfg_hyperdrive_num_sources,
            self.cfg_hyperdrive_timeout,
            self.hyperdrive_extra_args,
            self.cfg_birli_edge_width_khz * 1000,
        )

        if hyperdrive_success:
            return True, "", calibration_command
        else:
            return False, "Hyperdrive run failed. See logs", calibration_command

    def remove_measurement_sets(self) -> None:
        """Remove all measurement sets (Birli's and calibrated) from the working path.

        Each measurement set is a directory. This is best effort: a failure is logged and ignored.
        Nothing is removed if keep_completed_visibility_files is set.
        """
        if self.cfg_proc_keep_completed_visibility_files:
            return

        for ms_dir_to_delete in glob.glob(os.path.join(self.working_path, f"*{EXT_MS}")):
            try:
                shutil.rmtree(ms_dir_to_delete)
            except OSError:
                logger.warning(f"{self.obs_id}: could not remove measurement set {ms_dir_to_delete}. Ignoring.")

    def publish_images(self, fit_id: int) -> None:
        """Publish the imaging outputs to <plot_upload_path>/<fit_id>_images.

        This is the second publish for the fit. It only runs if the first one (solutions and plots)
        worked, because the extended index.json it uploads describes the files of both. Any failure is
        only logged and the job stays successful.

        Args:
            fit_id: The fit ID of the calibration solution.
        """
        try:
            if self.published_index is None:
                logger.warning(
                    f"{self.obs_id}: the solutions and plots were not published, so the images are not published."
                )
                return

            self.current_task_name = "Publishing images"
            extended_index = extend_plot_index(
                self.published_index,
                find_image_files(self.cfg_proc_job_output_path),
                fit_id,
                self.cfg_proc_plot_front_end_url,
            )
            images_path = os.path.join(self.cfg_proc_plot_upload_path, f"{fit_id}{IMAGES_DIR_SUFFIX}")
            if not upload_image_files(self.cfg_proc_job_output_path, images_path, extended_index):
                logger.warning(
                    f"{self.obs_id}: could not publish images to {images_path}. Calibration itself succeeded."
                )
        except Exception:  # noqa: BLE001 - imaging is optional; it must not fail a job that already succeeded
            logger.exception(f"{self.obs_id}: unhandled exception publishing images. Calibration itself succeeded.")

    def run_imaging(self) -> bool:
        """Apply the solutions to each band, then image the calibrated bands with WSClean.

        Runs after the solutions and plots are published, so any failure is only
        logged and the job stays successful. This calls calvin.imaging.run_imaging_steps().

        Returns:
            True if WSClean ran successfully, False otherwise.
        """
        wsclean_args = self.cfg_wsclean_args
        if self.wsclean_image_settings is not None:
            wsclean_args = dataclasses.replace(
                wsclean_args, size=self.wsclean_image_settings.size, scale=self.wsclean_image_settings.scale
            )
        elif self.cfg_wsclean_enabled:
            logger.warning(f"{self.obs_id}: no WSClean image size and scale. Skipping imaging.")
            return False

        settings = ImagingSettings(
            hyperdrive_binary_path=self.cfg_hyperdrive_binary_path,
            apply_timeout=self.cfg_hyperdrive_apply_timeout,
            wsclean_binary_path=self.cfg_wsclean_binary_path,
            wsclean_timeout=self.cfg_wsclean_timeout,
            wsclean_args=wsclean_args,
            wsclean_abs_mem_gib=self.wsclean_abs_mem_gib,
            remove_input_ms=not self.cfg_proc_keep_completed_visibility_files,
        )

        def set_task_name(name: str) -> None:
            self.current_task_name = name

        return run_imaging_steps(
            self.obs_id,
            self.metafits_filename,
            self.cfg_proc_job_output_path,
            self.working_path,
            settings,
            set_task_name,
        )

    def stop(self, exit_code: int = 0):
        """Shutdown the processor and close all connections.

        Args:
            exit_code: The exit code to return when exiting

        Closes database connections and terminates the processor.
        """
        # Close all database connections
        try:
            if self.db_handler is not None:
                self.db_handler.close()
        except Exception:
            logger.exception("Problem closing database connection. Ignoring and continuing.")

        self.running = False

        if logger is not None:
            if exit_code == 0:
                logger.info("Process completed successfully.")
            else:
                logger.info("Process completed with errors.")

        sys.exit(exit_code)

    def get_extra_status(self) -> dict:
        """Daemon-specific status keys: the current job's identifying details.

        Returns:
            A dict with slurm_job_id, obs_id, job_type, task, and requests
            (a comma-separated string of request IDs).
        """
        requests = ",".join(str(r) for r in self.request_id_list)

        return {
            "slurm_job_id": self.slurm_job_id,
            "obs_id": self.obs_id,
            "job_type": self.job_type.value,
            "task": self.current_task_name,
            "requests": requests,
        }

    def signal_handler(self, _signum, _frame):
        """Handle SIGINT, SIGTERM, and SIGUSR1 signals for graceful shutdown.

        Args:
            _signum: The signal number received.
            _frame: Stack frame (unused).
        """
        if _signum == signal.SIGUSR1:
            signal_message = "Slurm hit walltime"
        elif _signum == signal.SIGINT:
            signal_message = "Received SIGINT"
        elif _signum == signal.SIGTERM:
            signal_message = "Received SIGTERM"
        else:
            signal_message = f"Received unknown signal {_signum}"

        if self.job_succeeded:
            # The solution is already in the database (this is imaging running
            # out of time or being cancelled), so do not touch the database.
            logger.warning(
                f"{self.obs_id}: {signal_message} after the job succeeded. Stopping without updating the db."
            )
            self.remove_measurement_sets()
            self.stop(exit_code=0)

        # Update the database that this job has been cancelled
        logger.warning("Updating job to cancelled...")
        if self.data_downloaded:
            self.fail_job_processing(f"Cancelled: {signal_message}")
        else:
            self.fail_job_downloading(f"Cancelled: {signal_message}")

        # Stop any Processors
        logger.warning(f"{signal_message}. Shutting down processor...")
        self.stop(exit_code=EXIT_FAILURE)

    def initialise(
        self,
        config_filename,
        obs_id: int,
        slurm_job_id: int,
        asvo_job_id: int | None,
        job_type: CalvinJobType,
        mwa_asvo_download_url: str,
        request_ids: list[int],
        override_db_handler: MWAXDBHandler | None = None,
    ):
        """Initialize the processor from configuration and job parameters.

        Args:
            config_filename: Path to the configuration file.
            obs_id: The observation ID to process.
            slurm_job_id: The SLURM job ID of this job.
            asvo_job_id: For MWA ASVO jobs, we pass in the MWA ASVO job id which we
                use in giant-squid to do the download.
            job_type: Type of job (realtime or mwa_asvo).
            mwa_asvo_download_url: Download URL for MWA ASVO jobs (empty for realtime).
            request_ids: List of request IDs associated with this job.
            override_db_handler: If present, this will override the default
                MWAXDBHandler (this is used for testing via tests/tests_fakedb.py
                FakeMWAXDBHandler). Defaults to None.
        """
        # Get this hosts hostname
        self.hostname = get_hostname()
        self.job_type = job_type
        self.mwa_asvo_download_url = mwa_asvo_download_url
        self.obs_id = obs_id
        self.slurm_job_id = slurm_job_id
        self.request_id_list = request_ids
        if asvo_job_id is not None:
            self.asvo_job_id = asvo_job_id

        if not os.path.exists(config_filename):
            print(f"Configuration file location {config_filename} does not exist. Quitting.")
            sys.exit(EXIT_FAILURE)

        # Make sure we can Ctrl-C / kill out of this
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
        signal.signal(signal.SIGUSR1, self.signal_handler)

        # Parse config file
        config = ConfigParser()
        with open(config_filename, "r", encoding="utf-8") as config_file:
            config.read_file(config_file)

        # read from config file
        self.cfg_log_path = config.get(SECTION_MWAX_MOVER, "log_path")

        if not os.path.exists(self.cfg_log_path):
            print(f"log_path {self.cfg_log_path} does not exist. Quiting.")
            sys.exit(EXIT_FAILURE)

        # Read log level
        config_file_log_level: str | None = read_optional_config(config, SECTION_MWAX_MOVER, CONFIG_KEY_LOG_LEVEL)
        if config_file_log_level:
            logger.setLevel(config_file_log_level)

        logger.info(f"Starting mwax_calvin_processor processor...v{version.get_mwax_mover_version_string()}")
        logger.info(f"Reading config file: {config_filename}")

        #
        # MWA database
        #
        db_handler_from_config = MWAXDBHandler.from_config(config)
        self.cfg_db_host = db_handler_from_config.host
        self.cfg_db_name = db_handler_from_config.db_name
        self.cfg_db_user = db_handler_from_config.user
        self.cfg_db_pass = db_handler_from_config.password
        self.cfg_db_port = db_handler_from_config.port

        # Initiate database connection
        self.db_handler = override_db_handler if override_db_handler else db_handler_from_config

        #
        # Any errors after here can be recorded in the db
        #
        try:
            # health
            self._read_health_config(config)

            #
            # Downloading
            #
            self.cfg_download_retries = int(read_config(config, SECTION_DOWNLOADING, "download_retries"))
            self.cfg_download_retry_wait = int(read_config(config, SECTION_DOWNLOADING, "download_retry_wait"))
            self.cfg_download_realtime_file_timeout = int(
                read_config(config, SECTION_DOWNLOADING, "realtime_download_file_timeout")
            )
            # How long the giant-squid library retries a failing MWA ASVO download, in
            # seconds (0: no retries). It resumes a partial file. Optional: the default
            # is the library's DEFAULT_DOWNLOAD_RETRY_DURATION. The key keeps the
            # mwaasvo_ prefix of the other keys of deployed .cfg files (docs/CLEANUP.md 3.1).
            download_retry_seconds = read_optional_config(
                config, SECTION_DOWNLOADING, CONFIG_KEY_MWA_ASVO_DOWNLOAD_RETRY_SECONDS
            )
            self.cfg_download_mwa_asvo_retry_seconds = (
                gs.DEFAULT_DOWNLOAD_RETRY_DURATION if download_retry_seconds is None else float(download_retry_seconds)
            )
            if self.cfg_download_mwa_asvo_retry_seconds < 0:
                raise ValueError(
                    f"[{SECTION_DOWNLOADING}] {CONFIG_KEY_MWA_ASVO_DOWNLOAD_RETRY_SECONDS} must not be negative,"
                    f" not {download_retry_seconds}."
                )
            # Routes MWA ASVO downloads via haproxy->mwacache->squid->Pawsey so they
            # can use the 100G link, while excluding ASVO's own authentication and
            # other API calls from that routing. New keys -- fall back to today's
            # hard-coded values as defaults, so no deployed .cfg breaks.
            self.cfg_download_https_proxy = (
                read_optional_config(config, SECTION_DOWNLOADING, "https_proxy") or "http://localhost:3128"
            )
            self.cfg_download_no_proxy = (
                read_optional_config(config, SECTION_DOWNLOADING, "no_proxy") or "asvo.mwatelescope.org"
            )
            # The time limit for one MWA ASVO API request. In a download it is the
            # longest wait for the next data, not a limit on the whole download.
            self.cfg_gs_api_timeout_seconds = read_api_timeout_seconds(config)

            #
            # Birli
            #

            # Birli timeout
            self.cfg_birli_timeout = int(
                read_config(
                    config,
                    SECTION_BIRLI,
                    "timeout",
                )
            )

            # Get Birli max mem
            self.cfg_birli_max_mem_gib = int(
                read_config(
                    config,
                    SECTION_BIRLI,
                    "max_mem_gib",
                )
            )

            # Get the Birli binary
            self.cfg_birli_binary_path = read_config(
                config,
                SECTION_BIRLI,
                "binary_path",
            )

            if not os.path.exists(self.cfg_birli_binary_path):
                logger.error(f"birli_binary_path location  {self.cfg_birli_binary_path} does not exist. Quitting.")
                sys.exit(EXIT_FAILURE)

            # Get Birli freq res
            self.cfg_birli_freq_res_khz = int(
                read_config(
                    config,
                    SECTION_BIRLI,
                    "freq_res_khz",
                )
            )

            # Get Birli time res
            self.cfg_birli_int_time_res_sec = float(
                read_config(
                    config,
                    SECTION_BIRLI,
                    "int_time_res_sec",
                )
            )

            # Get Birli edge width
            self.cfg_birli_edge_width_khz = int(
                read_config(
                    config,
                    SECTION_BIRLI,
                    "edge_width_khz",
                )
            )

            #
            # Hyperdrive config
            #
            self.cfg_hyperdrive_num_sources = int(
                read_config(
                    config,
                    SECTION_HYPERDRIVE,
                    "num_sources",
                )
            )

            # The sky models: one [skymodel:<name>] section each, chosen for each observation by its centre
            # channel (see calvin.sky_model). The model for the current observation is chosen in start().
            try:
                self.cfg_hyperdrive_sky_models = sky_models_from_config(config)
            except SkyModelError as sky_model_error:
                logger.error(f"Sky model config is not valid: {sky_model_error} Quitting.")
                sys.exit(EXIT_FAILURE)

            sky_model_problems = sky_model_file_problems(self.cfg_hyperdrive_sky_models)
            if sky_model_problems:
                logger.error("\n".join(sky_model_problems) + " Quitting.")
                sys.exit(EXIT_FAILURE)

            # hyperdrive timeout
            self.cfg_hyperdrive_timeout = int(
                read_config(
                    config,
                    SECTION_HYPERDRIVE,
                    "timeout",
                )
            )

            # hyperdrive solutions-apply timeout
            self.cfg_hyperdrive_apply_timeout = int(
                read_config(
                    config,
                    SECTION_HYPERDRIVE,
                    "apply_timeout",
                )
            )

            # Get the hyperdrive binary
            self.cfg_hyperdrive_binary_path = read_config(
                config,
                SECTION_HYPERDRIVE,
                "binary_path",
            )

            if not os.path.exists(self.cfg_hyperdrive_binary_path):
                logger.error(
                    f"hyperdrive_binary_path location  {self.cfg_hyperdrive_binary_path} does not exist. Quitting."
                )
                sys.exit(EXIT_FAILURE)

            # hyperdrive extra args
            self.hyperdrive_extra_args = str(
                read_config(
                    config,
                    SECTION_HYPERDRIVE,
                    "extra_args",
                )
            )

            #
            # wsclean config
            #
            self.cfg_wsclean_enabled = read_config_bool(
                config,
                SECTION_WSCLEAN,
                "enabled",
            )

            self.cfg_wsclean_binary_path = read_config(
                config,
                SECTION_WSCLEAN,
                "binary_path",
            )

            # The binary is only needed if imaging is on
            if self.cfg_wsclean_enabled and not os.path.exists(self.cfg_wsclean_binary_path):
                logger.error(f"wsclean binary_path location {self.cfg_wsclean_binary_path} does not exist. Quitting.")
                sys.exit(EXIT_FAILURE)

            self.cfg_wsclean_timeout = int(
                read_config(
                    config,
                    SECTION_WSCLEAN,
                    "timeout",
                )
            )

            # The imaging options are only needed (and only checked) if imaging is on
            if self.cfg_wsclean_enabled:
                self.cfg_wsclean_max_mem_gib = int(read_config(config, SECTION_WSCLEAN, "max_mem_gib"))

                try:
                    self.cfg_wsclean_args = wsclean_args_from_config(config)
                    self.cfg_wsclean_compact_array_baseline_max_length = read_compact_array_baseline_max_length(config)
                    self.cfg_wsclean_compact_image_size = read_compact_image_size(config)
                    self.cfg_wsclean_extended_image_size = read_extended_image_size(config)
                except ValueError as wsclean_error:
                    logger.error(f"Invalid [wsclean] config: {wsclean_error} Quitting.")
                    sys.exit(EXIT_FAILURE)

            #
            # processing config
            #
            # Get the job_input_path dir
            self.cfg_proc_job_input_path = read_config(
                config,
                SECTION_PROCESSING,
                "job_input_path",
            )

            if not os.path.exists(self.cfg_proc_job_input_path):
                logger.error(f"job_input_path location  {self.cfg_proc_job_input_path} does not exist. Quitting.")
                sys.exit(EXIT_FAILURE)

            # Get the job_output_path dir
            self.cfg_proc_job_output_path = read_config(
                config,
                SECTION_PROCESSING,
                "job_output_path",
            )

            if not os.path.exists(self.cfg_proc_job_output_path):
                logger.error(f"job_output_path location  {self.cfg_proc_job_output_path} does not exist. Quitting.")
                sys.exit(EXIT_FAILURE)

            # Get the temp working dir
            self.cfg_proc_temp_working_path = read_config(
                config,
                SECTION_PROCESSING,
                "temp_working_path",
            )

            if not os.path.exists(self.cfg_proc_temp_working_path):
                if self.cfg_proc_temp_working_path.startswith("/tmp"):
                    # Create it (if it does not start with /tmp assume it is a permanent path in
                    # which case user has to create it
                    logger.debug(
                        f"temp_working_path location {self.cfg_proc_temp_working_path} does not exist, creating it."
                    )
                    os.makedirs(self.cfg_proc_temp_working_path)
                else:
                    logger.error(
                        f"temp_working_path location  {self.cfg_proc_temp_working_path} does not exist. Quitting."
                    )
                    sys.exit(EXIT_FAILURE)

            self.cfg_proc_keep_completed_visibility_files = read_config_bool(
                config,
                SECTION_PROCESSING,
                "keep_completed_visibility_files",
            )

            # Get the cal_export_path dir
            self.cfg_proc_cal_export_path = read_optional_config(
                config,
                SECTION_PROCESSING,
                "cal_export_path",
            )

            if self.cfg_proc_cal_export_path is None:
                logger.warning("cal_export_path not set. Will not be exporting calibration solution files.")
            else:
                if not os.path.exists(self.cfg_proc_cal_export_path):
                    logger.error(f"cal_export_path location  {self.cfg_proc_cal_export_path} does not exist. Quitting.")
                    sys.exit(EXIT_FAILURE)

            self.cfg_proc_cal_export_max_age_hours = int(
                read_config(
                    config,
                    SECTION_PROCESSING,
                    "cal_export_max_age_hours",
                )
            )

            self.cfg_proc_phase_fit_niter = int(
                read_config(
                    config,
                    SECTION_PROCESSING,
                    "phase_fit_niter",
                )
            )

            self.cfg_proc_phase_outlier_nstd = float(
                read_config(
                    config,
                    SECTION_PROCESSING,
                    "phase_outlier_nstd",
                )
            )

            # Get the plot_upload_path dir
            self.cfg_proc_plot_upload_path = read_config(
                config,
                SECTION_PROCESSING,
                "plot_upload_path",
            )

            if not os.path.exists(self.cfg_proc_plot_upload_path):
                logger.error(f"plot_upload_path location  {self.cfg_proc_plot_upload_path} does not exist. Quitting.")
                sys.exit(EXIT_FAILURE)

            # Get the base url of our calibration web front end (in front of the S3 bucket)
            self.cfg_proc_plot_front_end_url = read_config(config, SECTION_PROCESSING, "plot_front_end_url")

            if config.has_option(SECTION_PROCESSING, "gains_cut_off_max"):
                gains_cut_off_max: str = read_config(config, SECTION_PROCESSING, "gains_cut_off_max")

                try:
                    self.gains_cut_off_max = float(gains_cut_off_max)
                except ValueError:
                    self.gains_cut_off_max = None
            else:
                self.gains_cut_off_max = None

            if self.gains_cut_off_max is not None:
                logger.info(f"Gains will be cut off at {self.gains_cut_off_max}.")
            else:
                logger.info("Gains cut off/clipping disabled.")

            self.acacia_projects_profile = read_config(
                config=config, section=SECTION_PROCESSING, key="acacia_projects_profile"
            )
            self.acacia_projects_bucket = read_config(
                config=config, section=SECTION_PROCESSING, key="acacia_projects_bucket"
            )

            self.gain_outlier_poly_degree = int(
                read_config(config=config, section=SECTION_PROCESSING, key="gain_outlier_poly_degree")
            )
            self.gain_outlier_mad_residual_threshold = float(
                read_config(
                    config=config,
                    section=SECTION_PROCESSING,
                    key="gain_outlier_mad_residual_threshold",
                )
            )
            self.gain_outlier_modify_gains = read_config_bool(
                config=config, section=SECTION_PROCESSING, key="gain_outlier_modify_gains"
            )
            self.gain_outlier_plot_n_tiles_per_page = int(
                read_config(
                    config=config,
                    section=SECTION_PROCESSING,
                    key="gain_outlier_plot_n_tiles_per_page",
                )
            )
            self.tile_bad_channel_fraction = float(
                read_config(
                    config=config,
                    section=SECTION_PROCESSING,
                    key="tile_bad_channel_fraction",
                )
            )

        except Exception as e:  # noqa: BLE001 - top-level config-init boundary; must not crash uncaught
            error_message = str(e)
            self.fail_job_downloading(error_message)
            sys.exit(EXIT_FAILURE)

    def initialise_from_command_line(self):
        """Initialize the processor from command-line arguments.

        Parses command-line arguments and calls initialise() with extracted parameters.
        """

        # Get command line args
        parser = argparse.ArgumentParser()
        parser.description = (
            "A command line tool which is part of the"
            " MWA correlator for the MWA. It will be launched via a SLURM "
            " job and either download a realtime calibrator obs from MWAX or "
            "download data from an MWA ASVO URL. Either way it will then run "
            "Birli and Hyperdrive and then upload the calibration solution."
        )

        parser.add_argument("-c", "--cfg", required=True, help="Configuration file location.\n")
        parser.add_argument("-o", "--obs-id", required=True, type=int, help="ObservationID.\n")
        parser.add_argument("-s", "--slurm-job-id", required=True, type=int, help="This Slurm Job ID.\n")
        parser.add_argument("-a", "--asvo-job-id", required=False, type=int, help="MWA ASVO Job ID.\n")
        parser.add_argument(
            "-r",
            "--request-ids",
            required=True,
            type=str,
            help="A comma separated list of one or more request ids.\n",
        )
        parser.add_argument(
            "-j",
            "--job-type",
            required=True,
            type=CalvinJobType,
            choices=list(CalvinJobType),
            help="MWA ASVO or Realtime job.\n",
        )
        parser.add_argument(
            "-u",
            "--mwa-asvo-download-url",
            required=False,
            default="",
            help="For MWA ASVO processing- the download URL for the MWA ASVO job.\n",
        )

        args = vars(parser.parse_args())

        # Check that config file exists
        config_filename = args["cfg"]
        print(f"Command line argument 'cfg' == {config_filename}")

        obs_id = args["obs_id"]
        print(f"Command line argument 'obs-id' == {obs_id}")

        if not is_int(obs_id):
            print(f"ERROR: cmd line argument obs-id {obs_id} is not a number. Aborting.")
            sys.exit(EXIT_FAILURE)

        slurm_job_id = args["slurm_job_id"]
        print(f"Command line argument 'slurm-job-id' == {slurm_job_id}")

        if not is_int(slurm_job_id):
            print(f"ERROR: cmd line argument slurm-job-id {slurm_job_id} is not a number. Aborting.")
            sys.exit(EXIT_FAILURE)

        if args["asvo_job_id"] is not None:
            print(f"Command line argument 'asvo-job-id' == {args['asvo_job_id']}")

            asvo_job_id = int(args["asvo_job_id"])

            if not is_int(args["asvo_job_id"]):
                print(f"ERROR: cmd line argument asvo-job-id {args['asvo_job_id']} is not a number. Aborting.")
                sys.exit(EXIT_FAILURE)
        else:
            asvo_job_id = None

        job_type = args["job_type"]
        print(f"Command line argument 'job-type' == {job_type}")

        if not args["mwa_asvo_download_url"]:
            mwa_asvo_download_url = ""
            print("Command line argument 'mwa-asvo-download-url' == not passed")
        else:
            mwa_asvo_download_url = args["mwa_asvo_download_url"]
            print(f"Command line argument 'mwa-asvo-download-url' == {mwa_asvo_download_url}")

        if job_type == CalvinJobType.mwa_asvo and mwa_asvo_download_url == "":
            print(
                f"ERROR: cmd line argument job-type {job_type.value} is not a valid without "
                "the mwa_asvo_download_url being provided too. Aborting."
            )
            sys.exit(EXIT_FAILURE)

        # Get a list of request ids
        request_ids: list[int] = []
        request_ids_string: str = args["request_ids"]
        print(f"Command line argument 'request-ids' == {request_ids_string}")
        request_ids_string_list: list[str] = request_ids_string.split(",")

        for request_id_str in request_ids_string_list:
            request_id_str = request_id_str.strip()
            if is_int(request_id_str):
                request_ids.append(int(request_id_str))
            else:
                print(
                    f"ERROR: request-ids param '{request_ids_string}' must be one or more positive integers"
                    " separated by commas. Aborting."
                )
                sys.exit(EXIT_FAILURE)
        # Check we got at least one
        if len(request_ids) == 0:
            print(f"ERROR: request-ids param '{request_ids_string}' must contain at least one request-id. Aborting.")
            sys.exit(EXIT_FAILURE)
        print(f"request_ids parsed as: {request_ids}")

        self.initialise(
            config_filename,
            int(obs_id),
            int(slurm_job_id),
            asvo_job_id,
            job_type,
            mwa_asvo_download_url,
            request_ids,
        )


def main():
    """Main entry point for the MWA Calvin processor process."""
    processor = MWAXCalvinProcessor()

    try:
        processor.initialise_from_command_line()
        processor.start()
        sys.exit(0)
    except Exception:
        logger.exception("Exited with error")


if __name__ == "__main__":
    main()
