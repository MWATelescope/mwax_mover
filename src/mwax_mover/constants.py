"""Module-level constants shared across the mwax_mover package.

Command-string substitution tokens: __FILE__/__FILENOEXT__
(FILE_REPLACEMENT_TOKEN/FILENOEXT_REPLACEMENT_TOKEN).

Directory watch modes: MODE_WATCH_DIR_FOR_NEW/_FOR_RENAME/_FOR_RENAME_OR_NEW.

INI config: the section names used across the CLI daemons (SECTION_*,
except the three metadata-database sections -- see the comment above
SECTION_MWAX_MOVER); the CONFIG_KEY_* names for config keys read
identically by two or more CLI daemons.

Time/size/exit-code basics: SECONDS_PER_MINUTE/SECONDS_PER_HOUR;
EXIT_FAILURE, the single non-zero process exit code used for every
abnormal CLI termination; DEFAULT_POSTGRES_PORT.

Network: MWA_WEBSERVICE_HOSTS, the two MWA webservice hosts tried in
order by every caller that queries the metadata webservice.

File naming: the MWA data file extensions (EXT_FITS, EXT_SUB, EXT_VDIF,
EXT_FIL, EXT_HDR, EXT_MS); the hyperdrive solution-file naming
convention (SOLUTIONS_FITS_SUFFIX and friends); INDEX_JSON_FILENAME, the
calibration-fit index manifest filename; COMMAND_DADA_DISKDB, the
external binary name used to load a subfile into a PSRDADA ring buffer.

Shared daemon behaviour: LOG_FORMAT, the shared logging.Formatter format
string for the CLI daemons/scripts; HEALTH_THREAD_NAME, the
health-reporting thread name shared by the four CLI daemons;
DUMMY_CONFIG_VALUE, the "no real database configured" sentinel;
METAFITS_KEY_EXPOSURE, the FITS/metafits exposure-duration header key.

Calibration numerics: MAD_TO_STD_SCALE_FACTOR, the MAD-to-standard-
deviation conversion used by the outlier-rejection code; the di-calibrate
memory-estimate constants (JONES_F32_BYTES, JONES_F64_BYTES, F32_BYTES,
F64_BYTES); HYPERDRIVE_MEMORY_HEADROOM_FRACTION and
HYPERDRIVE_FALLBACK_WORKERS, used to size concurrent hyperdrive runs
across picket-fence bands against host RAM; the equivalent GPU-side
constants (NVIDIA_A40_VRAM_BYTES, HYPERDRIVE_GPU_RESIDENT_FIXED_BYTES,
HYPERDRIVE_MAX_CONCURRENT_GPU_WORKERS, HYPERDRIVE_GPU_LMN_BYTES,
HYPERDRIVE_GPU_GAUSSIAN_PARAMS_BYTES), used to additionally cap that same
sizing against the shared GPU's memory and measured compute-contention
ceiling; the REFTILE_* gates used by select_refant to choose a
calibration-quality-aware reference tile; and MWA_NUM_COARSE_CHANS, the
standard MWA coarse-channel count.
"""

# Only try and calibrate obs after 01-Jul-2013 0:00:00 AWST (1056643216)
MIN_OBS_ID = 1056643216
MIN_OBS_ID_MESSAGE = (
    "Unable to process, as this observation occurs prior to MWA 128T commissioning (01-Jul-2013 0:00:00 AWST)"
)

# The full filename with path
FILE_REPLACEMENT_TOKEN = "__FILE__"

# Full filename/path but with no extension
FILENOEXT_REPLACEMENT_TOKEN = "__FILENOEXT__"

MODE_WATCH_DIR_FOR_RENAME = "WATCH_DIR_FOR_RENAME"
MODE_WATCH_DIR_FOR_NEW = "WATCH_DIR_FOR_NEW"
MODE_WATCH_DIR_FOR_RENAME_OR_NEW = "WATCH_DIR_FOR_RENAME_OR_NEW"

# INI config section names. The three metadata-database sections (mro/remote/
# mwa metadata database) are deliberately not included here -- they are
# consolidated into a single [mwa database] section in a later cleanup phase.
SECTION_MWAX_MOVER = "mwax mover"
SECTION_CORRELATOR = "correlator"
SECTION_BEAMFORMER = "beamformer"
SECTION_CALVIN = "calvin"
SECTION_BIRLI = "birli"
SECTION_HYPERDRIVE = "hyperdrive"
SECTION_WSCLEAN = "wsclean"

# The hyperdrive sky models are in sections named [skymodel:<name>] (see calvin.sky_model). Each has these keys.
# The range is of the observation's centre coarse channel (both ends included, and each is optional).
SECTION_SKY_MODEL_PREFIX = "skymodel:"
SKY_MODEL_KEY_MIN_CHANNEL = "min_centre_channel"
SKY_MODEL_KEY_MAX_CHANNEL = "max_centre_channel"
SKY_MODEL_KEY_FILENAME = "source_list_filename"
SKY_MODEL_KEY_TYPE = "source_list_type"
SKY_MODEL_KEY_NUM_SOURCES = "num_sources"

# The values hyperdrive accepts for --source-list-type (from mwa_hyperdrive src/srclist/mod.rs:
# SourceListType, including its aliases). The aliases "skymodel" and "bbs" are the DP3 type.
SKY_MODEL_TYPES = ("hyperdrive", "fits", "rts", "woden", "ao", "dp3", "skymodel", "bbs")
SECTION_GIANT_SQUID = "giant squid"
SECTION_PLOTS_UPLOAD = "plots upload"
SECTION_DOWNLOADING = "downloading"
SECTION_PROCESSING = "processing"
SECTION_ARCHIVING = "archiving"

# The single consolidated metadata-database section. Previously three
# separate sections (mwa/mro/remote metadata database) all pointing at the
# same database -- see docs/CLEANUP.md 5.2.
SECTION_MWA_DATABASE = "mwa database"

# The two MWA webservice hosts, tried in order (MRO-local first, then
# public) by every caller that queries the metadata webservice. Identical
# in every deployment, so these are constants rather than config.
MWA_WEBSERVICE_HOSTS = ("http://mro.mwa128t.org", "https://ws.mwatelescope.org")
WS_DATA_FILES_RETRIES = 20
WS_DATA_FILES_RETRY_WAIT_SECS = 60

SECONDS_PER_MINUTE = 60
SECONDS_PER_HOUR = 3600

# Process exit code for any abnormal termination. The specific value carries
# no meaning to any caller; only zero vs non-zero is significant.
EXIT_FAILURE = 1

# Scale factor converting a median absolute deviation (MAD) to an equivalent
# standard deviation for a normal distribution (1 / Phi^-1(3/4)), used
# wherever a MAD-based robust threshold needs to be comparable to a
# mean+nstd*std threshold. See docs/CONSTANTS_CLEANUP.md 1.1.
MAD_TO_STD_SCALE_FACTOR = 1.4826

# Sigma multipliers defining a "good" channel in the calibration fits: the
# fraction of channels within this many (robust) standard deviations of the
# fitted line is the reported fit quality. Both are 2.0 today.
#
# PHASE_FIT_CLIP_SIGMA does double duty in fit_phase_line: it is the iterative
# sigma-clip threshold used *during* the fit (how aggressively outliers are
# rejected each pass), and because phase quality is the fraction of channels
# surviving that clip, it also defines phase quality. GAIN_QUALITY_SIGMA, by
# contrast, is a post-fit ratio only (fraction within N-sigma of the gain fit),
# with no effect on the fit itself -- hence two separate constants.
#
# NOTE: the MWA ASVO calibration-database pipeline (Sokolowski et al. 2020)
# defines its good-channel quality ratio at 5 sigma, not 2. These are the knobs
# to revisit if aligning Calvin's quality metric with that convention.
PHASE_FIT_CLIP_SIGMA = 2.0
GAIN_QUALITY_SIGMA = 2.0

# Standard number of MWA coarse channels.
MWA_NUM_COARSE_CHANS = 24

# Shared logging.Formatter format string for the CLI daemons/scripts. See
# docs/CONSTANTS_CLEANUP.md 1.2.
LOG_FORMAT = "%(asctime)s, %(levelname)s, %(name)s.%(funcName)s, %(message)s"

# MWA data file extensions, matched throughout the ingest/archive/beamformer
# pipeline. See docs/CONSTANTS_CLEANUP.md 1.3.
EXT_FITS = ".fits"
EXT_SUB = ".sub"
EXT_VDIF = ".vdif"
EXT_FIL = ".fil"
EXT_HDR = ".hdr"

# Hyperdrive solution-file naming convention, matched across the calvin
# pipeline (processing, upload staging, plot indexing). See
# docs/CONSTANTS_CLEANUP.md 1.4.
SOLUTIONS_FITS_SUFFIX = "solutions.fits"
SOLUTIONS_ORIGINAL_FITS_SUFFIX = "solutions.original.fits"
SOLUTIONS_FITS_GLOB = "*_solutions.fits"
SOLUTIONS_ORIGINAL_FITS_GLOB = "*_solutions.original.fits"

# The calibration-fit index manifest filename, written by
# calvin.plots.index.generate_plot_index_file and read/uploaded by several
# CLI scripts.
INDEX_JSON_FILENAME = "index.json"

# Thread name used for the health-reporting thread in all four CLI daemons.
HEALTH_THREAD_NAME = "health_thread"

# Sentinel config value meaning "no real database configured" -- checked
# wherever a daemon decides whether to actually connect/decode credentials.
DUMMY_CONFIG_VALUE = "dummy"

# Default Postgres port, used as the pre-config-read default for
# self.cfg_db_port in the two daemons that declare one.
DEFAULT_POSTGRES_PORT = 5432

# FITS/metafits header key for exposure duration, used when determining a
# beamformer observation's last expected subobs. See
# docs/CONSTANTS_CLEANUP.md 1.6.
METAFITS_KEY_EXPOSURE = "EXPOSURE"

# Config key names read identically by two or more of the four CLI daemons,
# with the key string typed out separately at each site. See
# docs/CONSTANTS_CLEANUP.md 1.7.
CONFIG_KEY_LOG_LEVEL = "log_level"
# [giant squid] api_timeout_seconds: the time limit, in seconds, for one MWA ASVO API
# request of the giant-squid library (controller and processor). Optional: the
# default is the library's DEFAULT_API_TIMEOUT.
CONFIG_KEY_GIANT_SQUID_API_TIMEOUT_SECONDS = "api_timeout_seconds"
CONFIG_KEY_HIGH_PRIORITY_CORRELATOR_PROJECTIDS = "high_priority_correlator_projectids"
CONFIG_KEY_HIGH_PRIORITY_VCS_PROJECTIDS = "high_priority_vcs_projectids"
CONFIG_KEY_ARCHIVE_COMMAND_TIMEOUT_SEC = "archive_command_timeout_sec"

# The dada_diskdb binary name, used to build the command line that loads a
# subfile into a PSRDADA ring buffer. See docs/CONSTANTS_CLEANUP.md 3.3 --
# previously an unused local constant in processors/subfile_incoming.py
# while fits/subfile.py independently hardcoded the same name.
COMMAND_DADA_DISKDB = "dada_diskdb"

# Bytes per Jones matrix element in di-calibrate's working arrays -- a
# Jones<f32> is 4 complex numbers at 4 bytes each (real+imag), Jones<f64>
# the same at 8 bytes each. Used by estimate_di_calibrate_peak_ram_bytes.
# See estimate_di_calibrate_peak_ram_bytes in calvin/hyperdrive.py.
JONES_F32_BYTES = 32
JONES_F64_BYTES = 64
F32_BYTES = 4
F64_BYTES = 8

# CASA measurement set extension. A measurement set is a directory, not a
# file. Produced by Birli (one per contiguous coarse channel band) and
# consumed by hyperdrive and WSClean.
EXT_MS = ".ms"

# Slurm walltime of a Calvin job, used when the controller config does not set
# [calvin] realtime_wall_time_secs / mwa_asvo_wall_time_secs. MWA ASVO jobs
# also download the data (up to 8 hours), so they get longer. Both include time
# for imaging.
DEFAULT_REALTIME_WALL_TIME_SECS = 6 * SECONDS_PER_HOUR
DEFAULT_MWA_ASVO_WALL_TIME_SECS = 12 * SECONDS_PER_HOUR

# Slurm sends SIGUSR1 to a Calvin job this many seconds before its walltime
# (sbatch --signal=USR1@N), so the job can stop cleanly. A walltime must be
# longer than this.
SLURM_USR1_WARNING_SECS = 360

# Suffix of a calibrated measurement set written by hyperdrive solutions-apply
# (e.g. 1234567890_ch75-76.ms -> 1234567890_ch75-76_cal.ms). It still ends in
# EXT_MS, so "*.ms" globs match it too.
CALIBRATED_MS_SUFFIX = "_cal" + EXT_MS

# Readme written per band by solutions-apply (prefixed with the band stem).
SOLUTIONS_APPLY_README_SUFFIX = "_solutions_apply_readme.txt"

# Suffix added to the observation ID to make the WSClean output prefix
# (-name <job_output_path>/<obs_id>_wsclean), so outputs are
# <obs_id>_wsclean-image.fits etc.
WSCLEAN_NAME_SUFFIX = "_wsclean"

# All WSClean FITS outputs, as named by WSCLEAN_NAME_SUFFIX
# (<obs_id>_wsclean-image.fits, <obs_id>_wsclean-MFS-image.fits, ...).
WSCLEAN_FITS_GLOB = "*" + WSCLEAN_NAME_SUFFIX + "-*.fits"

# With -channels-out 2 or more, WSClean writes one set of FITS files per output channel
# (<obs_id>_wsclean-0000-image.fits ... -0003-) as well as the multi-frequency synthesis (MFS) set
# (<obs_id>_wsclean-MFS-image.fits ...). Only the MFS files are kept and published, so the per-channel
# files are removed after WSClean runs. These two globs are appended to the "<obs_id>_wsclean" prefix.
WSCLEAN_CHANNEL_FITS_GLOB = "-[0-9][0-9][0-9][0-9]-*.fits"
WSCLEAN_MFS_FITS_GLOB = "-MFS-*.fits"

# WSClean options that calvin always uses (see calvin.wsclean.WSCleanArgs).
# The gridder is the w-gridder, and the images are the instrumental polarisations XX and YY
# (not Stokes I). WSClean puts the polarisation in each output name, e.g.
# <obs_id>_wsclean-MFS-XX-image.fits.
WSCLEAN_GRIDDER = "wgridder"
WSCLEAN_POLARIZATIONS = "xx,yy"

# The polarisations of the WSClean images, as they appear (upper case) in the output file names.
# The order is the order of the panels in the preview PNG.
WSCLEAN_POLARIZATION_NAMES = ("XX", "YY")

# The image size and pixel scale are worked out for each observation from the array
# configuration and the centre frequency (see calvin.wsclean.array_image_settings()).
# An observation with at least this many tiles is always "extended".
WSCLEAN_EXTENDED_MIN_TILES = 184

# Otherwise it is "compact" if its longest baseline is no more than the configured
# [wsclean] compact_array_baseline_max_length, and "extended" if it is longer.
# The pixel scale is the base scale (in degrees) divided by the centre coarse channel number.
# The image sizes in pixels are the required [wsclean] config keys compact_image_size and
# extended_image_size. The values here are the defaults for a caller that does not give them
# (array_image_settings()), and are the values in the cfg files.
#
# The base scales (in degrees) are one half of the first values (1.2 and 0.6): the images are
# zoomed in by 2x. The image sizes in pixels are unchanged, so the field of view is one half as
# wide as at first (about 4.2 degrees at centre channel 145 with the default sizes).
WSCLEAN_COMPACT_BASE_SCALE = 0.6
WSCLEAN_COMPACT_IMAGE_SIZE = 1024
WSCLEAN_EXTENDED_BASE_SCALE = 0.3
WSCLEAN_EXTENDED_IMAGE_SIZE = 2048

# The -scale value given to WSClean is in arcseconds, with a unit (e.g. "10.827asec"), and has this
# number of decimal places.
WSCLEAN_SCALE_UNIT = "asec"
WSCLEAN_SCALE_DECIMALS = 3
ARCSEC_PER_DEGREE = 3600

# Width in Hz of an MWA coarse channel. The coarse channel (receiver channel) number is the
# centre frequency divided by this.
MWA_COARSE_CHANNEL_WIDTH_HZ = 1_280_000

# WSClean is not run with a memory limit (-abs-mem) below this many GiB. The limit is
# the configured maximum minus the RAM that the measurement sets use in the RAM-backed
# temp working path, so a very large observation can leave nothing for WSClean.
WSCLEAN_MIN_ABS_MEM_GIB = 1

# The WSClean images that the preview PNG is made from: for each polarisation in
# WSCLEAN_POLARIZATION_NAMES, the multi-frequency synthesis (MFS) image if WSClean made several output
# channels, otherwise the single image. The names are
# <obs_id>_wsclean-MFS-<POL>-image.fits and <obs_id>_wsclean-<POL>-image.fits. The preview is one PNG
# with the polarisations side by side. Its name is the same as it was when the image was Stokes I, so that
# the production system (which looks for <obs_id>_wsclean-MFS-image.png) still finds it:
# <obs_id>_wsclean-MFS-image.png, or <obs_id>_wsclean-image.png if the images are not the MFS ones.
WSCLEAN_MFS_NAME_PART = "-MFS"
WSCLEAN_IMAGE_FILE_SUFFIX = "-image.fits"
WSCLEAN_PREVIEW_PNG_SUFFIX = "-image.png"
WSCLEAN_PNG_GLOB = "*" + WSCLEAN_NAME_SUFFIX + "-*.png"

# WSClean outputs that are removed after the run. Only the restored images and the residual images
# are kept and published, for both polarisations. (The per-channel files are removed too: see
# WSCLEAN_CHANNEL_FITS_GLOB.)
WSCLEAN_DROPPED_OUTPUT_SUFFIXES = ("-dirty.fits", "-psf.fits", "-model.fits")

# Readme written by calvin.wsclean.run_wsclean (prefixed with the obs ID).
WSCLEAN_README_SUFFIX = "_wsclean_readme.txt"

# The WSClean image outputs have their own published directory,
# <plot_upload_path>/<fit_id>_images. The controller uploads it to the same
# S3 path as <fit_id>, once <fit_id> itself has been uploaded.
IMAGES_DIR_SUFFIX = "_images"

# Birli's measurement set output goes in the (RAM-backed) temp working path
# only if the working space needed is below this many GB; otherwise it goes in
# the job output path.
WORKING_PATH_MAX_GB = 500

# When imaging is enabled the working path must hold the calibrated MS and
# WSClean's own reordered copy of it, so it needs this many times the
# estimated Birli measurement set size.
WORKING_SPACE_FACTOR_IMAGING = 2

# Fraction of live-probed available memory reserved as headroom when
# sizing concurrent hyperdrive runs -- leaves room for the parent process
# and anything else sharing the allocation. Tune here if picket-fence
# runs are still getting OOM-killed or are leaving memory idle. See
# See _max_hyperdrive_workers in calvin/hyperdrive.py.
HYPERDRIVE_MEMORY_HEADROOM_FRACTION = 0.15

# Fallback worker count when available memory can't be determined at all.
# Deliberately 1 (fully serial) -- unlike the plotting pool's fallback of
# 4 (see calvin.plots.gains._PAGE_RENDER_FALLBACK_WORKERS), a failed
# hyperdrive run is a failed calibration, not just a slow plot, so
# guessing low here costs more to get wrong.
HYPERDRIVE_FALLBACK_WORKERS = 1

# NVIDIA A40 GPU memory -- Calvin's hardware, confirmed via NVIDIA's own
# product spec (48 GB GDDR6 with ECC). Used by _max_hyperdrive_workers to
# cap concurrent hyperdrive runs against the single GPU all pickets within
# one SLURM job share (see calvin/slurm.py's --gpus-per-task=1).
NVIDIA_A40_VRAM_BYTES = 48 * 1024**3

# Empirically measured (nvidia-smi) on Calvin hardware, for a cuda-only
# (double precision, no gpu-single) hyperdrive build: CUDA context overhead
# (~271 MiB) plus mwa_hyperbeam's FEE beam-coefficient upload (~2634 MiB).
# Measured flat across 1 vs 24 coarse channels and at --num-sources 200, so
# treated as a fixed constant rather than a function of band width or sky
# model size. See estimate_di_calibrate_peak_gpu_bytes in
# calvin/hyperdrive.py.
HYPERDRIVE_GPU_RESIDENT_FIXED_BYTES = 2905 * 1024**2

# Fixed ceiling on concurrent GPU-bound hyperdrive workers, independent of
# whatever the GPU-memory cap alone would allow. Empirically measured on
# Calvin hardware: one hyperdrive process already saturates the shared
# GPU's compute, so additional concurrent workers add queueing overhead
# rather than real parallelism. Batch throughput was still improving at 6
# concurrent workers (the highest tested), but sustained CPU saturation
# grew from ~2 minutes at 4 workers to ~3 minutes at 6 -- capped here to
# keep some CPU headroom rather than chase the last bit of throughput. See
# _max_hyperdrive_workers in calvin/hyperdrive.py.
HYPERDRIVE_MAX_CONCURRENT_GPU_WORKERS = 6

# Per-component GPU byte costs for power-law sky-model components, double
# precision -- see the bindgen-generated size_of assertions for
# LmnRime/GaussianParams in mwa_hyperdrive: src/gpu/types_double.rs. Used
# by estimate_di_calibrate_peak_gpu_bytes.
HYPERDRIVE_GPU_LMN_BYTES = 24  # 3 x f64
HYPERDRIVE_GPU_GAUSSIAN_PARAMS_BYTES = 24  # 3 x f64

# hyperdrive DI-calibrate convergence "precision" (RESULTS HDU /
# CalibrationResult.max_precision: the largest change in any antenna's Jones
# solution on the final iteration; smaller == better converged). This equals
# hyperdrive's default min_threshold, so it serves two roles in
# HyperfitsSolutionGroup.weights: chanblocks worse than this are dropped, and
# it is the e-folding scale for the exp(-precision/scale) fit-weighting, so a
# chanblock right at the threshold keeps weight ~1/e instead of zero.
HYPERDRIVE_CONVERGENCE_PRECISION_MAX = 1e-4

# Reference-tile selection gates (calvin/hyperfits_solution_group.py
# select_refant). A tile below phase/gain fit quality, or whose phase-fit
# residual scatter exceeds the max, in EITHER polarisation, fails that gate
# -- see docs/REF_TILE_SELECTION.md.
REFTILE_PHASE_QUALITY_MIN = 0.8
# Max phase-fit residual std (radians, unweighted) to pass the phase-scatter
# gate. ~0.15 rad (~8.6 deg) is roughly 2-3x the scatter of a clean tile
# (~0.05-0.07 rad), so it passes good tiles while rejecting scattered fits.
REFTILE_PHASE_SIGMA_RESID_MAX = 0.15
REFTILE_GAIN_QUALITY_MIN = 0.8
REFTILE_DIPOLE_GAINS_EXPECTED = 32  # Total dipole gains per tile (16 X + 16 Y)
REFTILE_DIPOLE_GOOD_MIN = 32  # Min good dipoles (== 1.0) to pass the dipole gate
REFTILE_NAN_CHANNEL_FRACTION_MAX = 0.30  # Max NaN channel fraction to pass the channel gate
REFTILE_REPORT_TILES_TO_DISPLAY = 999  # Max number of tiles to display in the ref_tile selection report in stats.txt
# Reason given when the flagging pipeline flags every tile, so no replacement reference tile can be selected.
# This is stored in the database as the calibration request's error message.
NO_UNFLAGGED_TILES_REMAINING_MSG = (
    "No unflagged tiles remaining after the flagging pipeline -- cannot re-select a reference tile."
)
