# Changelog

# 2.3.0 3-Dec-2026

* Calvin (issue #57): `mwax_calvin_controller` and `mwax_calvin_processor` use the giant-squid Python library (`mwa-giant-squid` 3.0.x) for MWA ASVO, not the `giant-squid` binary. The result of each request comes from the library's typed exceptions and the server's error codes, not from the output of the binary. The binary is no longer needed. The API key is still read from the `MWA_ASVO_API_KEY` environment variable. `mwax_calvin_controller` quits at start-up if it is not set.
* Calvin: MWA ASVO errors with the codes `DB_CONNECTION_FAILED`, `DB_QUERY_FAILED` or `INTERNAL_ERROR`, a request with no reply, and a non-MWA ASVO reply with HTTP 429 or 5xx are transient. The controller tries a list or submit request 4 times (waits of 10, 20 and 40 s). If it still fails, the calibration request is not failed: the next loop tries it again. Before this change, any error with an error code failed the request. `OUTAGE_IN_PROGRESS` and `EXT_SERVICE_UNAVAILABLE` are an outage, as before.
* Calvin: if MWA ASVO already has the same download job (`JOB_ALREADY_SUBMITTED`), the controller uses that job. If that job cannot be used (it is in error, cancelled, or its download links have expired), the controller submits the job again with `allow_resubmit`. A tracked job that is completed but whose download links have expired fails its calibration request. Before this change, such a job stayed tracked.
* Calvin: the processor download keeps the tar file, retries a failing transfer and resumes a partial file (in the library). An expired or missing MWA ASVO job is not retried, as before.
* **Config change (controller):** in `[giant squid]`, `giant_squid_binary_path`, `giant_squid_list_timeout_seconds` and `giant_squid_submitvis_timeout_seconds` are no longer used. The new optional key `api_timeout_seconds` (default 60) is the time limit for one MWA ASVO API request.
* **Config change (processor):** in `[giant squid]`, `giant_squid_binary_path` is no longer used. The new optional key `api_timeout_seconds` (default 60) is the time limit for one MWA ASVO API request. In a download it is the longest wait for the next data. In `[downloading]`, the new optional key `mwaasvo_download_retry_seconds` (default 900) is how long the library retries a failing download. `mwax_calvin_processor` no longer uses `mwaasvo_download_obs_timeout`, but keep it: `mwax_dl_conv_cal_image` still needs it.

# 2.2.0 24-Nov-2026

* mwax: VDIF header fixes (issue #55): `RA` and `DEC` are now `RAJ` and `DECJ`, written in sexagesimal (`hh:mm:ss.ss` and `dd:mm:ss.ss`). `TSAMP` is now in microseconds (e.g. `0.7812500`), not seconds. Also updated the MWAX VDIF headers to include the beamformer version.
* watcher: Recursive watching feature removed, as nothing uses it.
* mwax: **Config change:** add `bf_binary_path` (full path of the `mwax_beamformer` binary) to the `[beamformer]` section of the `mwax_subfile_distributor` config. It is required. If the file does not exist, `mwax_subfile_distributor` logs an error and quits at start-up, so a typo cannot silently give a beamformer version of `Unknown`.
* vdif_cat: New option `-b`/`--beamformer-binary-path`. Without it, the beamformer version in the VDIF header is `Unknown`. With a path that does not exist, `vdif_cat` exits with an error.

# 2.1.5 13-Nov-2026

* Calvin: WSClean images are zoomed in only 2x.

# 2.1.4 7-Nov-2026

* Calvin: WSClean images are zoomed in 3x (the base pixel scales are one third of the first values, the image sizes are the same). The `-scale` value is now given in arcseconds with a unit, e.g. `10.827asec`, not in degrees.

# 2.1.3 5-Nov-2026

* Calvin: WSClean now makes XX and YY images (`-pol xx,yy`, cleaned independently) instead of Stokes I. Only the restored and residual images are kept (the dirty, PSF and model images are removed).
* Calvin: the PNG preview is now one PNG with XX and YY side by side, with one colour scale based on the noise, so that calibration errors are easier to see. The file name is unchanged (`<obs_id>_wsclean-MFS-image.png`). It has the peak, noise and dynamic range of each image.
* Calvin: the hyperdrive sky model is now chosen from the observation's centre coarse channel. The config has one `[skymodel:<name>]` section per model with its file, its type (`fits`, `rts`, ...), an optional `num_sources` and a range of centre channels. The ranges must cover every channel with no gap or overlap (checked at start-up, as is every file). **Config change:** `[hyperdrive] source_list_filename` and `source_list_type` are replaced by these sections and are an error if still present. See `docs/CALVIN.md` "Sky models".
* New command `mwax_wsclean_preview` to remake the PNG from WSClean FITS files, with the colour scale as options.

# 2.1.2 26-Oct-2026

* Calvin: Don't try and process obs prior to 01-Jul-2013 0:00:00 UTC+8 (GPS: 1056643216).

# 2.1.1 26-Oct-2026

* Calvin: No longer upload the per channel fits images. Only the MFS (Multi-Freqency Synthesis) / combined images.

# 2.1.0 26-Oct-2026

* Calvin: Added imaging to calvin_processor.
* Calvin: When the flagging pipeline leaves no unflagged tiles (so no replacement reference tile can be selected), this is now a normal failed-calibration end state, not an unhandled error. `process_solutions` and `mwax_dl_conv_cal_image` no longer log a traceback or write `readme_error.txt`. The MWAX files are released (realtime), and the job fails with the simple message "No unflagged tiles remaining after the flagging pipeline -- cannot re-select a reference tile.". Added `NoUnflaggedTilesError`.
* Calvin: Fix: When no unflagged tiles, mwax files will still be released (plus error is less verbose)
* Calvin: Fix: The URL for the AWS metadata web service is now https
* Calvin: Fix: Increased the timeout period and retries when calling the WS that gets metadata for a new obs- especially important when MRO WS is down, as there can be a delay in the streaming replication to the AWS WS, which causes premature failures
* Calvin: Imaging now keeps and uploads only the `<obs_id>_wsclean-MFS-*.fits` images. The per-channel `<obs_id>_wsclean-000N-*.fits` files are removed after WSClean runs (only if MFS files exist).

# 2.0.8 22-Sep-2026

* Replaced time.sleep() with a custom function in core/timing.py that allows interruption and also decreases sleep time when running under pytest.
* net.webservice.py now fails for non-transient webservice errors and retries on transient ones.

# 2.0.7 22-Sep-2026

* Calvin:
  * Fixed many out of docstrings and descriptions in CALVIN.md.
  * Fixed confusion with rx_type, rec_type, flavour, falvor usage. `rx_type` is now the receiver type (SHAO,RRI,NI,CIRA,etc) and `flavour` refers to the cable flavour. This brings it inline with other MWA terminology.
  * Refactored calibration fitting: merged the near-identical phase/gain fit paths into shared _process_fits/_fit_one helpers, added a ScoredTile NamedTuple for ref-tile ranking, and unified whole-Jones NaN-flagging via a NAN_JONES constant and _flag_channels helper.
  * Minor fix when calculating elapsed seconds when waiting on release_cal_obs web service call.
  * Also added a small wait between retries in release_mwax_files().

# 2.0.6 21-Sep-2026

* Calvin:
  * Change reftile good dipole gate to be 32/32 instead of 30/32.
  * Reference-tile selection now gates on phase-fit sigma_resid (≤0.15 rad) instead of the mis-scaled chi2dof range, which rejected every good tile. Phase and gain fits now downweight poorly-converged chanblocks, using an absolute exp(−precision/threshold) weight (no per-observation min-max). Fixed a sigma-clip weight-slicing bug and stale ref-tile tests/docs.
  * New constants- REFTILE_REPORT_TILES_TO_DISPLAY and PHASE_FIT_CLIP_SIGMA = 2.0 and GAIN_QUALITY_SIGMA = 2.0 instead of hardcoded values.
  * _bootstrap_refant now picks the reference-scaffold tile by fewest dead dipoles, then fewest NaN channels, then lowest ID (reusing the gate's metrics), instead of lowest unflagged ID — avoiding an ineligible or degenerate self-reference bootstrap.
  * Fixed so the final refant will never be the boostrap ant, otherwise it will win for all the metrics which are relative to the ref ant!

# 2.0.5 18-Sep-2026

* Enhancement: `select_refant()` now considers NaN channel completeness when choosing the reference tile. Counts per-tile NaN chanblocks across all solution files (from hyperdrive's own solve failures — before any Calvin flagging). Tiles with more than 30% NaN channels fail the new channel gate; among tiles with equal gate failures, fewer NaN channels ranks higher. Non-oversampled calibrators typically have ~12.5% NaN from edge flagging, so the 30% threshold accommodates the normal baseline. New constant: `REFTILE_NAN_CHANNEL_FRACTION_MAX`. Sort tuple is now `(gate_failures, n_dead_dipoles, n_nan_channels, length_deviation, tile_id)`.
* Updated `docs/CALVIN.md` with NaN channel completeness gate documentation.

# 2.0.4 18-Sep-2026

* Fixed ty lints, added ty to the precommit hooks.

# 2.0.3 18-Sep-2026

* Enhancement: `select_refant()` now considers dipole health when choosing the reference tile. Reads the optional `DipoleGains` column from the hyperdrive solution FITS TILES HDU (32 values per tile: 16 X + 16 Y dipoles, typically 0.0 or 1.0). Tiles with fewer than 30 good dipoles fail the new dipole gate; among tiles with equal gate failures, fewer dead dipoles ranks higher. When the column is absent (older solution files), behaviour is unchanged. New constants: `REFTILE_DIPOLE_GAINS_EXPECTED`, `REFTILE_DIPOLE_GOOD_MIN`. New reader: `calibration.solutions.read_dipole_gains()`, `HyperfitsSolution.dipole_gains`, `HyperfitsSolutionGroup.dipole_gains`.
* Enhancement: Reference tile selection diagnostics. `select_refant()` now generates a detailed human-readable ranking report showing each candidate tile's gate pass/fail status, dipole health, length deviation, and rank. Written as the first section of `{obs_id}_stats.txt` and logged at INFO level (visible in SLURM job logs). New module: `calvin/refant_report.py`.
* Enhancement: "Before" hyperdrive plots (`solutions-plot`) now run after `run_flagging_pipeline()` instead of before it, so that both "before" and "after" plots use the same final reference tile. Previously, if the flagging pipeline re-selected the refant (e.g. after invalidating a diverged tile), the before and after plots would use different reference tiles, making visual comparison misleading. The on-disk files are still pristine at that point (only in-memory Jones matrices are modified until `commit()`).
* Update `CALVIN.md` and moved it to `docs/CALVIN.md`: comprehensive documentation of the Calvin calibration pipeline, including the full reference tile selection algorithm, all flagging stages, and output file descriptions.

# 2.0.2 16-Sep-2026

* Bug fix: Calvin flagging pipeline now re-selects the reference tile when the original is invalidated mid-pipeline (e.g. a diverged tile NaN'd by `flag_gain_max_cutoff` then promoted by `flag_mostly_bad_tiles`). Previously, `detect_phase_outliers` would reference-normalise every tile against the now-all-NaN refant, producing empty phase fits and a blank phase plot. `_find_ref_tile_idx` also now checks `tile_flag_reasons` as a safety net. Observed on obsid 1473544320 where `select_refant` picked Tile088 (diverged gx ~800–15k).
* Bumped CI to use python 3.14.

# 2.0.1 15-Sep-2026

* Bump Python to 3.14.
* Fixed lots of minor ruff check errors.
* Bug fix: Hyperdrive runs now capped at 6 after extensive real world testing on calvin hardware. But in case we change hardware we also check available GPU RAM now too.

# 2.0.0 14-Sep-2026

## Breaking Configuration changes
### 0. Bump Python to 3.13

### 1. Database section consolidation

* All four daemons' production configs need their database section(s) replaced with a single `[mwa database]` section, keys `host`, `db`, `user`, `pass`, `port`:

| Daemon | Old section(s) to remove |
|---|---|
| `mwax_subfile_distributor` | `mwa metadata database` |
| `mwacache_archive_processor` | `mro metadata database` **and** `remote metadata database` (both collapse into one) |
| `mwax_calvin_controller` | `mro metadata database` |
| `mwax_calvin_processor` | `mro metadata database` |

### 2. New key: `do_not_archive_projectids` (Phase 4.3)

* Add to `[correlator]` in the `mwax_subfile_distributor` production config(s): `do_not_archive_projectids=C123`

### 3. New optional keys: `https_proxy` / `no_proxy` (Phase 4.5)

* Add to `[downloading]` in the `mwax_calvin_processor` production config, if you want them configurable rather than hardcoded:
```text
https_proxy=http://localhost:3128
no_proxy=asvo.mwatelescope.org
```

## Phase 0 — Prerequisites

- Added `__init__.py` to all 14 subpackages (previously implicit namespace packages); no re-exports added, so no new import paths.
- Added a `[build-system]` table using `uv_build`, pinned to the installed uv version.
- Declared `numpy` explicitly in `[project].dependencies` — it was already used in 11 modules but only arrived transitively.
- Recorded baseline test suite numbers in the commit message before further changes.

## Phase 1 — Bug fixes

- Fixed `tile.name` returning a pandas index label instead of the tile name column in two hyperdrive fit-skip warnings (log-only impact).
- Unified four different spellings of the "is this a dummy DB config" check to a single `db != "dummy"` predicate; fixed a comment that contradicted the code it sat above.
- Removed the dead `plot_res` parameter from `plot_phase_residual`, which was accepted but never read.
- Fixed inaccurate docstrings/comments (three sites) and typos (7 files, plus 8 `.cfg` comments).
- Fixed a log line in the archiver's pytest branch reporting a pinned elapsed time next to a throughput computed from the real elapsed time.

## Phase 2 — Dead code removal

- Removed unused `iterative_poly_clip` (87 lines, zero callers); rewrote the still-used `iterative_poly_clip_batch`'s docstring to stand on its own rather than reference the deleted function.
- Removed the never-implemented `fit_iono` parameter and related commented-out code from `fit_phase_line`.
- Replaced a hand-rolled `textwrap.fill()` reimplementation with the stdlib version (minor wrap-point shift in one debug-plot annotation).
- Removed 11 vestigial `# pylint: disable` pragmas (project lints with ruff, not pylint).
- Converted stray mypy-style `# type: ignore` pragmas to `ty`-style, or deleted where `ty` didn't flag the line.

## Phase 3 — Naming

- Standardized three ASVO spellings (`mwax_asvo`/`mwaasvo`/`mwa_asvo`) on `mwa_asvo` for attributes; config keys and class names left untouched.
- Consolidated five different names for the high-priority project list parameters into `high_priority_correlator_projects`/`high_priority_vcs_projects` (~60 sites).
- Standardized `watch_path(s)_exts` spelling across `queues/` and `processors/`.
- Dropped a meaningless `p` prefix from `MWAXPriorityWatchQueueWorker`'s attributes.
- Renamed six misleadingly-named functions (e.g. `get_metafits_values` → `get_calibrator_info`, `run_command_ext` → `run_command`).
- Renamed four `update_calsolution_request_*` DB functions to `update_calibration_request_*`, matching the actual table name.
- Renamed `hyperdrive_plots.py` → `hyperdrive.py` and shortened its two public functions accordingly.
- Replaced Greek-letter (`ν`) identifiers in `calibration/fitting.py` with ASCII names; left non-ASCII math notation in docstrings/comments alone.

## Phase 4 — Constants and configuration

- Added `SECTION_*` constants for 115 hard-coded INI section-name literals (values unchanged; database sections deferred to 5.2).
- Replaced `get_priority`'s nine magic integers with an `ArchivePriority` `IntEnum`; changed one unused fallback value from 99 → 100.
- Moved the hard-coded `C123` do-not-archive project check into config (`do_not_archive_projectids`), defaulting to `C123` for compatibility.
- Extracted duplicated MWA webservice URLs into a shared `MWA_WEBSERVICE_HOSTS` constant.
- Moved a hard-coded HTTPS proxy/no-proxy pair into two new optional config keys, defaulting to the old values.
- Fixed an imprecise GiB conversion constant (`/1.07374` → exact `*10**9/2**30`).
- Changed `get_gbps()` to take `elapsed_seconds` directly instead of computing it internally from `time.time()`, making it clock-agnostic.
- Replaced scattered numeric literals (`3600`, `60`, `200`, `1000.0`) with named constants where they genuinely represented seconds/HTTP-status/byte conversions.
- Introduced a single `EXIT_FAILURE = 1` constant, replacing all non-zero `sys.exit()` codes (`-1` now exits `1` instead of `255` at the shell).

## Phase 5 — `cfg_` prefix rollout and database consolidation

- Rolled out the `self.cfg_<section>_<key>` naming convention across all four CLI daemons (previously only one daemon followed it); one deliberate exception kept unprefixed (`health_multicast_interface_ip`, since it's derived, not read from config).
- Consolidated three near-identical database config sections (`mro`/`remote`/`mwa metadata database`) into one `[mwa database]` section with one handler; merged `mwacache_archive_processor`'s separate read/write DB handlers into a single handler.

## Phase 6 — Shared daemon base class

- Added `MWAXDaemon` abstract base class at `processors/daemon.py`, unifying lifecycle logic across the four CLI daemons (mwacache, calvin controller, calvin processor, subfile distributor).
- Unified `request_fatal_shutdown` into the base (previously duplicated in two daemons, byte-for-byte identical logic).
- Unified `signal_handler` for three of four daemons; `MWAXCalvinProcessor` overrides it for its SIGUSR1/Slurm-specific handling. Added a `shutdown_log_detail()` hook to preserve the subfile distributor's worker-count detail in shutdown logs.
- Merged `health_handler`/`health_loop` into a single `health_loop` method with a `before_health_send()` hook; standardized on `self.sleep(1)` and `logger.exception`; fixed a stale log-message prefix.
- Unified `sleep` with a `during_sleep_interval()` hook (used by the controller to refresh its Slurm queue size); gives two daemons an interruptible sleep they lacked (immaterial at 1s).
- Unified `get_status()`: five common keys plus `cmdline` built in the base, merged with each daemon's `get_extra_status()`; `workers` key included only when present. `cmdline` added to the controller/processor health payloads as a documented, intentional payload change.
- Unified `initialise_from_command_line` for three of four daemons; `MWAXCalvinProcessor` keeps its own override for its argument validation.
- Left `stop` and `start` abstract — implementations too divergent to unify safely.
- Placed the base class in `processors/` (layer 4) rather than `core/` (layer 1); verified against the architecture layering tests with no changes to `LAYERS` needed.
- Migrated all four daemons to inherit from `MWAXDaemon` one at a time, diffing health JSON output after each migration to confirm no unintended payload changes.

## Phase 7 — Docstrings, conventions and long functions

- Converted four `db/calibration.py` functions from non-standard `Parameters:` docstrings to Google-style `Args:`/`Raises:`, documenting previously-undocumented parameters.
- Documented an exemption for trivial one-line properties from requiring `Returns:` blocks; added missing return annotations/`Returns:` docs elsewhere, including six undocumented HTTP endpoint methods in `mwax_subfile_distributor.py`.
- Moved outdated "restructure archaeology" (references to files/phases that no longer exist) out of module docstrings into `docs/RESTRUCTURE.md`, while keeping the underlying design rationale in place.
- Brought `priority_watcher.py`/`priority_queue_worker.py` docstrings up to their non-priority siblings' level of detail; renamed `MWAXWatchQueueWorker.scan_completed()` → `all_scans_completed()` (leaving the unrelated `Watcher.scan_completed` attribute untouched); standardized log-prefix punctuation.
- Decomposed `_render_combined_gains_figure` (415 lines) by extracting a `_draw_tile_panel` helper; verified byte-identical PNG output before/after. Densest numerical functions (`fit_phase_line`, `process_solutions`) left untouched per plan.
- Added shared config-reading helpers: health-config reading folded into `MWAXDaemon`; added an `MWAXDBHandler.from_config()` classmethod for reading the consolidated `[mwa database]` section.
- Retry-strategy (`tenacity` vs hand-rolled loops) and clock consistency (`time.time()` vs `time.monotonic()`) audits noted as optional/lowest-priority — largely deferred beyond what Phase 4.8 already fixed.

## Parallelise Hyperdrive

* `calvin/hyperdrive.py` (1729 lines, three separate concerns) split into three files: `hyperfits_solution.py` (`HyperfitsSolution`), `hyperfits_solution_group.py` (`HyperfitsSolutionGroup` and everything only it used), and `hyperdrive.py` (just `run_hyperdrive`/`write_hyperdrive_stats`/`get_convergence_summary`). No logic change; all external imports and the test tree updated to match.
* Hyperdrive di-calibrate runs across a picket-fence observation's contiguous bands are now run **concurrently** instead of serially, bounded by available memory. Each picket's peak RAM is estimated from its own uvfits header and the observation's metafits (`estimate_di_calibrate_peak_ram_bytes`, `_uvfits_num_coarse_chans`), and the worker count (`_max_hyperdrive_workers`) is capped so the worst-case picket always fits within live-probed available memory (`available_memory_bytes()`, 15% headroom). Falls back to serial if a picket's memory usage can't be estimated (e.g. malformed uvfits header) rather than raising.
* **Behaviour change:** every picket now runs regardless of another picket's failure. Previously the first failure stopped all later pickets from running at all; now only the aggregate result determines whether the observation's files get moved to the error directory. If more than one picket fails, `readme_error.txt` still describes only the first (by input order) — a warning is logged pointing at the per-picket log lines for the rest.
* Fixed a pre-existing `ty` type-checker finding in `calvin/plots/gains.py`'s `fill_between()` call (numpy bool array vs. the stub's `Sequence[bool]`) — no rendering change.
* New constants: `EXT_UVFITS`, `JONES_F32_BYTES`/`JONES_F64_BYTES`/`F32_BYTES` (memory-estimate constants), `HYPERDRIVE_MEMORY_HEADROOM_FRACTION`, `HYPERDRIVE_FALLBACK_WORKERS`.

## Reference-tile selection

* Replaced `HyperfitsSolutionGroup.refant` (picked the lowest-ID unflagged tile, with no calibration-quality signal at all) with `select_refant(phase_fit_niter)`, a two-stage bootstrap-then-rank selection. Stage 1 runs a throwaway, read-only phase/gain-fit pass — using a cheap structural bootstrap tile (the old lowest-ID logic, kept as private `_bootstrap_refant()`) purely to gather per-tile ranking data, never mutating the in-memory solutions. Stage 2 scores every unflagged tile by how many quality gates it fails (phase-fit quality ≥ 0.8, phase-fit chi2dof in `[0.2, 3.0]`, gain-fit quality ≥ 0.8 — each checked on the worse of XX/YY, so a tile is only as trustworthy as its worse polarisation) and, among tiles with equal failure counts, by how far its fitted phase-slope length deviates from the *population median* length rather than from zero — median-relative deviation is invariant to which tile the bootstrap stage happened to use as its reference, unlike the raw fitted value, which trivially reads 0 for whichever tile was used to compute it. Tile ID breaks any remaining tie, for a deterministic result. Degrades gracefully when no tile passes every gate: the tile failing fewest still wins, with no separate "nothing qualified" case needed. New constants: `REFTILE_PHASE_QUALITY_MIN`, `REFTILE_PHASE_CHI2DOF_MIN`/`MAX`, `REFTILE_GAIN_QUALITY_MIN`. New `df_columns` entries: `COL_LENGTH`, `COL_QUALITY` (promoted from raw string literals once `select_refant` became a second consumer). Full design/rationale in `docs/REF_TILE_SELECTION.md`.
* `calvin/plots/hyperdrive.py`'s `generate_plots`/`generate_plots_for_files` gain a `ref_tile: int | None = None` parameter, passed through as `--ref-tile {ref_tile}` on hyperdrive's own `solutions-plot` command line when given, so hyperdrive's before/after amp/phase plots use the same reference tile as calvin's internal calculations rather than hyperdrive's own default. `None` (the default) omits the flag, so existing callers are unaffected. The value is the 0-based antenna index (`mwalib.Antenna.ant`), not the tile name — hyperdrive's `--ref-tile` flag takes an antenna index, not a name. To make this available, `calibration/models.Tile` gains an `ant: int` field (replacing the former commented-out `# index: int`), populated from `Antenna.ant` in `Metafits.tiles`. `calvin/pipeline.py` and `cli/cal_utils.py` now pass `select_refant()`'s chosen tile's `ant` value through to both the "before" and "after" plot calls — no reordering was needed beyond what the ref-tile-selection change above already required, since the reference tile was already selected before the "before" plots ran (needed there for `run_flagging_pipeline` regardless). Fixes two pre-existing bugs in the original wiring: the flag name was `--reftile` (hyperdrive's actual flag is `--ref-tile`), and the value passed was the tile name string rather than the antenna index.
* For Calvin plots that use a ref-tile, the ref tile selected is clearly annotated on the plot's subtitle.

## mypy cleanup

* Added `mypy` to the project's dev tooling, alongside the existing `ruff`/`ty`. Fixed all 43 pre-existing errors it found across 16 files (unrelated to the reference-tile work above) — every one traced back to one of: a redundant type re-annotation on a variable already typed by an earlier, unannotated assignment; a variable typed too narrowly from whichever branch/assignment mypy saw first (e.g. `str` vs `list[str]` depending on `shell=`; `ArchivePriority` vs `int`, though `ArchivePriority` *is* an `int` via `IntEnum`); a heterogeneous list/dict inferred too narrowly from its first entry; a custom validator (`is_int()`) that doesn't narrow a type the way `isinstance()` does; a genuine stub/annotation imprecision (`fit_phase_line`'s `freqs_hz` rebinding from `NDArray[np.float64]` to an astropy `Quantity` partway through the function, now renamed to `freqs_hz_qty` from that point on); or a deliberate, already-documented Python idiom (`__hash__ = None` to suppress hashability) that mypy's stub doesn't model. No behaviour changes — every fix is a rename or an annotation, verified against each touched file's existing test coverage where one exists.

## Phase-fit iterative refit bug fix

* Fixed `fit_phase_line`'s `niter > 1` iterative sigma-clip refit, which never actually re-narrowed the frequency array used in the fit on later iterations — a leftover, never-read `freqs_hz = freqs_hz[mask]` line updated the wrong (dead, pre-unit-conversion) variable instead of `freqs_hz_qty`, the one actually passed to `minimize()`/`model()`. Any iteration that clipped even one channel caused the *next* iteration to fit mismatched-length frequency and solution arrays and raise `ValueError`. That exception is caught by `HyperfitsSolutionGroup._phase_fit_one` and logged only as a warning, silently dropping that tile/pol's phase fit from `process_phase_fits`'s output rather than crashing visibly. **Production runs `phase_fit_niter=3`**, and this fired whenever sigma-clipping rejected any channel before the last iteration — the normal case for real RFI-contaminated data, not an edge case — so the iterative-refit feature has likely not been functioning for any tile that actually needed it (i.e. had a genuine outlier channel), which is exactly the case it exists to handle. One-line fix (`freqs_hz_qty = freqs_hz_qty[mask]`); new regression test covers a realistic contamination scenario (a handful of outlier channels plus modest phase noise) that neither existing `niter` test covered — one used a perfectly clean ramp where nothing is ever clipped, the other used 95% contamination that exits the loop before a second iteration is ever reached.
* Fixed a stale test (`test_estimate_di_calibrate_peak_ram_bytes_matches_manual_calculation`): its manual mirror calculation still used the old `n_shapelets = num_sources // 8` guess, but the real function was deliberately changed to hardcode `n_shapelets = 0` in an earlier commit ("no shapelets in the current skymodels"), and the test was never updated to match. Pre-existing staleness, unrelated to anything else in this changelog entry.

## Post Review cleanup

* Fixed stale `--reftile` references in `CALVIN.md`, `README.md`, and `docs/REF_TILE_SELECTION.md` (now `--ref-tile` everywhere, matching the code). Updated `REF_TILE_SELECTION.md`'s status from "plan only" to "implemented" and rewrote Phase 3 to reflect the actual `ref_tile: int` implementation.
* Replaced all 10 dangling `docs/HYPERDRIVE_PARALLELISM.md` references (the plan doc was never committed) with pointers to the relevant code or "during the source_code_restructure".
* Broadened `README.md`'s `constants.py` description to mention calibration numerics, daemon behaviour, and INI config constants.
* Removed dead code: `Input` namedtuple and `Metafits.inputs`/`inputs_df` (unused), `HyperfitsSolutionGroup.get_solns()` (superseded by `get_solns_both`), `HyperfitsSolution.get_average_times()`/`get_ref_solutions()`, `get_filterbank_key_value_int()`/`set_filterbank_key_value_int()`, and `all_scans_completed()` from both watch-queue-worker classes.
* Removed commented-out `median_thickness` field (3 sites), commented-out `get_length` method, debug `print()` calls in `fit_phase_line`, and `# index: int` from `Input`.
* Added `COL_NAME`, `COL_ID`, `COL_FLAG`, `COL_ANT`, `COL_RX`, `COL_SLOT` to `calibration/df_columns.py` and replaced all raw-string tile-column accesses across `hyperfits_solution_group.py`, `plots/gains.py`, `plots/stats_table.py`, and `plots/phases.py`, matching the pattern already used for fit-result columns.

# 1.10.2 26-Aug-2026

* Clean up of ruff errors.

# 1.10.1 26-Aug-2026

* Fixed OOM in gain-outlier plotting ([Errno 12] Cannot allocate memory on a 256-tile picket fence). plot_outlier_gains()'s ProcessPoolExecutor had no max_workers, so it spawned os.cpu_count() workers, each holding a page render peaking at ~322MB (10800x3600px, doubled by savefig(bbox_inches="tight")'s two-pass render). On a many-core calvin node this meant tens of GB of buffers. Now bounded by _max_render_workers() (min of page count, CPU count, and memory-fitted pages), checking cgroup limit before MemAvailable since jobs run under Slurm with only a fraction of node memory; falls back to 4 workers if neither is readable. Page geometry now comes from a shared _page_grid() so the estimate can't drift from the actual figure. Added an optional max_workers override. (Per-worker bundle copy is only ~5% of per-page peak, so wasn't sliced per page — not worth the added complexity.)
* Picket-fence calibration was 3-5x slower than contiguous for the same data volume — isolated to process_solutions()'s per-file loops, not the group-level phase-fitting stages (127.6s vs 126.1s, benchmarked on real fixtures).
* plot_outlier_gains() was the main cause: called once per file, so a 24-file observation spun up 24 pools and rendered 120 pages vs. 4 for a contiguous observation with equal data (measured ~22min extrapolated vs. 56s). Now renders one paginated set for the whole observation from a single pool (5 pages, 22.4MB, 186s single-core). Per-file outlier detection is unchanged — fitting across a picket-fence frequency gap would be meaningless — only the presentation is consolidated.
* Gain-outlier plots now stitch all coarse channels onto one compressed x-axis instead of one plot per picket (24 plots/observation was unmanageable). True spacing preserved within each picket; gaps compressed to a fixed width with dashed break lines; ticks show real channel numbers. Rejected alternatives: true frequency axis (one fixture spans 78.7-241.2MHz with only 18.9% covered — mostly empty space) and a real broken-axis subplot-per-segment approach (~1500 axes/page, too costly). Stitched pages use wider subplots on a narrower grid (single-file layout unchanged). Behavior changes: output filenames drop the _ch<N> suffix (index categorization still works via substring match), and "% Good" is now summarized per observation rather than per picket.
* Per-channel axvspan shading replaced with a single masked fill_between(..., step="mid") per axis — avoids potentially tens of thousands of Rectangle patches per page now that a whole observation shares one axis.
* generate_hyperdrive_plots() now runs per-file invocations concurrently via generate_hyperdrive_plots_for_files() (thread pool — each call is an external process, so the GIL is released while waiting). Cuts a picket fence from 48 serial launches to effectively 2. Failures are collected and returned rather than raised, so one bad file doesn't sink the rest.
* That parallelism exposed a bug in the "before" file rename: it globbed the whole output directory for *_solutions_amps.png, which only worked serially (O(N²), and concurrent calls would rename each other's output). Now scoped to each input file's stem (still a glob, so future hyperdrive plot types stay protected); warns if a reported-successful run produced no matching plots.
* HyperfitsSolution.results now caches the RESULTS HDU instead of reopening the file on every access; HyperfitsSolutionGroup.results no longer double-reads files. This cut a 24-file observation from 192 file opens down to 8 (matching the contiguous case). A missing RESULTS HDU is cached as missing so the KeyError fallback still fires without re-reading. Safe because write_jones() only touches the SOLUTIONS HDU (pinned by a regression test).

# 1.10.0 26-Aug-2026

## Breaking changes
* **needs coordinated deployment:** mwax_subfile_distributor's web service endpoints which change state (`/shutdown`, `/pause_archiving`, `/resume_archiving`, `/dump_voltages`, `/release_cal_obs`) are now **POST only**; they previously accepted GET as well, meaning anything that speculatively fetched a URL could stop the correlator or dump the voltage buffer. `/status` still answers GET. In-repo callers have been updated (`calvin_processor` now POSTs to `/release_cal_obs`), but **external callers must be updated too**: the M&C system calls `/pause_archiving`, `/resume_archiving` and `/dump_voltages`, and FREDDA triggers `/dump_voltages`. Deploy the new mwax_subfile_distributor only once those callers use POST, or those calls will start returning `405 Method Not Allowed`. `utils.call_webservice()` gained a `method` parameter to support this.

## Bug fixes
Fixed a number of bugs found during code review:
* calvin_processor: `{obs_id}_residual.png` -- the phase-residual polynomial fit was including zero-weight (flagged) channels. `np.logical_and` is a binary ufunc, so the third positional argument was being taken as `out=` rather than as a third condition, silently discarding the `weights > 0` filter.
* calvin_processor: `HyperfitsSolutionGroup.weights` returned an array sized from only the FIRST solution file's chanblocks when a file had no RESULTS HDU, so for a picket-fence observation spanning several files it was silently shorter than the concatenated chanblock axis callers index it against. Added a multi-file regression test; the existing test only covered the single-file case, which is why this was missed.
* calvin_processor: a failed metafits download logged (and recorded in the database) only the first fragment of its error message, discarding the underlying exception -- the continuation lines were separate statements rather than an implicit string concatenation.
* `run_command_ext()` bound NUMA node 0 but `run_command_popen()` did not (`>= 0` vs `> 0`), even though 0 is a valid node and -1 is the "do not bind" convention. Both now share one `_apply_numa_binding()` helper. Also corrected `run_command_popen`'s `numa_node` annotation, which said `int` while the body handled `None`.
* cal_utils: the "all solution files must be for the same obsid" check compared the first filename against itself, so it never fired and mixed-observation inputs were accepted silently. Also fixed `obs_id` being assigned a `str` despite its `int` annotation, and removed an unreachable branch that referenced a non-existent `args.solution_path`.
* cal_utils: `--gain-max-cutoff` help text claimed a negative value disables the check. It does not -- only `--no-gain-max-cutoff` does, and a negative ceiling would flag every channel of every tile.
* cal_utils: corrected three wrong statements in the module docstring (phase outliers described as flagged rather than report-only; bad entries described as replaced by frequency interpolation when they are NaN'd; a Usage block citing flags that do not exist).
* vdif_cat: a `.vdif` file not matching the expected name pattern raised `AttributeError` instead of being skipped, as the log message referenced a non-existent `args.obs_id`.
* `validate_filename()`: the "filename has no extension" check tested `len(os.path.splitext(...)) == 2`, which is always true, so such filenames were reported with a misleading "Unknown file extension" message instead.
* `read_subfile_values()`: a PSRDADA keyword appearing twice in a header counted twice towards the "found them all" early exit, so a later requested key could be missed.
* `add_digital_gains_column()` returned a `fits.BinTableHDU` that escaped its `with fits.open(...)` block; astropy loads HDU data lazily, so using it after the file was closed was unsafe. It now returns a bool indicating whether the column was added.
* Fixed a worker thread's fatal error being reported as a clean shutdown- mwax_subfile_distributor: when signalling the beamformer via redis failed (after `push_message_to_redis`'s own 3 retries), the handler called `sys.exit(3)`. That runs on a worker thread, where `sys.exit()` only raises `SystemExit` in that thread -- the thread died, the exit code was discarded, and the main loop then logged **"Completed Successfully"** while `main()` exited **0**. A redis outage therefore silently stopped subfile distribution on that host and looked like a clean stop to systemd, so it would not be restarted and would not alert. There were three such thread-level `sys.exit()` calls (exit codes 2, 2 and 3).
* Worker code now calls a new `request_fatal_shutdown(exit_code, reason)` on the processor, which records the intended exit code, logs it, and asks the main loop to stop. The main loop reports the failure rather than claiming success, and `main()` exits with that code. The first caller wins, so the exit code reflects the root cause rather than a knock-on failure. Redis being unreachable remains deliberately fatal for mwax_subfile_distributor: shutting down is what raises the alert.
* mwacache_archiver: had the identical "worker died -> log Completed Successfully -> exit 0" path in its main loop and `main()`. Same mechanism applied. Both daemons also now exit 1 (not 0) when `initialise()` or `start()` raises.
* Added regression tests.
* Test suite: removed the `ResourceWarning: unclosed file` warnings from test005 (`ConfigParser.read()` takes a path, so no handle needs opening) and test014 (`Path.read_text()`). The suite is now warning-free apart from one `PendingDeprecationWarning` raised inside seaborn.
* mwax_subfile_distributor / mwacache_archiver: the queue workers' failure backoff was linear, not exponential, despite every docstring and the README describing it as exponential. It was `initial * factor * consecutive_failures` (2, 4, 6, 8, ...) rather than `initial * factor**(n-1)` (1, 2, 4, 8, 16, ...), so a persistently failing item was retried far more aggressively than intended. Both `QueueWorker` and `PriorityQueueWorker` now share a single `calculate_backoff_seconds()` helper rather than each computing it inline, so they cannot drift apart again. Added regression tests.
* mwax_subfile_distributor / mwacache_archiver: `stop()` sets a `threading.Event` to interrupt an in-flight backoff wait, but nothing ever cleared it. After the first `stop()`, every subsequent `event.wait(backoff)` returned immediately, silently disabling backoff for the rest of the process's life. `start()` now clears it. Added a regression test.
* `MWAXDBHandler.execute_single_dml_row()` carried its own `@retry` decorator identical to the one on `execute_dml`, which it does nothing but call. The two nested retries multiplied: up to 9 attempts instead of 3, and a worst case of roughly 5 minutes instead of 1. The redundant outer decorator has been removed so the retry policy is defined in one place.
* `utils.call_webservice()`: `max_retries` ran one more attempt than its name and docstring implied (`while attempt <= max_retries` starting from 0). It now means exactly that many attempts at the whole URL list. **Note this is a small behaviour change:** the default `max_retries=3` now makes 3 attempts rather than 4, and `release_cal_obs` (which passes 1) makes 1 rather than 2 -- that call already sits inside a 60-minute outer retry loop, so it is not weakened in practice. Failed attempts are now also logged individually.
* `utils.run_giant_squid()`: retry backoff is collapsed to ~0 under pytest. With the defaults the loop slept 10+20+40+80+160 = 310 real seconds before giving up, so a single unit test took over five minutes whenever the giant-squid binary was absent. The retry logic is still exercised; only the wall-clock wait is skipped.
* Added fitsid ordering (descending) to the calvin plot upload code and batches so that new fits get uploaded quickly if there is a big backlog.
* calvin_controller plot upload: `plot_upload_interval_secs` is a sleep between passes, not a fixed-rate timer, so with the production value of 600s a backlog drained at only one batch (100 fit dirs) per 10 minutes while the thread sat idle in between. `upload_published_fit_dirs()` now returns whether the path still has fit dirs waiting, and a pass that left a backlog behind sleeps `PLOT_UPLOAD_BACKLOG_DELAY_SECS` (5s) instead of the full interval. The base directory is still re-scanned every pass, so a newly published fit is still uploaded ahead of the backlog. A total failure still falls back to the full interval and per-path backoff rather than hot-looping.
* calvin_controller plot upload: the shutdown event was only checked once per pass, so `stop()` during an in-flight pass had to wait out every rclone transfer across all seven upload paths. It is now checked between paths and before each fit dir, and any dir not reached is simply left published for the next run.

## Code review changes:
* Removed stale, unused code and dependencies.
* Reformatted all of `src/` and `tests/` with `ruff format` at the configured 120 character line length. Many files had been formatted at 88 characters previously, so line wrapping was inconsistent across the codebase. No code changes: verified by comparing the AST of every file before and after. Also added a `[tool.ruff.format]` section to `pyproject.toml` recording the intended style, so this does not drift again.
* Added a `ruff format` pre-commit hook (`.pre-commit-config.yaml`) so formatting stays consistent automatically rather than relying on remembering to run it. Enable it in a clone with `uv run pre-commit install`. The hook version is pinned deliberately, since `ruff format` output can change between ruff releases. `ruff check` is not part of the hook yet: the codebase still has ~90 outstanding lint findings, which would block commits to any file containing one.
* calvin_processor / mwacache_archiver: the two near-identical copies of `generate_hyperdrive_plots()` have been merged into one (in `mwax_calvin_plots.py`). The removed copy accepted `max_amp` but not `before`, and ignored `run_command_ext`'s return code, so a failed hyperdrive run was reported as a success -- which meant `update_calvin_plots_and_index`'s "exit early on failure" check could never fire. The surviving implementation takes both parameters and checks the return code.
* mwax_subfile_distributor: `ChecksumAndDBProcessor` and `OutgoingProcessor` now requeue a failed file to the back of the queue instead of retrying it in place. Order does not matter for either, and retrying in place meant one permanently-bad file blocked the head of the queue indefinitely, stalling everything behind it.
* mwax_subfile_distributor: use `shutil.move()` rather than `os.rename()` when routing files between the incoming/outgoing/dont_archive directories, so a configuration which places those paths on different filesystems does not raise `EXDEV`. This matches what the rest of the codebase already does.
* mwacache_archiver: the per-host `recursive` config option was read but never used -- incoming paths were always watched non-recursively regardless of the setting. It is now passed through to the watcher.
* calvin_controller / calvin_processor: `create_sbatch_script()`'s `request_ids` parameter was annotated `list[str]` while `submit_sbatch()`'s was `list[int]`, and the same call site converted for one and not the other. Request IDs are an integer database column, so they are now `list[int]` throughout.
* calvin_processor: `insert_calibration_fits_row()` no longer rolls back the transaction itself. The caller owns the transaction (it runs inside a `with conn.transaction():` block and raises on failure), so both were trying to unwind the same transaction.
* calvin_processor: `flag_amplitude_outliers()` and `run_flagging_pipeline()`'s `mad_residual_threshold` default is now 10.0, matching the shipped config and `cal_utils --mad-threshold`. It was 5.0, so calling either directly without a config value behaved differently to the deployed pipeline. The corresponding caveat in CALVIN.md has been removed.
* calvin_processor: removed a redundant `np.round()` wrapped around a floor division, which was a no-op.
* docs: `make_illustrations.py` now uses `iterative_poly_clip_batch`, the implementation the production pipeline actually calls, rather than the per-tile `iterative_poly_clip`. The two differ in their zero-MAD handling, so the illustration could have shown behaviour the pipeline does not have. The generated PNGs are unchanged.

## Documentation and comment corrections found during code review. No executable code changed (verified by comparing every file's AST with docstrings stripped and other strings blanked), other than renaming two functions in `docs/img/make_illustrations.py`
* `HyperfitsSolutionGroup.combined_tile_flags` said `refant` did not use it and was "left as-is for now" -- `refant` had since been switched over, so the two docstrings directly contradicted each other.
* `fit_phase_line` still documented its sigma-clip as rejecting "outliers beyond 2*resid_std" in three places (the `niter` arg, the quality-metric comment, and the `_MIN_CLIP_THRESHOLD_RAD` comment). It has used a robust median + MAD clip since the phase-fit speedup work.
* `mwax_calvin_solutions`' module docstring listed the flagging pipeline in the wrong order and omitted the gain-magnitude cutoff stage.
* `flag_mostly_bad_tiles` omitted `GAIN_MAX_CUTOFF` from its list of per-channel reasons.
* `populate_index_json_entry` said only `.png`/`.tsv`/`.txt` were supported; it also accepts the two `solutions.fits` flavours.
* `HyperfitsSolutionGroup.__init__` documented `metafits` as a list, and `get_metafits_chan_info` referred to "all metafits files". There is one.
* `inject_beamformer_headers` said it *appends* to the subfile header; it overwrites the last line.
* `remove_file` claimed up to 5 retries; the decorator allows 3.
* `run_hyperdrive` described its input as one uvfits file per coarse channel; it is one per contiguous coarse-channel band.
* `copy_file_rsync`'s docstring had source and destination the wrong way round -- its only caller pulls a remote file to a local directory.
* `utils.py`'s module docstring and the README both documented an `MWAXSubfileDistirbutorMode` enum which does not exist anywhere in the codebase.
* `estimate_birli_output_bytes`' comment gave the baseline count as `tiles * tiles + 1`.
* `iterative_poly_clip_batch` claimed to be "mathematically identical" to the per-tile version. It now documents the one real difference (zero-MAD tolerance) and why `make_illustrations.py` uses the batch version.
* `get_unattempted_calibration_requests` used a `Parameters:` block documenting a `hostname` argument it does not take.
* `_checksum_and_insert_db`'s tri-state return is now spelled out (`None` means success), and the `Raises:` section no longer documents an exception it catches rather than raises.
* `VisStatsProcessor.handler` now states that a failed `mwax_stats` run is deliberately tolerated.
* README `Module Reference`: corrected entries for `version.py`, `mwax_db.py`, `mwa_archiver.py` (documented a function deleted earlier in this branch and omitted the one actually in use), `mwax_wqw_pawsey_outgoing.py`, `mwax_calvin_utils.py` and `mwax_calvin_solutions.py`; added missing entries for `mwax_hyperdrive_solutions.py` and `mwax_calvin_plots.py`.
* README: the six command line utilities (`cal_utils`, `update_calvin_plots_and_index`, `generate_index_json`, `fits_inspect`, `print_metafits_info`, `vdif_cat`) were entirely undocumented. All 10 console scripts are now listed.
* CALVIN.md: renamed the phase-fit illustrations from `step3a`/`step3b` to `step6a`/`step6b`. Phase-outlier detection became Step 6 when the pipeline was reordered, but the filenames (and a cross-reference in `mwax_calvin_plots.py`) still said Step 3.
* Added docstrings to the 13 public classes and functions that had none -- including all eight `mwax_wqw_*` processor classes and `ArchiveLocation`.
* `mwax_priority_queue_data`'s module docstring example called `q.put(1, 'path/file')`, which is not how `PriorityQueue.put()` works.
* Fixed typos: existiing, retured, reciever, Atempting, sliently, visibilitlies, dowload, requyest, submmited, deatils, a dangling "database" in a log message, and a missing space in another.
* Replaced the `# FIX 1:`/`# FIX 2:`/`# FIX 3:` changelog-style annotations in `run_hyperdrive` with comments stating the invariant each one maintains.

## Formatting
* Wrapped all 60 remaining lines over the configured 120 character limit, clearing every `E501` finding (`ruff check` is now down from 86 findings to 26). These are the lines `ruff format` cannot fix for you, since it will not split a string literal. Purely mechanical: verified by comparing every file's AST with all string constants' whitespace collapsed, so no word, punctuation mark or format placeholder was altered and no code changed. `ruff check` is still not a CI/pre-commit gate: the remaining 26 findings are `B905` (17, `zip()` without `strict=`), `B017`, `B904`, `B007` and `B018`, which need real decisions rather than reflowing.

## Tooling
* Added a GitHub Actions CI workflow (`.github/workflows/ci.yml`), running on pushes to `main`, on every pull request, and on demand. Two jobs: a fast `lint` job (`ruff format --check`, `ty check`) and a `test` job running the suite against Python 3.12 and 3.13. Until now nothing was enforced on push -- the pre-commit hook only protects developers who have run `pre-commit install`. Notes:
  * `ruff check` runs but is deliberately **not** a gate yet: there are ~86 outstanding findings (mostly `E501` on long string literals the formatter cannot split), so blocking on it would make CI red from the first run. Its findings appear in the job log and as a counts table in the run summary. The workflow comment records exactly what to change once `ruff check .` is clean.
  * The `integration` marked tests are not run: they need network access and the real giant-squid binary. They remain deselected by the `addopts` in `pyproject.toml`.
  * The test job has a 30 minute timeout; the suite currently takes ~11 minutes, dominated by `test020_calvin_solutions.py`.

# 1.9.12 25-Aug-2026

* calvin_controller: Fixed race condition bugs which can lead to some files not being uploaded or errors when dirs get removed before we're done. Implemented an atomic operaiton instead.

# 1.9.11 25-Aug-2026

* Removed developer specific paths and dependencies from unit tests.

# 1.9.10 25-Aug-2026

* update_calvin_plots_and_index: upgrade existing v1 to v2 to fix height and width swap of pngs

# 1.9.9 24-Aug-2026

* mwacache_archive: Reworked the ingest code to optimise the calls and speed it up, combined with haproxy.cfg changes to eliminate the wait we had before when dealing with different VSS servers not being in sync with each other.

# 1.9.8 21-Aug-2026

* update_calvin_plots_and_index: Fixed bug where a null fitid would cause the process to fail. When no max_gain specified for a fit, pass max-amp of 100 to Hyperdrive solutions-plot. Otherwise let Hyperdrive figure it out.

# 1.9.7 21-Aug-2026

* update_calvin_plots_and_index: Fixed bug where existing file entries were not updated in index.json.

# 1.9.6 21-Aug-2026

* update_calvin_plots_and_index: Fixed so solutions are copied to the upload dir, never moved. (We always keep them)

# 1.9.5 21-Aug-2026

* calvin_processor: correctly describe the original phase and amp plots from hyperdrive in index.json.

# 1.9.4 21-Aug-2026

* update_calvin_plots_and_index: fixed fit_id db column name being wrong when looking up fit_id.
* calvin_processor: correcly indexes the solution FITS files now for index.json on the cal.mwatelescope.org index.json.

# 1.9.3 20-Aug-2026

* update_calvin_plots_and_index.py: Refactor to recursively find solutions from a root dir so the db connection can be shared when dealing with many solutions to process.
* calvin_processor: Correclty insert `phase_outlier_nstd` into the calibration_fits table (instead of NULL)
* calvin_processor: fixed `ensure_system_byte_order()` silently returning wrong values on genuinely byte-swapped input (e.g. real FITS data) -- it relabelled the dtype without actually swapping the bytes. Fixed via `.astype()`. The existing test didn't catch this since its fixture used `.view()`, which doesn't produce a real byte-swap; rewritten accordingly.
* calvin_processor: removed a duplicate, independently broken copy of `ensure_system_byte_order()` in `plot_debug_phase_fits()` that used `ndarray.newbyteorder()` (removed in numpy 2.0, would crash on real byte-swapped input on the pinned numpy version). Not caught by tests since they mock this function out. Now uses the shared (fixed) implementation; added a regression test.
* calvin_processor: fixed several stale docstrings found during review -- `nstd`/`phase_outlier_nstd` wrongly described as "beyond the population mean" (it's the robust median) in five places; `GainFitInfo`/`PhaseFitInfo` had no field docs, and `pol0`/`pol1` are polynomial coefficients, not polarisations, despite the name; a couple of functions listed a stale flagging-pipeline order; one docstring pointed to a since-renamed CALVIN.md section. No behaviour changes.
* CALVIN.md: clarified Step 4's documented default MAD threshold (10.0) is the shipped config value, not the underlying function's own default (5.0).

# 1.9.2 19-Aug-2026

* calvin_processor: `{obs_id}_*_gain_outliers_tiles.png` -- the "{pct}% Good (n_good/n_total)" + per-channel-reason-breakdown summary introduced for Calvin-fully-flagged tiles now shows on every tile except one flagged structurally (metafits/TILES-HDU/BASELINES-HDU, which still has no per-channel data to break down). A clean tile shows "100% Good" with no second line, in black with no border colour change; a partially-flagged tile shows its actual good fraction and reason breakdown in orange, matching its border; a fully flagged tile (structural or Calvin-caused) still shows it in red. `_fully_flagged_channel_summary_text` renamed to `_channel_summary_text` to reflect this broader use.
* calvin_processor: `{obs_id}_*_gain_outliers_tiles.png` -- a Calvin-fully-flagged tile's title now says "FULLY FLAGGED" too (it previously only said "gx/gy amplitude", without indicating fully-flagged status in the title itself; the structural-flag case already had this). Its top-centre message is also richer now: instead of the single-line reason text, it shows a "{pct}% Good (n_good/n_total)" line (the fraction of channels that were never individually flagged before whatever whole-tile promotion swept the rest into NaN too) followed by a breakdown of every distinct per-channel reason actually present, e.g. "100 NaN, 200 above gain cutoff, 22 outside 10 MAD" (using the actual mad_residual_threshold, not a hardcoded value). Structurally-flagged tiles (metafits/TILES-HDU/BASELINES-HDU) are unaffected -- there's no per-channel data to break down for those, so they keep their existing single-line message. `HyperfitsSolutionGroup` gained a `mad_residual_threshold` attribute (set by `flag_amplitude_outliers`), so this label reflects whatever threshold was actually used without needing it threaded through as a new parameter.

* calvin_processor: reinstated `gain_max_cutoff` (config: `gains_cut_off_max`, default 100) as a real, absolute gain-amplitude sanity check -- previously accepted only for calibration_fits table provenance and never actually applied. Runs early in the flagging pipeline (right after enforce_whole_jones_nan, before amplitude-outlier flagging): any (tile, chanblock) entry whose gx or gy amplitude exceeds the cutoff is flagged (whole Jones NaN'd) with the new `ChannelFlagReason.GAIN_MAX_CUTOFF` bit. Catches a failure mode neither `hyperdrive`'s own per-chanblock convergence flag nor `flag_amplitude_outliers`'s per-tile fit can: a tile's solve diverging to a spurious-but-numerically-stable value (e.g. gain amplitudes of 1e10+) that hyperdrive still marks "converged," and that an amplitude fit adapts to (and hides within) rather than flagging. `HyperfitsSolutionGroup.run_flagging_pipeline()` gained a `gain_max_cutoff: float | None = 100.0` parameter; `cli/cal_utils.py` gained `--gain-max-cutoff`/`--no-gain-max-cutoff`.
* calvin_processor: `{obs_id}_intercepts.png` and `{obs_id}_residual.png` now have a fixed, deterministic facet ordering -- rows alphabetical by receiver flavour, columns XX then YY -- instead of whatever order pandas/seaborn happened to produce.
* calvin_processor: `detect_phase_outliers()` now runs *last* in `run_flagging_pipeline()` (after `flag_amplitude_outliers`/`flag_mostly_bad_tiles`, not third), so its result is the truly final, fully-cleaned state. `write_stats_and_debug_plots()` now reuses that result directly instead of recomputing an equally expensive second phase fit purely for reporting -- phase fitting isn't cheap (~2 minutes for a 256-tile observation in testing), so this was a real, not just theoretical, cost. `write_stats_and_debug_plots()`'s `phase_outlier_nstd` parameter now only affects the BEFORE table's annotation; pass the same value to both calls, or the BEFORE/AFTER sections will silently reflect two different thresholds.
* CALVIN.md: Step 3 (gain-magnitude sanity cutoff) through Step 6 (phase-outlier detection, moved from Step 4) renumbered and reordered to match the corrected execution order; updated the DB parameters list and output-files table accordingly.
* calvin_processor: `{obs_id}_residual.png`'s XX and YY columns now share the same y-axis scale (and therefore the same tick decimal formatting) within each receiver-flavour row, so the two polarisations are directly comparable at a glance. Different flavour rows are still independently scaled, since their typical residual magnitudes can genuinely differ. Previously every facet was independently auto-scaled (`sharey=False`), which could show visually different vertical scales for XX vs YY even for the same flavour.
* calvin_processor: `{obs_id}_*_gain_outliers_tiles.png` now visually distinguishes gain-max-cutoff-flagged channels from ordinary amplitude outliers, and colour now tracks severity rather than which check caught a channel: orange for a partial (some-channels) flag, red reserved for a fully flagged tile/border. Amplitude outliers get a black 'x' marker; gain-cutoff divergences get a black '+' -- the two reasons are told apart by marker shape, not colour, since both now share the same orange shading/border when only some channels are affected. Previously amplitude outliers had no shading or marker distinction at all (just a generic black 'x'), and an earlier version of this same change (before release) used red/orange to distinguish the two reasons directly rather than severity -- changed again after review, since red-for-severity/orange-for-warning is a more intuitive convention than red-for-one-specific-check. Also fixed a pre-existing bug found while making this change: the page legend only ever sampled the first tile's two subplots for its entries, so labels like "flagged" (and now "gain cutoff") could silently be missing from the legend whenever that particular tile happened to be clean, regardless of other flagged tiles on the same page -- it now gathers from every subplot on the page, de-duplicated by label.
* calvin_processor: `{obs_id}_*_gain_outliers_tiles.png` no longer hides a Calvin-fully-flagged tile's real data behind a placeholder panel. A tile fully flagged by Calvin itself (e.g. promoted via Step 5's mostly-bad-tile check) still has real pristine data, so it's now plotted normally (same styling as any other tile) with the flag reason overlaid as red text, top-centre, plus a red border -- rather than being hidden. Tiles flagged structurally before Calvin's own analysis ever ran (metafits/TILES-HDU/BASELINES-HDU -- these genuinely have no data, since apply_tile_flags() NaNs them immediately) still get a text-only placeholder, but that text is now also red and top-centre (previously black and vertically centred), and the panel now gets a red border too.
* calvin_processor: three follow-up fixes to `{obs_id}_*_gain_outliers_tiles.png`: (1) the structurally-flagged placeholder's title now says "gx amplitude"/"gy amplitude" (it previously didn't distinguish the two subplots at all -- the Calvin-fully-flagged case already did, unaffected); (2) the black 'x' marker no longer marks every channel of a promoted tile -- only channels with their own genuine per-channel reason, since flag_mostly_bad_tiles NaNs every channel of a promoted tile regardless of whether that specific channel ever individually triggered anything, and marking innocent swept-in channels the same way as genuinely-caught ones was misleading; (3) removed the forced plain-notation y-axis formatting, so a subplot with very large values (e.g. a gain-cutoff divergence) now switches to scientific notation automatically instead of spelling out the full number, while normal-range subplots are unaffected. Checked empirically (not just by inspection) that the acceptance band already renders correctly with real, valid data whenever a promoted tile has at least one surviving channel for flag_amplitude_outliers to fit against -- it's only genuinely blank when the tile has zero valid channels left by that point, which is an inherent data limitation rather than something to paper over with a fabricated fallback.
* calvin_processor: phase-outlier detection (renamed from `flag_phase_outliers` to `detect_phase_outliers`) no longer flags or modifies a tile's calibration solution -- permanent policy change, not a config toggle. Researchers wanted phase-outlier status visible for review without Calvin silently removing the affected tile's solution from the committed FITS file / database. The result is now report-only: shown in `{obs_id}_stats.txt`'s new `Flavor` and `PhOutlier` columns, and in the phase-fit debug plots. `TileFlagReason.PHASE_OUTLIER` is kept defined but is never set by the automatic pipeline anymore.
* calvin_processor: added a shared `annotate_phase_outliers()` helper (mwax_calvin_utils.py) so `detect_phase_outliers`, the stats table, and the debug plots all use the exact same (pol, flavor)-scoped outlier definition and `phase_outlier_nstd` threshold. Previously the plotting path independently recomputed this with a hardcoded `nstd=3.0`, which could silently disagree with the actual configured threshold.
* calvin_processor: `{obs_id}_stats.txt`'s per-tile table now includes the tile's receiver flavour (`Flavor` column, both BEFORE/AFTER sections).
* calvin_processor: `{obs_id}_residual.png` now shades each receiver-flavour/polarisation facet with a band showing that group's phase-outlier reporting range, mirroring the existing amplitude/gain-outlier acceptance bands. `{obs_id}_intercepts.png` and `{obs_id}_rx_lengths.png` are unchanged.
* calvin_processor: removed dead code from mwax_calvin_utils.py left over from the mwax_calvin_plots.py migration -- `debug_phase_fits`, `plot_rx_lengths`, `plot_phase_fits`, `plot_phase_intercepts`, `plot_phase_residual` were unused duplicates of functions already live in mwax_calvin_plots.py. Also removes the now-unused matplotlib/seaborn imports (and the `mpl.use("Agg")` backend-forcing call) that existed only to support them -- every other module importing mwax_calvin_utils.py no longer pays that import cost for nothing.
* calvin_processor: phase-outlier flagging (`flag_phase_outliers`) now scopes its population-outlier threshold per receiver flavour (rx_type) as well as per polarisation, instead of pooling every flavour together. Different flavours (e.g. RRI/SHAO/NI) have measurably different natural chi2dof/sigma_resid distributions, so pooling let a numerically-dominant flavour's spread set a threshold too strict for a naturally-noisier minority flavour and too lenient for a naturally-tighter one. See CALVIN.md's "Phase-outlier flagging" section for a worked example. `reject_outliers()` gained a `group_cols` parameter (default `("pol",)`, preserving prior behaviour for any other callers) to support this.
* calvin_processor: rename of db column name 'phase_outlier_tile_bad_channel_fraction' to 'tile_bad_channel_fraction' (same for config file).
* calvin_processor: Fix to ensure unintended files don't get indexed as "miscellaneous files".

# 1.9.1 18-Aug-2026

* calvin_processor: fixed wrong db column name 'phase_outlier_tile_bad_channel_fraction'.

# 1.9.0 18-Aug-2026

* calvin_processor: huge refactor to consolidate all flagging, outlier detections, fitting and plotting
* cal_utils: added missing "before" hyperdrive plots (was only ever generating "after" plots).
* calvin_processor: Fixed bug where generate_hyperdrive_plots() always returned success even when hyperdrive failed.
* calvin_processor: Renamed process_gain_fits to process_gain_fits_for_db.
* calvin_processor: Suppressed extraneous warnings/log noise (redundant INFO logs, expected RuntimeWarning, scipy LineSearchWarning).
* calvin_processor: Forced headless Agg matplotlib backend (was silently using an interactive backend).
* cal_utils: Added --profile flag to cal_utils for performance profiling.
* calvin_processor: Fixed major bug where fit_phase_line()'s optimizer was silently failing to refine phase fits on every input (finite-difference gradient issue); fixed by supplying an exact analytic gradient. ~3.8x faster phase fitting.
* calvin_processor: Fixed sigma-clip threshold in fit_phase_line() (was comparing mismatched units by coincidence); replaced with robust median+MAD threshold.
* calvin_processor: Vectorized amplitude-outlier flagging (iterative_poly_clip_batch) instead of per-tile fitting. ~1.5-2.6x faster.
* calvin_processor: Parallelized per-page plot rendering across processes instead of one at a time.
* calvin_processor: Overall pipeline wall time reduced from 549s to 197s (2.8x) on real data.
* calvin_processor: Added phase_outlier_nstd in calvin_processor config file and db.

# 1.8.1 12-Aug-2026

* calvin_processor: Fixed bug where solutions files were not being added to the index.json.

# 1.8.0 12-Aug-2026

* calvin_processor: generate gain outlier fit & residual MAD outlier plots.
* calvin_processor: read gain outlier config params from config file.
* calvin_processor: save gain outlier config params from config file to database calibration_fits table.
* calvin_processor: add digital gains to each tile in the TILE HDU of the hyperdrive solutions file(s) (for the beamformer).
* calvin_processor: upload new gain outlier plots and the actual solutions (and the unmodified original if applicable) to s3.
* calvin_processor: Added more info to solution quality txt file report.
* calvin_processor: don't hardcode the gain plots from hyperdrive to a max of 5.
* calvin_processor: don't delete ASVO download from Acacia (no longer needed- only was needed when I was processing a huge backlog).
* Fixed formatting in many files (ruff).
* Fixed broken tests.
* mwax_subfile_distributor/subfile_processor: removed cli argument --mode which told mwax if it was intended to be runnning as bf or corr.
* cal_utils: New cli tool. Now runs the same code as the real calvin_processor (post hyperdrive). NaN's outliers and generates outlier plots and hyperdrive stats and plots.

# 1.7.30 5-Aug-2026

* calvin_controller: handle "no obs locations" errors and don't fail the calibration_request.
* utils and mwax_asvo_helper: some ruff lint fixes.

# 1.7.28,29 12-Jun-2026

* calvin_processor: If <24 coarse channels still insert db records for 24 channels.
* calvin_processor: Fix bug where successful jobs were being updated with "Cancelled: Received SIGTERM" in the calibration_request table.
* mwacache_archive_processor: make rclone copy -> rclone check delay a config file option.

# 1.7.27 12-Jun-2026

* calvin_controller: fix invalid nice value in sbatch script- negatives not allowed in our current slurm config.

# 1.7.26 12-Jun-2026

* calvin_controller: fix invalid nice value in sbatch script.
* calvin_processor: add task name in health packets for untarring.

# 1.7.25 10-Jun-2026

* calvin_processor: No longer splits and copies aocal files.

# 1.7.24 09-Jun-2026

* mwax_subfile_distributor: No longer pass aocal filename to redis / beamformer.

# 1.7.23 03-Jun-2026

* Fixed version code in backport of importlib_metadata.

# 1.7.22 29-May-2026

* calvin_processor: Check for the acacia donwload file existing. If it does't then it means it has expired (we took more than 7 days from ASVO to calibration to start) OR another recent calibration job for this obs occurred and deleted the tar file (in which case fail the job).

# 1.7.21 29-May-2026

* calvin_controller: added requestids to slurm script filename to prevent duplicates.

# 1.7.20 29-May-2026

* calvin_controller: Removed break in loop that was causing false "job not seen by giant squid warnings" too. Added request id to logging to make it more obvious.

# 1.7.19 29-May-2026

* calvin_controller: Introduce a short 5 sec wait after submitting jobs before running giant-squid-list to eliminate false "job not seen by giant squid warnings".

# 1.7.18 29-May-2026

* calvin_controller: added a lock and updated logic to prevent mutation of a list during iteration issue which was causing controller to lose track of jobs.

# 1.7.17 28-May-2026

* calvin_processor: delete tar file from Acacia Projects after successful calibration.

# 1.7.16 27-May-2026

* calvin_processor: fix bug where giant squid could not find the api key env variable.

# 1.7.15 27-May-2026

* calvin_processor: fixed syntax when using proxy.

# 1.7.14 27-May-2026

* calvin_processor: uses haproxy on 127.0.0.1 to proxy to the mwacache servers which proxy to Pawsey so calvin can use the 100G link to download data from MWA ASVO. Proxy currently hardcoded.
* calvin_processor: added download rate to the log message after successfully downloading a tar file.

# 1.7.13 25-May-2026

* calvin: Removed: no_ref tile from the hyperdrive plots command!
* moved all cli commands to the cli subdir.
* Added new CLI to regenerate the calvin plots with the latest hyperdrive plot settings, pull down the index.json, update index.json with new file size, modified and size, then reupload the plots and index.json to S3.

# 1.7.12 21-May-2026

* Fixed logging bug in rclone move in calvin controller

# 1.7.11 21-May-2026

* calvin_controller: reduced verbosity of logging.
* calvin_controller: Fixed bug where ASVO error job was not being removed from job list.
* calvin_controller: Tweaked nice to have greater range.
* calvin_processor: Fixed insert_calibration_fits row bug

# 1.7.10 20-May-2026

* calvin_processor: fixed parsing of `gain_max_cutoff` in config file to include floats.

# 1.7.9 20-May-2026

* calvin_processor: added new db column `gain_max_cutoff` to calibration_fit table.

# 1.7.8 19-May-2026

* calvin: Added missing "Preparing" ASVO state to list of valid states.
* calvin_processor: Disable gains cut off if value is not set or negative.

# 1.7.7 19-May-2026

* calvin_processor: Now sets gains of entire jones matrix to NaN if gain of any part of the matrix is > cut off specified in config file.
* calvin_processor: Hyperdrive amp plot Y max limit set to 5 (was previously unset, and thus used the max gain which can stil be <=cut_off making plots hard to read).

# 1.7.6 18-May-2026

* calvin_processor: Fixed hyperdrive log not being uploaded.
* calvin_processor: Turn down matplotlib logging verbosity.
* calvin: Implemented a very simple retry mechanism with backoff for giant-squid calls.

# 1.7.5 15-May-2026

* calvin_processor: Fixed swapping of width and height in index.json. Bumped index.json version to 2.
* calvin_controller: Fixed debug log which said no files were moved by rclone even when they were.

# 1.7.4 15-May-2026

* calvin_processor: Fixed index.json containing files it shouldn't have!

# 1.7.3 15-May-2026

* calvin_processor: Fixed logging typo.

# 1.7.2 15-May-2026

* calvin_processor: Now sets gains to NaN if gain is > cut off specified in config file.
* calvin_processor: Now solution fitting runs in parallel.

# 1.7.1 14-May-2026

* calvin: Now passing asvo job id to the processor to ensure giant squid knows how to download the obs.

# 1.7.0 13-May 2026

* calvin_processor: add config file items for hyperdrive: extra_args.
* calvin_processor: set number of sources to 1000 (up from 99) in the config file.
* calvin_processor: move phase_fit_niter config item to the processor section.
* calvin_processor: add full hyperdrive command line to calibration_fits table (calibration_command column).
* calvin_controller: add s3 config file items: s3_endpoints, s3_profile, s3_bucket.
  * Now uploads any solution images to S3 so they can be displayed by the Django (WS) server. Once uploaded they are deleted.
* Added standalone util to generate the index.json given a local file path.

# 1.6.24 11-May 2026

* calvin controller: Fixed bug where any MWA ASVO job that had an error would increment the error count every refresh interval.

# 1.6.23 07-May 2026

* Created standalone vdif combiner util.

# 1.6.22 07-May 2026

* calvin_processor: Fixed bug where tar file was not being deleted.

# 1.6.21 06-May 2026

* Ensure "bulk" calvin requests get lowest priority.

# 1.6.20 05-May 2026

* Created stand alone aocal file splitter.

# 1.6.19 01-May 2026

* calvin_processor: Fixed bug with untaring.

# 1.6.15-18 29-Apr-2026

* calvin_processor: If MWA ASVO download has expired, fail the job, but requeue it in the db.

# 1.6.14 29-Apr-2026

* calvin_processor: Minor fix for giant-squid download and untar to ensure tar file is always cleaned up.

# 1.6.13 23-Apr-2026

* calvin_processor: Get giant-squid to do the downloading (not wget) and use the retryable option (--keep-tar) which also means we need to run tar to untar it and delete the tar file when done.

# 1.6.10-12 15-Apr-2026

* calvin_controller: Fixed bug where asvo helper was removing old jobs from a list while iterating over it causing issues.
* calvin_processor: Fixed Unhandled Exception: cannot reshape array of size 524288 into shape (1,128,24,21,4,2)- code was not handling picket fence correctly
* calvin_controller: Give asvo jobs more wall time as they have to download large files from Pawsey

# 1.6.2-9 14-Apr-2026

* calvin_controller: limit number of ASVO jobs pulled in based on comparing the in progress ASVO download jobs to the config file value (max_in_progress_asvo_jobs).
* calvin_controller: send realtime jobs to the priority partition or if full, the gpu partition. Send ASVO jobs to the gpu partition with a higher nice value to lower priority.
* calvin_controller: added 3 new health attributes: 
  * "slurm_queue" (the number of slurm jobs queued or running)
  * "mwa_asvo_calibration_requests_queued" (the number of MWA ASVO calibration requests which have been held back due to the configured mwax in progress job limit)
  * "mwa_asvo_vis_jobs_in_progress" (the number of MWA ASVO visibility jobs for calvin which are not completed, error or cancelled)
* calvin_processor: fixed space in one of the health packet keys.

# 1.6.1 10-Apr-2026

* calvin: Finally populating the gains_quality fields.

# 1.6.0 09,10-Apr-2026

* Added tests for mwax_calvin_utils and mwax_calvin_solutions.
* Lots of fixes for tests
* Removed coloredlogs from dependencies
* conftest.py: Added pytest_configure hook that sets WARNING level on noisy third-party loggers (PIL, matplotlib, scipy, pandas, urllib3, asyncio, numexpr) so only mwax_mover output appears at DEBUG level during test runs
* mwax_calvin_utils:
  * fit_phase_line: now respects the niter parameter (TODO: needs testing!)
  * get_solns: refant index 0 falsy check. if not ref_tile_idx: → if ref_tile_idx is None: so that refant at DataFrame index 0 is handled correctly and not treated as False.
  * weights property: copy before mutating. results = self.results → results = self.results.copy() so the out-of-range filtering (< 0 and > 1e-4) actually takes effect on the weights calculation rather than being silently discarded.
  * GainFitInfo: replace magic number 24. Added module-level constant MWA_NUM_COARSE_CHANS = 24. GainFitInfo.nan() and GainFitInfo.default() now accept n_coarse: int = MWA_NUM_COARSE_CHANS parameter.
  * write_readme_file: rename misleading parameter names
  * ensure_system_byte_order: fix incorrect numpy call. arr.newbyteorder(system_byte_order) → np.frombuffer(arr.tobytes(), dtype=arr.dtype.newbyteorder("=")) — .newbyteorder() is a dtype method, not an ndarray method; frombuffer correctly reinterprets the bytes as native order.
* mwax_calvin_solutions:
  * Fix picket fence calibration gains- solution files are now sorted by their correct channel number.
  * Clean up of logging of NaNs

# 1.5.13-15 02-Apr-2026

* mwacache: If rclone copy or check fails, just return false and it will requeue and retry
* mwacache: Now that we're using haproxy, we need a small gap in time between rclone copy and rclone check since we may use different vss servers for both calls. So we just put in a small hold between copy and check.
* mwacache: Tweaked some of rclone's settings to boost throughput and added a 3 retry loop for rclone check to take into account vss's syncing with each other.
* voltage buffer dump: Added unit tests to check voltage buffer dumps work.
* unit tests: for watcher and priority_watcher.
* watchers: fix for inotify corner cases.

# 1.5.12 01-Apr-2026

* mwacache: now uses haproxy to try all available VSS endpoints.
  * Removed `ceph_endpoints` from mwacache.cfg config file.

# 1.5.11 27-Mar-2026-31-Mar-2026

* subfile_dist: Subfile distributor doesn't exit when there are leftover files.
* utils: refactor to fix a few corner cases.
* All: module docstrings added.
* All: function docstrings added.
* All: updated logging to include module/func names. Removed hardcoded module/func names from logging.
* mwax_bf_vdif_utils: Change to use mwalib >=2.0.3 to get target_name and start_ra and start_dec for voltage beams for the VDIF header.
* README.md: updated.
* Old broken tests removed.
* mwax_wqw_checksum_and_db: refactored to simplify handler logic. Added tests.
* Added FakeMWAXDBHandler to allow tests to mock SQL SELECTs and INSERTs.
* Added hacky check for archive_file_rclone to know if it is running under pytest and if so, just return true. This should be replaced by a proper Mock pattern in the future.
* Added tests for mwax_calvin_controller.

# 1.5.10 20-Mar-2026

* calvin_processor: Fixed AttributeError: 'MWAXDBHandler' object has no attribute 'execute_dml_row_within_transaction'

# 1.5.9 20-Mar-2026

* calvin_processor: Fixed bug which caused the aocal splitting to fail.
* mwacache_archiver: Fixed naming of outgoing workers so you can tell them apart in logs.

# 1.5.8 20-Mar-2026

* More unit tests
* calvin/subfile_distributor: renamed aocal_export_dir to cal_export_dir as it is now for aocal and FITS solutions
* calvin: Now copying in FITS solution files to cal_export dir
* subfile_dist: Added new key / value for solution files to be passed to redis queue
* mwax_calvin_utils: Fixing linter errors

# 1.5.7 19-Mar-2026

* Subfile_distributor: Fixed bug where pausing archiving at the start of a VCS obs breaks things
* Queueworkers: Added a small sleep in the while loop if paused
* VisStatsProcessor: Fixed archiving==1 vs archiving == True
* VDIF: Fixed retrieval of target_name from VOLTAGEBEAMS HDU in metafits

# 1.5.6 19-Mar-2026

* PriorityQueueWorker: fix inconsistent statuses.
* All: fix clean shutdown of psycopg pool.

# 1.5.5 18-Mar-2026

* BfStitchingProcessor: Fix bug where bf_stitching watcher picks up files other than .fil and .vdif
* SubfileDistributor: cfg_corr_archive_destination_enabled now is bool everywhere
* SubfileDistributor: Added extra logging

# 1.5.4 18-Mar-2026

* watchers: Suppress iNotify logging unless critical
* update tests

# 1.5.3 18-Mar-2026

* subfile_distributor: Removed the calibration_destination_enabled option as it wasn't being used.
* all: Removed passing loggers everywhere anti-pattern.
* mwacache_archiver: replaced individual workers, queues and watchers with a watch_queue_worker class.

# 1.5.2 12-Mar-2026

* calvin: Removed the "--max-amp 2" argument from hyperdrive plots

# 1.5.1 11-Mar-2026

* Unit tests and bug fixes for subfile distributor

# 1.5.0 11-Mar-2026

* Refactor to clean up all the watcher, queue and worker mess

# 1.4.4 20-Feb-2026

* archive_processor: Fix to ensure leftover files in bf/incoming don't crash subfile_distributor.

# 1.4.4 20-Feb-2026

* archive_processor: unstitched files that are kept are moved into dont_archive dir

# 1.4.3 20-Feb-2026

* subfile_processor: Fixed bug where redis message was being rpushed instead of lpushed
* archive_processor: Provide config option to keep unstitched files (beamformer)

# 1.4.2 18-Feb-2026

* archive_processor: More debugging for stitching process.
* archive_processor: will not delete beamformer files after stitching (TODO- change to config option)

# 1.4.1 17-Feb-2026

* Dependencies: now requires mwalib >= v2.0.1
* Updated test metafits files to have MWAX_BEAMFORMER mode

# 1.4.0 17-Feb-2026

* Dependencies: now requires mwalib >= v2.0.0
* archive_processor: using mwalib voltagebeam class we can now populate more of the VDIF hdr
* archive_processor: fixed bug where dont_archive queue was of the wrong type
* archive_processor: clean up pre-stitched vdif and file files

# 1.3.9 17-Feb-2026

* archive_processor: Fixed BF stitching when run for a host whos archiving is disabled.

# 1.3.8 16-Feb-2026

* subfile_processor: changed redis queue name it is now: "bfq_mwax26"- so "bfq_" will be read from config file and "mwax26" will be the hostname.

# 1.3.5-7 13-Feb-2026

* archive_processor: fixed handling of dont_archive_bf
* subfile_processor: fixed bug where redis json is single quoted.
* subfile_processor: fixed bug where all redis messages were sent thrice.


# 1.3.4 12-Feb-2026

* subfile_processor: another refactor- using redis to signal the beamformer now. Better testing.

# 1.3.3 11-Feb-2026

* subfile_processor: reworked the named_pipe handling to be MUCH simpler. Also aocal obsid is not worked out from the CALIBDATA / CALOBSID from the metafits file.

# 1.3.0-2 11-Feb-2026

* subfile_distributor: Now has a --mode param (c/C or b/B) to ensure it handles beamformer obs when b or correlator obs when c and ignores the other. Fixed error message.

# 1.2.17 11-Feb-2026

* subfile_processor: fixed int/str bug preventing subfileprocessor from handling beamformer subfiles

# 1.2.15-16 10-Feb-2026

* archive_processor: Added extra debug and fixed duplicate watcher_incoming_vis bug

# 1.2.11-14 06-Feb-2026

* archive_processor (beamformer): when end of an obs detected, stitch together filterbank and vdif files before archiving
* calvin_processor: copy_file_rsync now correctly displays the throughput of rsyncing files from the mwax boxes
* utils: the function which converts GB to GiB now divides instead of multiplies the conversion factor(!)

# 1.2.11-13 02-Feb-2026

* SubfileDistributor: Added better logging for unexpected termination of subprocessor threads

# 1.2.10 02-Feb-2026

* SubfileProcessor: Fixed named pipe so it only opens on first beamformer observation but then stays open

# 1.2.5-9 30-Jan-2026

* SubfileDistributor: fixed endpoint methods and shutdown code for web server

# 1.2.4 30-Jan-2026

* SubfileDistributor: changed status endpoint to GET

# 1.2.3 30-Jan-2026

* SubfileDistributor: switched from HTTPServer web server to Flask

## 1.2.1 - 2 30-Jan-2026

* Bug fix for subflie_distributor circular reference
* Bug fix for logging issue with archive_processor

## 1.2.0 30-Jan-2026

* MWAX Realtime Beamformer support:
  * SubfileProcessor will detect a BF observation and send the subfile filename plus a space plus the aocal filename to a named pipe (/home/mwa/bf_pipe).
  * SubfileProcessor will send EOF to named pipe on shutdown
    * If error writing to named pipe, then die (for now)
    * Beamformer will rename .sub to .free once finished (not mwax_mover)
    * Beamformer will output files for archiving to /voltdata/bf/outgoing    
  * MWAXArchiveProcessor will watch the /voltdata/bf/outgoing and then:
    * Checksum file
    * Insert row into database
    * Send file to mwacache boxes
  * mwacache_archiver will handle VDIF and Filterbank files for archiving
* Old "Beamformer" (aka the Breakthrough listen pipeline) is removed from mwax_mover codebase (mwax_filterbank_processor.py and beamformer mode of subfile_distributor)
* All logging is now to console/stdout instead of named log files:
  * mwax_subfile_distributor
  * mwacache_archiver
* Calvin: increased the wait time for realtime observations to be finished (and database records inserted)

## 1.1.4 29-Jan-2026

* SubfileDistributor: Added more debug and more shutdown code to prevent hanging on shutdown. Fixes #31.

## 1.1.3 27-Jan-2026

* Calvin: Reverted x_gains_pol0, x_gains_pol1, x_gains_sigma_resid (and same for y) back to populating 0s. x and y gains_quality is now reverted back to 1.0 for now.

## 1.1.2 22-Jan-2026

* Calvin: Reverted x_intercept and y_intercept so they get inserted into calibration_solutions rows as radians (they are back to being radains!).

## 1.1.1 22-Jan-2026

* Calvin: Fixed bug where x_intercept and y_intercept were being inserted into calibration_solutions rows as radians not degrees.

## 1.1.0 20-Jan-2026

* Calvin: Remove step that uses phase_diff.txt as it is no longer useful.
* Calvin: Invert the gains since the phases are negated and calculate pol0, pol1, sigma_res and quality for gains.

## 1.0.90 19-Jan-2026

* Calvin: Fix bug where the deletion of stale aolcal files was not picking up any files for deletion

## 1.0.90 17-Jan-2026

* Calvin: Fixed another bug with 24 band picket fence edge case (missed the path)

## 1.0.89 17-Jan-2026

* Calvin: Fixed another bug with 24 band picket fence edge case

## 1.0.88 17-Jan-2026

* Calvin: Fixed Silly bug when getting the rec chan number from the aocal file

## 1.0.87 17-Jan-2026

* Calvin: Fix for when there are already 1 aocal per coarse channel (24-band picket fence)- now the code renames them properly!

## 1.0.86 16-Jan-2026

* Calvin: Fix for when there are already 1 aocal per coarse channel (24-band picket fence)

## 1.0.85 16-Jan-2026

* calvin: Another attempt to fix the splitting of aocal files.
* calvin: Fix for calvin not producing hyperdrive stats txt file
* calvin: Logic change to calvin_controller to always start a new cal job even if it has seen this obs before 

## 1.0.84 16-Jan-2026

* calvin: Another attempt to fix the splitting of aocal files.
* calvin: If receiving a calibration request for one just process, reprocess it anyway.

## 1.0.84 15-Jan-2026

* calvin: Fixed bug where multiple copies of the requestid were being added to the calvin_controller list.

## 1.0.83 15-Jan-2026

* calvin: Fixed bug where aocal splitting was not working.

## 1.0.82 15-Jan-2026

* calvin: provide mechanism to save calibration aocal file to NFS share/dir and ensure no more than 24 hours of files are stored.
  * If config option [processing]->`aocal_export_path` exists in the config file, Hyperdrive created aocal.bin file is split into 1 file per coarse channel and then copied there. If not exist, ignore.
  * If config option [processing]->`aocal_export_path` exists in the config file, then [processing]->`aocal_max_age_hours` is used to determine how old the oldest aocal files can be before removal.
* calvin: fixed bug where the hyperdrive stats txt file was being written to the source code dir instead of the output dir.

## 1.0.81 13-Nov-2025

* Updated deps. Fixed bug where CORR_MODE_CHANGE would cause subfile to not be renamed to .free


## 1.0.80 24-Sep-2025

* calvin_processor: When trying to call the URL to release calibration files, try indefinitely since the mwax boxes may be in the processing of stopping/starting due to change from oversampling to critically sampling and so might be down for ~10-15 mins.

## 1.0.79 23-Sep-2025

* mwax_subfile_distributor: mwax_stats will only be run on visibilities which end in "_000.fits" (we ignore the 001,002, etc).

## 1.0.78 17-Sep-2025

* Calvin processor: More accurately calculates output size of Birli.

## 1.0.77 10-Sep-2025

* Calvin processor: slurm job walltime is now 4 hours (for slow to download/large ASVO jobs).
* Calvin processor: added slurm directive to send a USR1 signal on 5 mins before walltime hit to error the job properly in the database.

## 1.0.76 15-Aug-2025

* Birli now uses the default "auto" pfb_gains instead of "none" for oversampled observations.

## 1.0.75 01-Aug-2025

* Fixed bug in mwax_subfile_processor where the dd command was not correctly trimming subfiles to the TRANSFER_SIZE from the PSRDADA header.

## 1.0.74 22-Jul-2025

* mwax_calvin_controller: fixed SQL to not try to pick up SUN calibrators for realtime calibration

## 1.0.73 22-Jul-2025

* mwax_archive_processor: fixed logic so that C123 calibrator obs don't wait for calibration.

## 1.0.72 11-Jul-2025

* Calvin/mwax_archive_processor: major refactor to support HPC

## 0.23.7 1-May-2025

* Calvin: fixed passing correct passband option to Birli

## 0.23.6 14-Apr-2025

* Calvin: fix for critically sampled observations (which don't have the OVERSAMP keyword in metafits).

## 0.23.5 14-Apr-2025

* Calvin: If obs is oversampled, ensure Birli doesn't flag edge with and does not correct passband.

## 0.23.4 17-Mar-2025

* Changed config of mwax_stats_executable to mwax_stats_dir - now that 2 binaries live in that dir.

## 0.23.0-0.23.3 14-Mar-2025

* Replaced Python packet_stats code with calling rust binary.

## 0.23.0-0.23.2 11-Mar-2025

* Upgraded to use Python 3.12.9
* Added new watcher, queue and worker to handle 2 stage writing of packet stats. Packet stats will get written locally and then in a seperate thread will be moved to vulcan NFS share.
* Added new config file option `log_level` to set logging level. Values are Python logging constants. E.g. DEBUG, INFO, WARNING, ERROR. If not specified, defaults to DEBUG.
* Changed sleep behaviour in subfile_distributor

## 0.22.0 07-Mar-2025

* Upgraded calvin_downloader to use giant-squid 2.x

## 0.21.10 26-Feb-2025

* Added request_checksum_calculation and response_checksum_validation to resolve upload error in versions of Boto3 gt 1.36

## 0.21.5 - 0.21.9  14-Feb-2025

* Merged in ensuring CALIBSRC="SUN" are not treated as calibrators (and not sent to calvins)
* Fixes to numactl usage
* Fixes to display of seconds to round off to 3dp

## 0.21.4  12-Feb-2025

* Implemented copy_subfile_to_disk_dd function.

## 0.21.3  07-Feb-2025

* Fixed Calvin timezone issue.

## 0.21.2 07-Jan-2025

* More logging, plus optimisation to summarise_packet_stats to remove loop and looped function call.

## 0.21.1 07-Jan-2025

* Added more debug to summarise_packet_stats.

## 0.21.0 07-Jan-2025

* Added logging to debug slow VCS when enabling packet stats.

## 0.20.6 05-Dec-2024

* For mwax_subfile_distributor, if a calibrator has "SUN" as the calibrator source, do not treat it as a calibrator.

## 0.20.5 04-Dec-2024

* If packet_stats_dump_dir config value is blank, then do not write packet stats.

## 0.20.4 04-Dec-2024

* Fixed bug where packet stats filename incorrectly included a space.

## 0.20.0 29-Nov-2024

* Added packet map extraction for M&C to mwax_subfile_processor
  * NOTE: changed correlator config file item "mwax mover"->"packet_stats_dump_dir"
* Added support for location=4 (acacia_mwa)
  * NOTE: new mwacache config file section "acacia_mwa"
  * NOTE: changed mwacache config file section: "acacia" is now "acacia_ingest"

## 0.19.5 20-Nov-2024

* Testing: Added more unit tests for mwax_db module.

## 0.19.4 19-Nov-2024

* Minor bug fix: Fixed SQL error in insert_data_file_row- missing deleted column

## 0.19.3 19-Nov-2024

* Minor bug fix: Fixed SQL error in insert_data_file_row

## 0.19.2 19-Nov-2024

* Minor bug fix: Fixed get_data_file_row method, added some more tests

## 0.19.1 19-Nov-2024

* Minor bug fix: Fixed bug where population of hostname was being done after it was needed

## 0.19.0 19-Nov-2024

* First release after merging `calvin_changes3` branch.
* Start of CHANGELOG
