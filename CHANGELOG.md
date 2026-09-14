# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.9.1] - 2026-09-14

### Added
- **A mutation-score gate.** `make mutation-score` summarizes the last mutation
  run and fails below `MUTATION_SCORE_FLOOR` (currently 100%), and the
  scheduled CI job enforces it instead of merely publishing survivors. The new
  `scripts/mutation_score.py` reads `mutants/mutmut-cicd-stats.json`, because
  `mutmut results` lists only the mutants that were *not* killed and therefore
  never reports a score — a healthy run looks like a total failure.
- **Assertions for every surviving mutant in `file_operations.py`**, taking the
  focused mutation score from 90% to 100% of 267 mutants. The gaps were all one
  pattern: the tests asserted counts (`plan.n_skips == 2`) and never the
  contents of the operations, so an argument could be replaced with `None`
  unnoticed. Now covered: the dry-run preview's `src`/`dst`/`reason` including
  restored names, the exact planned directory paths, a NaN `target_path`, a
  *second* post-planning collision (a single one cannot tell `counter += 1`
  from `counter = 1`), the cleanup of a reserved placeholder after a failed
  write, deterministic ordering of competing copy-suffixed names, the progress
  total reported by `execute_plan`, and that a reserved placeholder is never
  created executable.
- **A mutation-testing section in `docs/testing.md`** covering how to read the
  statuses, why `mutmut results` is not a score, the recorded baseline, and the
  policy that every survivor must be killed or justified in writing.

### Changed
- **Cosmetic mutants are excluded from mutation testing.** Log messages and
  progress labels are mutated for casing and content; killing those would mean
  asserting phrasing, so they are filtered with `do_not_mutate_patterns` in
  `[tool.mutmut]`. The exclusion is deliberately narrow — a progress *label* is
  cosmetic, but the *total* it reports is behavior and stays mutable.

## [0.9.0] - 2026-09-12

### Added
- **Typed clustering API** — `file_cluster.py` now exposes the frozen
  dataclasses `ClusterRequest` and `ClusterRun` (with `ClusterRun.from_legacy()`)
  so callers can drive and inspect a clustering run without decoding loosely
  typed tuples. `main()` is retained as a thin compatibility wrapper and keeps
  its existing signature and silent-by-default behaviour.
- **Curation reports stages that were requested but unavailable** — a new
  `unavailable_stages()` helper feeds `CurationRun.unavailable_stages`, which is
  surfaced in `json_summary`. Asking for a model-backed stage whose optional
  dependency is missing is now visible in the run output instead of silently
  degrading to the cheap stages.
- **`docs/architecture.md`** — a contributor-facing map of the package: module
  responsibilities, the clustering and curation data flows, and where to add new
  behaviour.
- **`docs/testing.md`** — the testing strategy and a traceability matrix linking
  documented guarantees to the tests that enforce them.
- **Specialized test tiers** — acceptance, property-based (`hypothesis`),
  platform/media-portability, provider-adapter, and resilience/scale suites,
  selectable through the `integration`, `provider`, `platform` and `performance`
  pytest markers and the matching `make test-fast/test-integration/
  test-provider/test-platform/test-performance` targets, plus a
  `.github/workflows/specialized-tests.yml` workflow that runs them separately
  from the fast suite.
- **Branch-coverage gate** — `make coverage` runs the fast suite with branch
  coverage and enforces an 85% floor (`pytest-cov`); GUI prototypes and
  `curation/__main__.py` are excluded.
- **Focused mutation testing** — `make mutation` runs `mutmut` against
  `file_operations.py`, the module responsible for never overwriting or losing a
  file, scored by the filesystem-safety tests.
- **`filecluster.utils`** — a correctly named facade re-exporting everything from
  the historically misspelled `filecluster.utlis`, which remains available for
  existing integrations.

### Changed
- **PySimpleGUI is no longer a required dependency.** The experimental
  launchers moved behind the `filecluster[gui]` extra and are started with
  `python -m filecluster.gui` / `python -m filecluster.gui_tkinter`. A plain
  install no longer pulls a GUI toolkit for a CLI workflow.
- **Importing `filecluster` has no side effects.** Pillow/HEIC registration and
  the other one-time setup moved into the idempotent
  `initialize_image_support()`, which every Pillow entry point
  (`utlis`, `media_integrity`, `curation.image_features`, `curation.rules`)
  calls before opening an image. HEIC support is unchanged; it is now
  established on use rather than on import.
- **Run configuration is resolved without mutating the passed-in config.**
  `configuration.py` derives the effective run settings into a new object, so a
  caller's config instance is no longer rewritten as a side effect of running.
- **Shared building blocks extracted** to keep the workflows from drifting
  apart: operation modes now live once in `file_operations.py` and are reused by
  `curation/operations.py`; the duplicate-detection index moved to
  `content_index.py`; and `reconcile.py` was split into `reconcile_models.py`
  (result types) and `reconcile_matching.py` (the matching workflow).
- **Pydantic v2 settings style** — configuration uses `SettingsConfigDict`
  instead of the deprecated class-based `Config`, removing the deprecation
  warnings emitted on every run.

### Fixed
- **Curation applies file operations through the safe executor.**
  `execute_plan` now goes through `execute_file_operation()` with explicit
  `CopyOp`/`MoveOp` requests rather than calling `shutil.copy2`/`shutil.move`
  directly, so curation inherits the same exclusive destination reservation used
  by clustering and can no longer overwrite an existing file on a name
  collision.
- **Qualified VLM verdicts are honoured.** A terminal decision from the VLM
  stage is now returned as-is, gated by `_is_terminal`, instead of being fused a
  second time with the cheaper signals that it was meant to override.

## [0.8.0] - 2026-09-11

### Added
- **HEIC/HEIF decoding** — `pillow-heif` is now a required dependency and its
  Pillow opener is registered in `filecluster/__init__.py`, so `.heic`/`.heif`
  files are decoded everywhere Pillow is used. They are also listed in
  `media_integrity.DECODABLE_IMAGE_EXTENSIONS`. Previously every HEIC file
  failed to decode and was routed to `review` with `processing.decode_error`.
- **`notebooks/curation_evaluation.ipynb`** — an evaluation of the curation
  cascade against the labelled samples in `tests/assets/curration`, reporting
  per-level accuracy (metadata precision/recall, per-signal AUC, fusion
  outcomes), a gate-by-gate diagnosis of why files are deferred to `review`,
  and a threshold sweep that replays the real `fuse()` over collected evidence.
  `matplotlib` was added to the `dev` dependency group for it.

### Changed
- **The confidence floor applies to `reject` only.** For a fused verdict,
  `confidence` is a monotone function of the distance from the nearest
  threshold, so requiring `thresholds.minimum_confidence` on both sides merely
  re-imposed stricter thresholds — invisibly, since the configured numbers were
  then not the ones in force (at the defaults, `keep` really was 0.82 rather
  than 0.70). The extra margin is now charged to the destructive direction
  only, matching the rest of the system, where a stage may hand down a terminal
  `reject` but never a terminal `keep`. On the sample set this raises automated
  decisions from 8 to 32 of 112 at 91% accuracy and cuts the review rate from
  93% to 71%, with no personal photo auto-rejected.

### Fixed
- **A failed stage now forces `review` for every decision, including `keep`.**
  The documented "unknown means review" guarantee — a broken provider, an
  undecodable image or an exception anywhere in the cascade — had been
  delivered only as a side effect of the two-sided confidence floor, so it
  would have regressed silently when that floor was narrowed. It is now
  enforced by the stage-error rule itself and covered by its own test.

## [0.7.1] - 2026-09-11

### Added
- **Recursive inbox scanning by default (`--flat` / `--no-recursive`)** —
  `filecluster run` now recursively scans subdirectories in the inbox directory
  by default. Added `--flat` (with `--no-recursive` alias) CLI flag to restrict
  inbox scanning to top-level files only.
- **`filecluster catalog build`** — build the per-library SQLite catalog
  (`.filecluster.db`) directly from an organised library, recording each media
  file's size, mtime, partial hash and EXIF capture date, and indexing event
  folders into the clusters table (start/end/median dates, file count,
  continuity). Runs incrementally by default (only new or changed files and
  folders are re-read) and offers `-f`/`--rebuild` for a from-scratch rebuild
  that backs up the existing catalog first. Images receive full SHA-1 hashes
  by default while videos receive short first-1-MiB hashes; configure each with
  `--image-hash full|short` and `--video-hash full|short`, or use
  `--full-hash` as a shortcut for full hashes on both. Other options include
  `--no-exif` and `--json`. Previously the catalog could only be populated as
  a side effect of `reconcile --execute` / clustering.
- **`filecluster catalog verify --deep`** — opt-in content-level corruption
  detection. On top of the default size/mtime comparison, every file still on
  disk is checked with two independent signals: a structural decode (decodable
  images — JPEG, PNG, TIFF, BMP, GIF, WebP — are fully decoded with Pillow and
  videos are validated with `ffprobe`) and a **baseline re-hash** that
  recomputes the stored full hash and CRC32 and compares them, catching silent
  bit rot even in formats that cannot be decoded here (RAW/HEIC). Files whose
  size/mtime changed are only decoded, never compared against a now-outdated
  hash, so an edit is never mistaken for corruption. Results add `Content OK`,
  `Corrupt`, `Unreadable` and `Not checked` counts and list the damaged files.
  The stored baseline is never overwritten.
- **Configurable hash algorithm (`catalog build --hash-algo sha1|blake3`)** —
  the default `sha1` keeps the historical fast-prefilter split (MD5 partial +
  SHA-1 full) and stays fully compatible with `reconcile`/`dedup`. `blake3`
  switches *both* the partial and full hashes to BLAKE3, a fast, modern,
  cryptographically strong digest. The algorithm is recorded per file
  (`hash_algo` column) so old and new catalogs coexist; `reconcile`/`dedup`
  reuse only the legacy hashes and recompute the rest, so dedup stays correct.
  Adds `blake3` as a dependency and bumps the catalog schema (existing catalogs
  migrate in place).
- **Optional CRC32 checksums (`catalog build --crc32`)** — independently of the
  hash algorithm, stores a whole-file CRC32 per file (`crc32` column). CRC32 is
  a cheap, fast checksum for catching bit rot on later `verify --deep` runs.
  Off by default.
- **Pinned per-library hashing policy** — the hash algorithm and CRC32 choice
  are recorded in a `library_settings` table on the first `catalog build` and
  reused on every later run, so a library never ends up with a mix of
  incomparable hashes. A plain re-run keeps the stored policy; a build that
  *explicitly* asks for a different algorithm or CRC32 setting is refused with
  a clear error pointing at `--rebuild`. `--rebuild` backs up the catalog, then
  re-hashes the whole library under the new policy (the CLI confirms this
  interactively first, and refuses in `--json`/non-interactive mode).
  `catalog stats` now reports the pinned `Hash algo` and `CRC32 policy`.
  Bumps the catalog schema to v3 (existing catalogs migrate in place).
- **`webui/catalog-browser.html`** — a self-contained, server-less web UI to
  browse and search a `.filecluster.db` catalog. Reads the database entirely in
  the browser via sql.js (nothing is uploaded); provides summary stats, a
  sortable/paginated/searchable files table, and a clusters view. See
  `webui/README.md`.

### Fixed
- **No feedback for the first seconds of a run** — a run against a large inbox
  printed the banner and then nothing until the whole inbox had been read,
  which looked like a hang. Two causes, both addressed:
  - Terminals reporting `TERM=dumb` (used by some IDE consoles) are no longer
    given a spinner or progress bar. Rich silently drops every live redraw
    there, so such a run produced no output at all for the length of a phase.
    They now get static lines instead: each phase announces itself before it
    starts working, and reports quarter-way milestones as it goes. Output stays
    bounded — a handful of lines per phase regardless of inbox size. Redirected
    output (pipes, log files) gets the same treatment.
  - Scanning the inbox directory tree now reports its own headway (folders and
    media files found so far). That walk runs *before* the file total is known,
    so it could not previously drive a progress bar, and on a large or
    network-mounted tree it accounts for much of the initial wait.
- **Confirmation prompts on a dumb terminal** — `run` and `curation` treated a
  dumb terminal as non-interactive and silently auto-approved the write. They
  now prompt, since such a terminal accepts input even though it cannot redraw.
  Pipes and other non-tty output still auto-approve, so automation is
  unaffected.

## [0.7.0] - 2026-09-10

### Added
- **`filecluster.curation` subpackage** — cascaded photo curation that sorts an
  inbox into `keep` / `review` / `reject` before clustering, so screenshots,
  receipts, documents and product shots never enter the photo library.
  - Cheap stages first: filename and EXIF rules with a versioned screen-size
    table, then a single-decode pixel pass (sharpness, exposure, contrast,
    entropy, colourfulness, edge density, uniform background).
  - Model-backed stages (semantic labelling, OCR density, aesthetics, VLM
    escalation) sit behind injected providers with lazy imports; install them
    with `pip install "filecluster[curation]"`.
  - Safety asymmetry: nothing is deleted, unknowns and failures go to `review`,
    and automatic `reject` needs semantic evidence or a decisive screenshot
    marker. Protected subjects (people, pets, home, events) block reject.
  - SQLite verdict cache keyed by content hash plus pipeline, config and model
    fingerprints; CSV report and aggregate-only JSON summary.
  - Runnable standalone today (`python -m filecluster.curation -i inbox -o out`)
    and wired into the main CLI with one line when desired.
  - **`docs/curation.md`** — reference for the subpackage: decision model, the
    six cascade stages, signal and reason-code vocabulary, configuration, cache
    invalidation, extension points, current limitations, and the pending work
    needed to reach the design's full potential.
- **`filecluster reconcile` command** — checks whether files in a source
  directory (inbox or filecluster output dirs with event folders) already exist
  in the main library, then moves duplicates aside and integrates new files.
  - Auto-detects event-folder mode (`[YYYY_MM_DD]…` subdirs), flat inbox mode,
    and sources that mix the two.
  - Uses the same 3-level matching cascade as `mark_inbox_duplicates`:
    size → partial hash (1 MB MD5) → full hash (SHA1).
  - Classifies each file as DUPLICATE, NEW, or SOURCE_DUPLICATE (duplicated
    inside the source itself); in event-folder mode each folder also gets an
    aggregate status (ALL_DUPLICATE, ALL_NEW, PARTIAL).
  - Walks the source recursively, and keeps companion files (`.xmp`, `.aae`,
    `.thm`, `.lrv`, …) and `.cluster.ini` with the media they belong to.
  - Matches against several libraries (`-l` is repeatable) and reports every
    library copy of a duplicate, not just the first.
  - Dry-run by default; `--execute` applies. `-y`/`--copy-mode` copies instead
    of moving, `--scan-only` reports without planning any move.
  - `--report` exports a per-file CSV; `--json` prints a machine-readable summary.
  - `-f`/`--force-reindex` backs up the existing `.filecluster.db` catalog with
    a timestamp, clears it, and eagerly recomputes all partial hashes.
- **`filecluster dedup` command** — finds media stored more than once inside a
  single directory tree, in the same folder or across folders. Picks one
  canonical copy per group (prefers a file in an event folder, without a
  `-Kopiuj`/` - Copy` suffix, highest up the tree), reports how much space is
  reclaimable, and with `-q`/`--quarantine-dir` moves the redundant copies out
  while preserving their path relative to the scanned root.
- **`filecluster catalog` command** — `stats`, `backup`, `restore` and
  `verify [--prune]` subcommands for the per-library SQLite index.
- `LibraryCatalog`: `backup()`, `restore()`, `list_backups()`,
  `clear_file_hashes()`, `delete_file_rows()`, `stats()`, `verify()` and
  `vacuum()`. `get_file_records()` returns `FileRecord`s carrying `mtime`.
- `file_operations.DestinationAllocator` and `unique_name()`: reusable
  collision-free destination allocation, now shared by the clustering plan,
  `reconcile` and `dedup`.
- `utlis`: `get_partial_hash()`, `PARTIAL_HASH_SIZE`, `walk_media_files()`,
  `find_sidecar_files()`, `is_sidecar_file()`, `is_event_folder_name()`,
  `extract_year_from_folder()`, `extract_date_from_folder()`.
- **`docs/user-guide.md`** — task-oriented guide ("I want to …") covering every
  command, with real terminal output, the destination rules for `reconcile`,
  the quarantine workflow for `dedup`, catalog maintenance, configuration,
  scripting with `--json`, troubleshooting, and a full option reference.
- `filecluster catalog stats` now reports how many catalog backups exist and
  names the newest one, which is the one `restore` picks by default.
- `exceptions.OverlappingPathsError`, raised when two directories that must stay
  separate are the same or nested.
- `LibraryCatalog.open(read_only=True)` for previews: reuses an existing catalog
  without creating one, and refuses every write.
- `file_operations.reserve_exclusive()` and `numbered_name()`, the write-time
  half of the overwrite guarantee.

### Changed
- README trimmed to overview, installation, quick start and how clustering
  works; the per-command walkthroughs and option tables moved to
  `docs/user-guide.md`.
- `requires-python` raised from `>=3.10` to `>=3.12`, matching the Python
  version the code needs (`enum.StrEnum`, `datetime.UTC`) and the one ruff and
  `ty` already target. The README states the same version.
- CLI restructured as a multi-command app (`run`, `reconcile`, `dedup`,
  `catalog`). Bare invocation (`filecluster -i … -o …`) still defaults to `run`
  for full backwards compatibility.
- `get_partial_hash()` and `PARTIAL_HASH_SIZE` moved from `image_grouper` to
  `utlis` and are re-exported, so existing imports keep working.
- `ty` now type-checks against Python 3.12 instead of inferring 3.10 from
  `requires-python`, which had it reporting `enum.StrEnum` and `datetime.UTC`
  as missing.

### Fixed
- `filecluster reconcile` was registered as `reconcile-cmd`, so the documented
  command name did not exist.
- Reconcile could overwrite library files: a collision was detected but the
  destination was left unchanged, and `shutil.move` replaces silently on POSIX.
  Every destination now goes through `DestinationAllocator`.
- Cached file hashes were trusted without checking `mtime`, so a file edited
  in place (same size, new content) could be reported as a duplicate of its
  former self. A cache entry is now used only while size *and* mtime match.
- A source holding one event folder plus loose files silently skipped the loose
  files.
- Moving an event folder was not recursive, leaving sidecars, `.cluster.ini`
  and nested media behind.
- **Data loss: reconciling overlapping folders emptied the library.** Passing
  the same directory (or a symlinked alias, or a nested subdirectory) as both
  source and library made every file match itself, and `--execute` moved the
  whole library into the duplicates folder. `reconcile` now rejects overlapping
  source, library and duplicates roots with `OverlappingPathsError` before
  opening a catalog or reading a file. A duplicates folder inside the source is
  refused for the same reason.
- **Data loss: collision protection ignored directories and symlinks.** The
  allocator only claimed names of regular files, so an existing directory made
  a move nest the file inside it, and a destination symlink redirected the write
  to its target, outside the library. Every directory entry is claimed now.
- **Data loss: a file created after planning was silently overwritten.** Names
  were claimed against a directory listing, leaving a time-of-check gap that
  `shutil.move` and `copy2` would happily overwrite. Each destination is now
  reserved with `O_CREAT | O_EXCL` at write time and gets a numeric suffix if it
  was taken meanwhile; moves use `os.replace` onto that reservation, and a
  failed write removes only the placeholder it created.
- **Catalog backups could omit committed data.** `backup()` checkpointed the WAL
  and copied the database file, but a checkpoint fails silently while another
  connection holds a read snapshot, leaving those rows out of the `.bak`. It now
  uses SQLite's own backup API, and a partial backup is deleted rather than left
  for `catalog restore` to offer.
- `catalog restore` validated nothing, so a truncated or corrupt backup could
  replace a working catalog. The backup is opened and checked first.
- `--no-sidecars` still moved sidecars that sat inside an event folder: they were
  skipped as sidecars and then swept up again as generic extra files.
- **Dry runs wrote to disk.** Previewing `reconcile` or `dedup` created a
  `.filecluster.db` in the scanned tree, and `reconcile -f` cleared the cached
  hashes even without `--execute`. Both now open the catalog read-only, so a
  preview leaves the tree byte-identical; `LibraryCatalog` refuses every write
  on a read-only handle.
- The same library passed twice (`-l LIB -l LIB`, or via a symlink) was indexed
  twice, reporting every file as its own duplicate.

## [0.6.2] - 2026-09-09

## [0.6.1] - 2026-09-09

### Fixed
- Auto-refresh stale `.cluster.ini` when files are added to a watched folder.
  `get_this_ini` now compares folder mtime vs ini mtime and rescans
  automatically, so the typical workflow (run → copy output to library → run
  again) no longer requires `--force-recalc`.
- Catalog path forces a deep rescan for all folders with a mtime mismatch
  instead of reading the outdated ini.

## [0.6.0] - 2026-09-09

### Added
- **Per-library SQLite catalog** (`.filecluster.db`) caches cluster metadata
  and file hashes across runs. Unchanged event folders (same mtime) are served
  from the catalog instead of re-reading `.cluster.ini` files.
- File-hash caching for duplicate detection: library file hashes are persisted
  in the catalog so repeated runs skip re-hashing entirely.
- Stale-row pruning removes catalog entries for folders/files deleted from disk.

### Changed
- Library scan pipeline checks the catalog before dispatching to the worker
  pool; results are written back as write-through (both SQLite and `.cluster.ini`).
- `mark_inbox_duplicates` pre-seeds hash caches from catalogs and persists
  newly computed hashes after the check.

## [0.5.2] - 2026-09-09

### Fixed
- Handle nanosecond-precision timestamps in `.cluster.ini` files. Pandas
  `median()` can produce Timestamps with 9 fractional digits, but
  `datetime.strptime` `%f` only handles 6, causing "unconverted data remains"
  errors. Added `_parse_datetime()` helper that truncates excess digits.
- `start_date`/`end_date` parsing in `read_cluster_ini_as_dict` now tries the
  microsecond format instead of silently dropping to `None`.

## [0.5.1] - 2026-09-08

### Added
- Folder-discovery progress feedback during library scanning for slow network
  mounts (`update_clusters`, `fast_scandir`).
- `update_description()` method on `ProgressSink` protocol for pre-bar spinner
  updates.

### Fixed
- Timestamp parsing coerces unparseable values to `NaT` instead of crashing the
  entire run on a single malformed EXIF date.
- `get_date_from_file` returns `datetime` objects instead of `ctime` strings,
  fixing downstream type mismatches with pandas.

## [0.5.0] - 2026-09-08

### Added
- **Typer/Rich CLI** — new `cli.py` entry point with `--version`, `-v`/`-q`,
  `--yes`, `--show`, `--json`, `--report`, `--color`; exit codes 0/1/2/130.
- **`ui.py`** presentation layer (723 lines) — banner, phase progress, results
  panel, largest-clusters table, planned-layout preview, capped diagnostics,
  JSON summary, and CSV report writer.
- **`-l`/`--limit`** flag caps ingestion at the first N files for fast dry runs.
- **Overwrite protection** — destination filenames are collision-aware; existing
  or already-claimed names get a numeric suffix.
- **Bounded output** — nothing user-facing is per-file; detail goes to a progress
  bar, a capped sample, or `--report`.
- **bump-my-version** for version management with changelog integration.

### Changed
- `file_cluster.py` stripped to orchestration only; argparse removed.
- Swapped `tqdm` for `rich`/`typer`; declared the `console_scripts` entry point.
- Memoized partial and full hashes for duplicate checks; existing event folders
  scanned through `pool.imap` for stable progress.

### Fixed
- Duplicate event bridging — gap calculation now selects `Status.UNKNOWN` rows
  instead of rows without a cluster id.
- Order-independent cluster assignment — existing-cluster assignment iterates
  chronologically.
- Empty inbox handling — returns an empty dataframe with the expected schema
  instead of raising `KeyError: 'm_date'`.
- Silent no-op in `update_clusters` replaced with an explicit cast.

## [0.4.0] - 2026-06-29

### Added
- `--restore-original-names` to revert copy-suffixed filenames.
- `FileOperationPlan` — separates I/O from business logic for testability.

### Changed
- Critical performance fixes to `ImageGrouper`.
- All 45 `ty` type checker errors resolved.

### Fixed
- Duplicate target path bug in CLI output.

## [0.3.0] - 2026-03-08

### Added
- Test suite rewritten with 187 tests, full business-logic coverage, and minimal
  mocking.
- Retro specification document.

### Changed
- Migrated tooling to **uv**, **ruff** (format + lint), and **ty** (type check);
  dropped black, isort, flake8, and pdm.

### Fixed
- Clustering edge cases and duplicate handling hardened.

## [0.2.0] - 2025-04-24

### Added
- GitHub Actions CI workflow (UV, isort, black, ruff).
- `uv.lock` checked into the repository.
- Support for fractional EXIF dates.

### Changed
- Code-quality pass: docstrings, grammar, imports, formatting consistency.
- Renamed `DateStringNoneException` to `DateStringNoneError`.
- Fixed typo `is_continous` → `is_continuous` in `image_grouper.py`.
- Makefile updated to specify source directories for isort and ruff.

## [0.1.0] - 2024-01-06

### Added
- First packaged release using **pdm** as the build system.
- `pytest` configuration and initial test suite.
- Argparse CLI entry point with `--inbox-dir`, `--watch-dirs`, `--db-driver`.
- Pydantic-based configuration (`configuration.py`).
- EXIF metadata extraction with `ExifRead` and `Pillow`.
- Time-gap-based clustering into event folders.
- Watch-folder support for incremental organization.
- Simple GUI implementations (PySimpleGUI and Tkinter).
- Pre-commit hooks (black, isort, flake8).

[Unreleased]: https://github.com/izikeros/filecluster/compare/v0.6.1...HEAD
[0.6.1]: https://github.com/izikeros/filecluster/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/izikeros/filecluster/compare/v0.5.2...v0.6.0
[0.5.2]: https://github.com/izikeros/filecluster/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/izikeros/filecluster/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/izikeros/filecluster/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/izikeros/filecluster/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/izikeros/filecluster/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/izikeros/filecluster/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/izikeros/filecluster/releases/tag/v0.1.0
