"""NativeLoadPipeline — cloud-storage → warehouse loader.

Dispatches to destination-specific load mechanics (BigQuery external table →
INSERT, or Databricks COPY INTO) without going through dlt's extract/normalize
pipeline.  Designed for large sources where dlt would be too slow.
"""

import contextvars
import itertools
import logging
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, ClassVar, Iterator, Optional, Type

from dlt_saga.pipeline_config.base_config import resolve_write_disposition
from dlt_saga.pipelines.base_pipeline import BasePipeline
from dlt_saga.pipelines.native_load.config import (
    SELF_DESCRIBING_FILE_TYPES,
    NativeLoadConfig,
)
from dlt_saga.pipelines.native_load.state import NativeLoadStateManager, make_load_id
from dlt_saga.pipelines.native_load.storage import get_storage_client
from dlt_saga.pipelines.native_load.storage.matching import PatternMatcher
from dlt_saga.pipelines.target.config import TargetConfig
from dlt_saga.utility.cli.logging import YELLOW, PrefixedLoggerAdapter, colorize
from dlt_saga.utility.naming import normalize_identifier

if TYPE_CHECKING:
    from dlt_saga.destinations.base import NativeLoadSpec
    from dlt_saga.pipelines.native_load.storage import StorageObject

logger = logging.getLogger(__name__)

# Minimum age before an orphan external table is swept, chosen well above any
# plausible single-run load time so a concurrent run's live table is never
# dropped mid-load (external tables are cheap metadata; lingering orphans are
# harmless).
_ORPHAN_EXT_TABLE_MIN_AGE_HOURS = 6

# Partition listings run at once during discovery, when the storage client
# allows it. Each is a short metadata round-trip, so this stays below the HTTP
# connection pool size of the storage clients rather than being configurable.
_LIST_CONCURRENCY = 8

# Files in the chunk that creates the target when the rest can load in parallel.
# It runs alone, so it is kept small; later chunks add any columns it lacked.
_SEED_CHUNK_FILES = 10

# Smallest chunk worth splitting off to fill load_concurrency. Each chunk pays a
# fixed cost (external table, column listing, row counts, cleanup, state
# writes) of seconds, so below this splitting stops paying for itself. A
# smaller load_batch_size still wins: it is the upper bound on every chunk.
_MIN_PARALLEL_CHUNK_FILES = 100


class NativeLoadPipeline(BasePipeline):
    """Generic cloud-storage → warehouse loader.

    Bypasses dlt's extract/normalize machinery entirely.  ``run()`` is fully
    overridden; ``extract_data()`` raises NotImplementedError.
    """

    config_class: ClassVar[Type[NativeLoadConfig]] = NativeLoadConfig

    # Objects matched by file_pattern in the current run's discovery, before
    # state dedup (see _discover_new_files).
    _matched_count: int = 0

    _INGESTED_AT_COLUMN = "_dlt_ingested_at"
    _FILE_NAME_COLUMN = "_dlt_source_file_name"
    _FILE_DATE_COLUMN = "_dlt_source_file_date"

    def __init__(self, config: dict, log_prefix: Optional[str] = None) -> None:
        # Bypass BasePipeline.__init__ — no dlt.Pipeline needed.
        self.config_dict = config
        self.pipeline_name = config["pipeline_name"]
        self.base_table_name = config.get("base_table_name", self.pipeline_name)
        self.table_name = config.get("table_name", self.base_table_name)
        self.log_prefix = log_prefix
        self.logger = (
            PrefixedLoggerAdapter(logger, log_prefix) if log_prefix else logger
        )

        from dlt_saga.utility.cli.context import get_execution_context

        self.context = get_execution_context()

        # Validate write_disposition before any I/O
        write_disp = resolve_write_disposition(config)
        base_disp = write_disp.replace("+historize", "")
        if base_disp not in ("append", "replace"):
            raise ValueError(
                f"native_load adapter only supports write_disposition 'append', 'replace', "
                f"'append+historize', or 'replace+historize', got: {write_disp!r}"
            )

        self.native_config = self.config_class.from_dict(config)
        self._is_replace: bool = base_disp == "replace"
        self._incremental: bool = self.native_config.incremental

        if self._is_replace and self._incremental:
            raise ValueError(
                "incremental=True is not supported with write_disposition='replace': "
                "replace truncates the target each run, so per-run file dedup would lose "
                "data. Use write_disposition='append' if you want incremental loading."
            )

        from dlt_saga.destinations.factory import DestinationFactory

        destination_type = self.context.get_destination_type()
        self.destination = DestinationFactory.create_from_context(
            destination_type, self.context, config
        )

        if not self.destination.supports_native_load():
            raise ValueError(
                f"native_load adapter is not supported on destination {destination_type!r}. "
                "Supported: bigquery, databricks."
            )

        self._validate_uri_scheme_against_destination()
        self._validate_databricks_only_fields()
        self._validate_load_batch_size_against_destination()

        # destination_database: used for logging, mirrors what BasePipeline exposes
        self.destination_database = getattr(
            self.destination.config, "database", None
        ) or getattr(self.destination.config, "project_id", "local")

        self._schema: str = config.get("schema_name") or ""
        if not self._schema:
            raise ValueError("schema_name must be set in the pipeline config")

        # For cross-cloud S3 the staging dataset holds the S3 external table and
        # must live in the Omni region, so use a distinct name from the (default)
        # destination-region staging dataset — it is created lazily in the Omni
        # region by the destination, not here.
        default_staging = (
            f"{self._schema}_omni_staging"
            if self.native_config.is_s3
            else f"{self._schema}_staging"
        )
        self._staging_dataset: str = (
            self.native_config.staging_dataset or default_staging
        )

        self.state_manager = NativeLoadStateManager(
            destination=self.destination,
            schema=self._schema,
        )
        self.storage_client = get_storage_client(
            self.native_config.source_uri,
            billing_project=getattr(self.destination.config, "billing_project_id", None)
            or getattr(self.destination.config, "project_id", None),
            destination=self.destination,
            aws_access_key_id=self.native_config.aws_access_key_id,
            aws_secret_access_key=self.native_config.aws_secret_access_key,
            aws_region=self.native_config.resolved_aws_region,
        )

        # Resolve external-table LOCATION (Databricks only; None = managed table)
        self._target_location: Optional[str] = self._resolve_target_location()

        self._phase_timings: dict = {}
        self._target_exists: bool = False
        self._ingest_time_iso: str = datetime.now(timezone.utc).isoformat()
        self._column_hints: dict = self._build_column_hints()
        self._external_schema: Optional[list] = self._build_external_schema()
        self._filters: list = self._parse_filters()
        self._min_rows: Optional[int] = self._resolve_min_rows()

        # Same target announcement BasePipeline.__init__ emits — this adapter
        # bypasses that constructor, so log it here or the run has no line
        # naming the destination table. Suppressed in update-access mode for
        # the same reason as the base path (the access diff is the output).
        if not self.context.update_access:
            self.logger.info(
                f"Ingesting {self.pipeline_name} → "
                + colorize(
                    f"{self.destination_database}.{self._schema}.{self.table_name}",
                    YELLOW,
                )
            )

    # ------------------------------------------------------------------
    # Entry points
    # ------------------------------------------------------------------

    def run(self) -> list:
        if self.context.update_access:
            # Schema-level grants (`pipelines.schema_access` /
            # `orchestration.schema_access`) are applied earlier, in the
            # destination's `prepare_for_execution`, so they take effect for
            # native_load datasets too. What's skipped here is per-pipeline
            # table-level `access:` — native_load creates tables via raw DDL
            # outside dlt's pipeline machinery, and the table access manager
            # has no hook for that path. Phrase the warning accordingly so an
            # operator running `saga update-access` doesn't think schema
            # access is broken when only table-level access is unsupported.
            self.logger.debug(
                "Skipping table-level access for native_load pipeline "
                "(schema-level access already applied)"
            )
            if self.config_dict.get("access"):
                self.logger.warning(
                    "Per-table `access:` is not yet supported for native_load "
                    "adapter — entries on this pipeline will not be applied. "
                    "Schema-level `schema_access:` is applied normally."
                )
            return []

        try:
            with self._phase("init"):
                self._ensure_staging_schema()
                if self._incremental:
                    self.state_manager.ensure_table_exists()
                else:
                    self.logger.info(
                        "File-level state tracking disabled (incremental=false) — "
                        "every matching file will be loaded every run."
                    )
                if self.context.full_refresh:
                    self._ensure_target_table()
                    self._handle_full_refresh()
                elif self._is_replace:
                    # replace mode: each run rewrites the target fresh; state log unused
                    self._target_exists = False
                else:
                    self._ensure_target_table()
                # Self-heal stale external tables left by a previously crashed
                # run. native_load_chunk drops its own ext table in a finally,
                # but a SIGKILL or OOM-kill mid-chunk skips the finally; the
                # debris would otherwise accumulate forever.
                self._sweep_orphan_ext_tables()

            with self._phase("discover"):
                new_files_by_cursor = self._discover_new_files()

            total_files = sum(len(v) for v in new_files_by_cursor.values())
            if total_files == 0:
                self.logger.info("No new files to load.")
                return [self._build_load_info_entry(loaded=0)]

            self.logger.info(
                "Found %d new file(s) across %d cursor group(s)",
                total_files,
                len(new_files_by_cursor),
            )

            self._enforce_min_rows(new_files_by_cursor)

            first_run = not self._target_exists

            with self._phase("load"):
                total_rows = self._load_files(new_files_by_cursor)

            with self._phase("finalize"):
                if total_rows > 0:
                    self._write_load_info(total_rows, first_run)
                self._sync_target_table_options()
                self._reconcile_target_docs()

            # Built from the recorded phases rather than a fixed format, so the
            # breakdown always sums to the reported total — an optional phase
            # (e.g. the min_rows guard) would otherwise be counted but unnamed.
            t = self._phase_timings
            self.logger.info(
                "Loaded %d row(s) from %d file(s) in %.1fs total (%s)",
                total_rows,
                total_files,
                sum(t.values()),
                ", ".join(f"{name}: {dur:.1f}s" for name, dur in t.items()),
            )
            return [self._build_load_info_entry(loaded=total_rows)]

        except Exception as exc:
            from dlt_saga.pipelines.row_guard import MinRowsNotMetError

            # A tripped row guard is an expected outcome with a self-explanatory
            # message; it is still a real run failure, just not one a traceback
            # helps with. Matches the dlt-based path in BasePipeline.run.
            if not isinstance(exc, (ValueError, MinRowsNotMetError)):
                self.logger.error("Native load failed: %s", exc, exc_info=True)
            raise

    def extract_data(self) -> list:
        raise NotImplementedError(
            "NativeLoadPipeline overrides run() entirely; extract_data() is never called"
        )

    # ------------------------------------------------------------------
    # Init phase helpers
    # ------------------------------------------------------------------

    def _ensure_target_table(self) -> None:
        try:
            if self.destination.table_exists(self._schema, self.table_name):
                self._target_exists = True
                self.logger.debug("Target table %s already exists", self.table_name)
        except Exception as exc:
            self.logger.debug("Could not check target table existence: %s", exc)

    def _handle_full_refresh(self) -> None:
        self.logger.info(
            "Full refresh: dropping %s and clearing load state", self.table_name
        )
        try:
            # External Delta tables need DROP ... PURGE to also remove files at LOCATION.
            if self._target_location and hasattr(
                self.destination, "drop_table_external"
            ):
                self.destination.drop_table_external(self._schema, self.table_name)
            else:
                self.destination.drop_table(self._schema, self.table_name)
        except Exception as exc:
            self.logger.debug("Could not drop target (may not exist): %s", exc)

        try:
            self.state_manager.clear_pipeline_state(self.pipeline_name)
        except Exception as exc:
            self.logger.debug("Could not clear load state: %s", exc)

        self._target_exists = False

    def _sweep_orphan_ext_tables(self) -> None:
        """Drop leftover BigQuery external tables from prior crashes. No-op on Databricks.

        Only sweeps tables older than ``_ORPHAN_EXT_TABLE_MIN_AGE_HOURS``: the
        ``{table}__ext_%`` pattern also matches a *concurrent* run's live
        external table (names are per-run UUIDs), and an unconditional sweep
        would drop it mid-load. External tables are cheap metadata, so waiting
        out the age window before reclaiming a genuine orphan is the safe trade.
        """
        if not hasattr(self.destination, "list_tables_by_pattern"):
            return
        pattern = f"{self.table_name}__ext_%"
        try:
            names = self.destination.list_tables_by_pattern(
                self._staging_dataset,
                pattern,
                min_age_hours=_ORPHAN_EXT_TABLE_MIN_AGE_HOURS,
            )
        except Exception as exc:
            self.logger.debug("Orphan sweep: could not list staging dataset: %s", exc)
            return
        for name in names:
            try:
                self.destination.drop_table(self._staging_dataset, name)
                self.logger.info("Swept orphan external table %s", name)
            except Exception as exc:
                self.logger.debug("Could not drop orphan %s: %s", name, exc)

    # ------------------------------------------------------------------
    # Discovery
    # ------------------------------------------------------------------

    @property
    def _date_mode(self) -> bool:
        """True when filename_date_regex + filename_date_format are both set."""
        return bool(self.native_config.filename_date_regex)

    def _discover_new_files(self) -> dict:
        # Objects the pattern matched this run, before state dedup. Zero means
        # the pattern itself selected nothing, which is worth diagnosing;
        # "matched but already loaded" is the normal incremental steady state.
        self._matched_count = 0
        files = (
            self._discover_date_mode()
            if self._date_mode
            else self._discover_flat_mode()
        )
        if self._matched_count == 0:
            self._warn_if_pattern_too_shallow()
        return files

    def _warn_if_pattern_too_shallow(self) -> None:
        """Warn when nothing matched but files exist below ``source_uri``.

        ``file_pattern`` is matched against the path relative to ``source_uri``,
        so a pattern without ``**`` never reaches into subfolders. Without this
        probe that mistake is silent - the run just loads nothing. Only reached
        on a zero-match run, so the extra listing never costs a working
        pipeline anything.
        """
        matcher = PatternMatcher(self.native_config.file_pattern)
        if matcher.is_recursive:
            return

        widened = matcher.widened()
        try:
            nested = list(
                itertools.islice(
                    self.storage_client.list_files(
                        self.native_config.source_uri, widened
                    ),
                    3,
                )
            )
        except Exception as exc:
            self.logger.debug("Could not probe for files in subfolders: %s", exc)
            return

        if not nested:
            return

        self.logger.warning(
            "file_pattern %s matched no files under %s, but matching files exist in "
            "subfolders (e.g. %s). Patterns are matched against the path relative to "
            "source_uri, where '*' does not cross '/'. Use %s to recurse.",
            list(matcher.patterns),
            self.native_config.source_uri,
            ", ".join(obj.full_uri for obj in nested),
            widened,
        )

    def _discover_flat_mode(self) -> dict:
        """Full prefix listing, deduped against state log when incremental.

        Flat mode has no cursor to bound the dedup set on, so the *entire* load
        history for the pipeline is held in memory each run (and the full prefix
        is re-listed from storage). The dedup set uses compact ``load_id`` hashes
        rather than full source URIs to keep that footprint down, but it still
        grows with total history: for very large, ever-growing sources prefer
        date mode (``filename_date_regex``), whose cursor window bounds both the
        listing and the dedup set.
        """
        if self._incremental:
            loaded = self.state_manager.get_loaded_load_ids(self.pipeline_name)
        else:
            loaded = set()
        new_files = []
        for obj in self.storage_client.list_files(
            self.native_config.source_uri,
            self.native_config.file_pattern,
        ):
            self._matched_count += 1
            load_id = make_load_id(self.pipeline_name, obj.full_uri, obj.generation)
            if load_id not in loaded:
                new_files.append(obj)
        return {None: new_files}

    def _discover_date_mode(self) -> dict:
        """Date-based discovery: group files by extracted date value."""
        cursor_re = re.compile(self.native_config.filename_date_regex)
        cursor_fmt = self.native_config.filename_date_format

        last_cursor_str = (
            self.state_manager.get_last_cursor(self.pipeline_name)
            if self._incremental
            else None
        )

        files_by_cursor: dict = {}

        # Plan the scan first, so the dedup set can be pruned to match the scan's
        # actual restriction. Pruning the dedup set to the lookback window while
        # the scan silently falls back to a full listing (e.g. abfss:// sources,
        # or whenever a start_offset can't be computed) would re-load every file
        # older than the window on every run.
        if self._incremental and self.native_config.partition_prefix_pattern:
            # Partition-pruned listing: one list_files call per date partition,
            # bounded to [cursor - lookback, today]. With no cursor and no
            # initial_value (first run) there is no lower bound to walk from, so
            # _build_partition_uris falls back to a full prefix listing (all
            # history) — the scan is then unrestricted and the dedup set must
            # not be pruned.
            uris_to_scan = self._build_partition_uris(last_cursor_str, cursor_fmt)  # type: ignore[arg-type]
            scan_restricted = bool(last_cursor_str or self.native_config.initial_value)
        elif self._incremental:
            start_offset = self._compute_gcs_start_offset(last_cursor_str, cursor_fmt)  # type: ignore[arg-type]
            uris_to_scan = [(self.native_config.source_uri, start_offset)]
            scan_restricted = start_offset is not None
        else:
            uris_to_scan = [(self.native_config.source_uri, None)]
            scan_restricted = False

        if self._incremental:
            # Only prune the dedup set when the scan itself is restricted to the
            # lookback window; otherwise read the full dedup set so files outside
            # the window are still recognised as already loaded.
            cursor_min = (
                self._cursor_lookback_str(last_cursor_str, cursor_fmt)
                if (scan_restricted and last_cursor_str)
                else None
            )
            loaded = self.state_manager.get_loaded_uri_generations(
                self.pipeline_name, cursor_min=cursor_min
            )
        else:
            loaded = set()

        for obj in self._list_scan_uris(uris_to_scan):
            self._matched_count += 1
            if (obj.full_uri, obj.generation) in loaded:
                continue
            # Match cursor on the full path for partition patterns, basename for flat
            match_target = (
                obj.full_uri
                if self.native_config.partition_prefix_pattern
                else obj.full_uri.rsplit("/", 1)[-1]
            )
            m = cursor_re.search(match_target)
            if not m:
                self.logger.debug(
                    "File %r does not match filename_date_regex, skipping",
                    obj.full_uri,
                )
                continue
            cursor_val = m.group(1)
            files_by_cursor.setdefault(cursor_val, []).append(obj)

        # Sort cursor groups chronologically
        sorted_keys = sorted(files_by_cursor.keys())
        return {k: files_by_cursor[k] for k in sorted_keys}

    def _list_scan_uris(self, uris_to_scan: list) -> Iterator["StorageObject"]:
        """Yield every object under each ``(uri, start_offset)`` scan, in scan order.

        A partition walk issues one listing per date (or hour) partition, and
        over a long backfill those round-trips dominate discovery, so they run
        in parallel when the storage client supports it. Objects are yielded in
        the same order a sequential scan would produce.
        """

        def list_one(scan: tuple) -> list:
            uri, start_offset = scan
            return list(
                self.storage_client.list_files(
                    uri, self.native_config.file_pattern, start_offset=start_offset
                )
            )

        if len(uris_to_scan) < 2 or not self.storage_client.supports_concurrent_listing:
            for uri, start_offset in uris_to_scan:
                yield from self.storage_client.list_files(
                    uri, self.native_config.file_pattern, start_offset=start_offset
                )
            return

        with ThreadPoolExecutor(
            max_workers=_LIST_CONCURRENCY, thread_name_prefix="native-load-list"
        ) as pool:
            for objects in pool.map(list_one, uris_to_scan):
                yield from objects

    def _effective_first_run_cursor(
        self, last_cursor_str: Optional[str]
    ) -> Optional[str]:
        """Return ``last_cursor_str``, falling back to ``initial_value`` on first run.

        On the first run no state-log entry exists for this pipeline, so
        ``last_cursor_str`` is ``None``. When the user has configured an
        ``initial_value`` to seed a historical backfill, return it instead so
        the partition walk / GCS start_offset starts from that date.

        Once the state log has any entry for this pipeline, ``last_cursor_str``
        is non-empty and wins — ``initial_value`` is effectively ignored after
        the first successful run.
        """
        if last_cursor_str:
            return last_cursor_str
        return self.native_config.initial_value

    def _compute_gcs_start_offset(
        self, last_cursor_str: Optional[str], cursor_fmt: str
    ) -> Optional[str]:
        """Compute a GCS-style lexicographic start_offset from the last cursor."""
        seed = self._effective_first_run_cursor(last_cursor_str)
        if not seed:
            return None
        filename_prefix = self._resolve_date_filename_prefix()
        if filename_prefix is None:
            return None
        try:
            last_dt = datetime.strptime(seed, cursor_fmt)
            lookback_dt = last_dt - timedelta(
                days=self.native_config.date_lookback_days
            )
            offset_str = lookback_dt.strftime(cursor_fmt)
            uri_path = self.native_config.source_uri
            if uri_path.startswith("gs://"):
                bucket_and_prefix = uri_path[5:]
                _, prefix = (bucket_and_prefix.split("/", 1) + [""])[:2]
                return prefix + filename_prefix + offset_str
        except Exception as exc:
            self.logger.debug("Could not compute date start_offset: %s", exc)
        return None

    def _build_partition_uris(
        self, last_cursor_str: Optional[str], cursor_fmt: str
    ) -> list:
        """Build (uri, None) pairs for each relevant date partition.

        Walks dates from the effective cursor - lookback_days to today and
        formats them through partition_prefix_pattern. Tokens: {year}, {month},
        {day}, {hour}. When {hour} is present, all 24 hours are emitted per day.

        On the first run the effective cursor is ``initial_value`` (if set).
        With no cursor and no ``initial_value`` there is no lower bound to walk
        from — walking from today would silently skip every historical
        partition, so this returns a single full-prefix listing to load all
        history instead. Partitions that don't exist in the bucket walk produce
        no files — extra dates are harmless, just slower.
        """
        pattern = self.native_config.partition_prefix_pattern
        source_uri = self.native_config.source_uri
        today = datetime.now(timezone.utc).date()
        seed = self._effective_first_run_cursor(last_cursor_str)

        if not seed:
            # First run, no cursor and no initial_value: scan the full prefix so
            # all history is loaded rather than only today's partition. The
            # caller marks this scan unrestricted so the dedup set isn't pruned.
            return [(source_uri, None)]

        try:
            seed_dt = datetime.strptime(seed, cursor_fmt)
            start_date = (
                seed_dt - timedelta(days=self.native_config.date_lookback_days)
            ).date()
        except Exception:
            start_date = today

        results = []
        d = start_date
        while d <= today:
            if "{hour}" in pattern:
                for hour in range(24):
                    prefix = (
                        pattern.replace("{year}", f"{d.year:04d}")
                        .replace("{month}", f"{d.month:02d}")
                        .replace("{day}", f"{d.day:02d}")
                        .replace("{hour}", f"{hour:02d}")
                    )
                    results.append((source_uri + prefix, None))
            else:
                prefix = (
                    pattern.replace("{year}", f"{d.year:04d}")
                    .replace("{month}", f"{d.month:02d}")
                    .replace("{day}", f"{d.day:02d}")
                )
                results.append((source_uri + prefix, None))
            d += timedelta(days=1)

        return results

    def _cursor_lookback_str(self, last_cursor: str, fmt: str) -> Optional[str]:
        try:
            dt = datetime.strptime(last_cursor, fmt)
            back = dt - timedelta(days=self.native_config.date_lookback_days)
            if self.native_config.partition_prefix_pattern:
                # The partition walk lists whole days from the start of
                # (cursor - lookback), so the dedup lower bound must be that day's
                # midnight too. Keeping the cursor's time-of-day here would exclude
                # files earlier in that day (a sub-day cursor like an hourly run=
                # timestamp), so they'd be re-listed by the scan yet fall below the
                # dedup window and reload on every run.
                back = back.replace(hour=0, minute=0, second=0, microsecond=0)
            return back.strftime(fmt)
        except Exception:
            return None

    def _resolve_date_filename_prefix(self) -> Optional[str]:
        """Return the literal prefix before the date group in file basenames."""
        if self.native_config.date_filename_prefix is not None:
            return self.native_config.date_filename_prefix

        date_re = re.compile(self.native_config.filename_date_regex)
        # islice stops after 50 items instead of materializing the full listing
        # (which can be very large) just to inspect the first few basenames.
        blobs = itertools.islice(
            self.storage_client.list_files(
                self.native_config.source_uri,
                self.native_config.file_pattern,
            ),
            50,
        )

        for blob in blobs:
            basename = blob.full_uri.rsplit("/", 1)[-1]
            m = date_re.search(basename)
            if m:
                return basename[: m.start(1)]

        self.logger.warning(
            "Could not auto-detect date_filename_prefix from the first 50 blobs. "
            "Falling back to full listing (no start_offset optimisation)."
        )
        return None

    # ------------------------------------------------------------------
    # Load phase
    # ------------------------------------------------------------------

    def _ensure_staging_schema(self) -> None:
        """Ensure the staging dataset exists (destination-region loads only).

        Only destinations that stage native_load through a separate schema
        (BigQuery, which materializes external tables there before the INSERT)
        need this. Databricks COPY INTO loads straight into the target, so
        creating a staging schema for it just leaves an unused empty schema.

        The Omni-region staging dataset for S3 is created lazily by the
        destination in the Omni region; creating it here would place it in the
        destination region, which is wrong for the S3 external table.
        """
        if self.native_config.is_s3:
            return
        if not self.destination.native_load_uses_staging_schema():
            return
        self.destination.ensure_schema_exists(self._staging_dataset)

    def _load_files(self, files_by_cursor: dict) -> int:
        flat: list = [(f, cv) for cv, files in files_by_cursor.items() for f in files]
        if not flat:
            return 0

        concurrent = (
            self.destination.supports_concurrent_native_load()
            and self.native_config.load_concurrency > 1
        )
        # The chunk that creates the target (or, under replace, rewrites it)
        # runs alone; every other chunk appends to it. When the target already
        # exists, no chunk creates it and all of them can run at once.
        creates_target = not self._target_exists

        concurrency = self.native_config.load_concurrency if concurrent else 1
        chunks: Optional[list] = None
        if concurrent and creates_target and self._schema_fixed_per_file():
            # Bounded like any chunk: by load_batch_size, and by the byte cap
            # through _build_chunks.
            seed_files = min(_SEED_CHUNK_FILES, self.native_config.load_batch_size)
            seed = self._build_chunks(flat[:seed_files])[0]
            remainder_chunks = self._build_chunks(flat[len(seed) :], concurrency)
            # Only worth it when the remainder splits into chunks that can run
            # alongside each other.
            if len(remainder_chunks) > 1:
                chunks = [seed] + remainder_chunks
        if chunks is None:
            chunks = self._build_chunks(flat, concurrency, lead_alone=creates_target)
        numbered = list(enumerate(chunks, start=1))
        lead, rest = (numbered[:1], numbered[1:]) if creates_target else ([], numbered)

        concurrency = min(concurrency, len(rest))
        self.logger.info(
            "Loading %d file(s) in %d chunk(s)%s",
            sum(len(c) for c in chunks),
            len(chunks),
            f", up to {concurrency} at a time" if concurrency > 1 else "",
        )

        total_rows = 0
        for chunk_num, chunk in lead:
            total_rows += self._load_chunk(chunk, chunk_num, len(chunks))
        if concurrency <= 1:
            for chunk_num, chunk in rest:
                total_rows += self._load_chunk(chunk, chunk_num, len(chunks))
            return total_rows
        return total_rows + self._load_chunks_concurrently(
            rest, len(chunks), concurrency
        )

    def _schema_fixed_per_file(self) -> bool:
        """Whether a few files give the target the same column types as all of them.

        Self-describing formats carry their schema in every file, and an
        explicit external schema (headerless CSV) comes from config. CSV/JSONL
        autodetect samples the files it is given, so a small sample can infer
        different types.
        """
        return (
            self.native_config.file_type in SELF_DESCRIBING_FILE_TYPES
            or self._external_schema is not None
        )

    def _load_chunks_concurrently(
        self, numbered_chunks: list, total_chunks: int, concurrency: int
    ) -> int:
        """Load ``(chunk_num, chunk)`` pairs on a thread pool.

        The first failure cancels the chunks not yet started. Those already
        running are waited for, so each records its own outcome in the load
        state before the error is raised.
        """
        total_rows = 0
        failure: Optional[BaseException] = None
        with ThreadPoolExecutor(
            max_workers=concurrency, thread_name_prefix="native-load"
        ) as pool:
            # Each chunk runs under a copy of this thread's context, so the
            # log context (and the job labels read from it) names the
            # pipeline on the pool threads too. One copy per task: a context
            # can't be entered by two threads at once.
            futures = [
                pool.submit(
                    contextvars.copy_context().run,
                    self._load_chunk,
                    chunk,
                    chunk_num,
                    total_chunks,
                )
                for chunk_num, chunk in numbered_chunks
            ]
            try:
                for future in as_completed(futures):
                    total_rows += future.result()
            except BaseException as exc:
                failure = exc
                for future in futures:
                    future.cancel()
        if failure is None:
            return total_rows

        # The first failure is raised (and logged by run()); chunks that were
        # already running can fail too, and this is their only record.
        for (chunk_num, _), future in zip(numbered_chunks, futures):
            if future.cancelled():
                continue
            other = future.exception()
            if other is not None and other is not failure:
                self.logger.error(
                    "Chunk %d/%d also failed: %s", chunk_num, total_chunks, other
                )
        raise failure

    def _build_chunks(
        self, flat: list, concurrency: int = 1, lead_alone: bool = False
    ) -> list:
        """Split discovered files into load chunks.

        Chunks are bounded by ``load_batch_size`` (file count) and, for
        cross-cloud S3 loads, additionally by cumulative file size
        (``load_batch_bytes``) so each cross-cloud transfer stays under
        BigQuery's 60 GiB per-statement result cap. Sizes come from listing; the
        cap is on uncompressed result bytes we can't know, so the default errs
        low (see NativeLoadConfig.load_batch_bytes).

        The files are spread evenly over the fewest chunks those bounds allow,
        rather than filling each chunk to the bound and leaving a small
        remainder. The byte cap stays a hard limit, so files of uneven size can
        still split a chunk early.

        With ``concurrency`` > 1 the count is raised to the next multiple of it
        (plus one when ``lead_alone``: the first chunk then runs by itself), so
        every wave of parallel chunks is full and a load below
        ``load_batch_size`` still runs in parallel — but never into chunks
        smaller than ``_MIN_PARALLEL_CHUNK_FILES`` (or ``load_batch_size``, if
        that is smaller), where per-chunk overhead outweighs the parallelism.
        """
        batch = self.native_config.load_batch_size
        byte_cap = (
            self.native_config.resolved_load_batch_bytes
            if self.native_config.is_s3
            else None
        )

        chunk_count = -(-len(flat) // batch)
        if byte_cap is not None:
            total_bytes = sum(f.size for f, _ in flat)
            chunk_count = max(chunk_count, -(-total_bytes // byte_cap))
        chunk_count = max(chunk_count, 1)
        if concurrency > 1:
            min_files = min(_MIN_PARALLEL_CHUNK_FILES, batch)
            lead = 1 if lead_alone else 0
            waves = -(-max(chunk_count - lead, 1) // concurrency)
            filled = lead + waves * concurrency
            chunk_count = max(chunk_count, min(filled, len(flat) // min_files))
        base, extra = divmod(len(flat), chunk_count)

        chunks: list = []
        current: list = []
        current_bytes = 0
        for item in flat:
            f = item[0]
            quota = base + 1 if len(chunks) < extra else base
            if current and (
                len(current) >= quota
                or (byte_cap is not None and current_bytes + f.size > byte_cap)
            ):
                chunks.append(current)
                current = []
                current_bytes = 0
            if byte_cap is not None and not current and f.size > byte_cap:
                self.logger.warning(
                    "Single file %s (%d bytes) exceeds load_batch_bytes (%d); "
                    "loading it alone. If the cross-cloud transfer hits the 60 GiB "
                    "result cap, split the source file.",
                    f.full_uri,
                    f.size,
                    byte_cap,
                )
            current.append(item)
            current_bytes += f.size
        if current:
            chunks.append(current)
        return chunks

    def _resolve_min_rows(self) -> Optional[int]:
        """Read and validate ``min_rows`` from the pipeline config.

        This adapter bypasses ``BasePipeline.__init__`` and so never builds a
        :class:`~dlt_saga.pipelines.target.config.TargetConfig`; the key is read
        straight off the config dict. Validation mirrors ``TargetConfig``'s so
        the same YAML is accepted or rejected identically on both paths.

        Returns:
            The configured threshold, or ``None`` when unset.

        Raises:
            ValueError: If the value is not a positive integer.
        """
        value = self.config_dict.get("min_rows")
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"min_rows must be a positive integer, got {value!r}")
        if value < 1:
            raise ValueError(
                f"min_rows must be >= 1, got {value}. Omit the key to disable "
                "the guard."
            )
        if self.context.full_refresh:
            # --full-refresh drops the target during init, before discovery has
            # anything to count — so by the time the guard could run, the data
            # it would protect is already gone. It stays a warning rather than a
            # hard error because --full-refresh is an explicit, confirmed
            # "rebuild from scratch"; the guard exists for unattended runs.
            self.logger.warning(
                "min_rows=%d is not enforced under --full-refresh: the target is "
                "dropped before the row count can be taken.",
                value,
            )
        return value

    def _enforce_min_rows(self, files_by_cursor: dict) -> None:
        """Abort before loading when the source carries fewer rows than ``min_rows``.

        Counts the **whole** discovered file set in one pass rather than per
        chunk. Chunking is an implementation detail of how the load is split:
        with ``replace``, chunk 1 issues the ``CREATE OR REPLACE TABLE`` and the
        rest are ``INSERT``s, so a per-chunk check would compare chunk 1 against
        a threshold meant for the entire run and, worse, would only notice on
        chunk 2 — after the target had already been rewritten.

        The count runs only when ``min_rows`` is configured, so an unguarded
        pipeline pays nothing.

        Args:
            files_by_cursor: Discovered files, keyed by cursor value.

        Raises:
            MinRowsNotMetError: If the source carries too few rows.
            ValueError: If ``min_rows`` is set but this destination cannot
                pre-count — silently skipping would leave the pipeline
                unguarded while its config says otherwise.
        """
        min_rows = self._min_rows
        if not min_rows:
            return

        if not self.destination.supports_native_load_precount():
            raise ValueError(
                f"min_rows is set on {self.pipeline_name}, but the "
                f"{self.context.get_destination_type()} destination cannot count "
                "native_load source rows before writing, so the guard cannot be "
                "honored. Remove min_rows, or load this source through a "
                "dlt-based adapter where the guard is supported."
            )

        flat = [(f, cv) for cv, files in files_by_cursor.items() for f in files]
        # Counted in chunks bounded like the load's: a single external table
        # over every discovered URI would exceed the per-statement source-URI
        # limit that load_batch_size exists to respect, and this adapter is
        # built for file counts well past it. The counts run one at a time, so
        # this takes the fewest chunks rather than the load's parallel split.
        # Every chunk is counted before any chunk is loaded, which is the
        # property that matters — chunking the count does not weaken it.
        chunks = self._build_chunks(flat)
        row_count = 0
        with self._phase("guard"):
            for chunk_num, chunk in enumerate(chunks, start=1):
                uris = [f.full_uri for f, _ in chunk]
                row_count += self.destination.native_load_count_rows(
                    self._build_spec(
                        uris,
                        f"min_rows pre-count {chunk_num}/{len(chunks)} "
                        f"({len(uris)} file(s))",
                    )
                )
                # The threshold is a floor, so an exact total is not needed once
                # it is cleared — stop early rather than scanning the remaining
                # chunks. A healthy run over a large source usually pays for one
                # chunk; only a run that is actually short pays for all of them.
                if row_count >= min_rows:
                    break

        uris_total = len(flat)
        if row_count < min_rows:
            from dlt_saga.pipelines.row_guard import MinRowsNotMetError

            raise MinRowsNotMetError(
                f"{self.pipeline_name} matched {uris_total} file(s) carrying "
                f"{row_count} row(s), below the configured min_rows={min_rows}. "
                f"Nothing was written, so {self._schema}.{self.table_name} is "
                "unchanged. Check the source location and file_pattern before "
                "re-running."
            )

        # ">=" rather than an exact total: counting stops as soon as the floor is
        # cleared, so the number reported is a lower bound, not the row count.
        self.logger.info(
            "Row guard passed: >= %d row(s) across %d file(s) (min_rows=%d)",
            row_count,
            uris_total,
            min_rows,
        )

    def _build_spec(self, uris: list, chunk_label: str) -> "NativeLoadSpec":
        """Build the NativeLoadSpec for a set of source URIs.

        Shared by the load path and the ``min_rows`` pre-count so the count is
        taken over exactly what the load would read, with the same filters — a
        count built independently would drift from the load it is guarding.

        Args:
            uris: Full source URIs this spec covers.
            chunk_label: Human-readable label used in destination logging.

        Returns:
            A :class:`~dlt_saga.destinations.base.NativeLoadSpec`.
        """
        from dlt_saga.destinations.base import NativeLoadSpec

        return NativeLoadSpec(
            target_schema=self._schema,
            target_table=self.table_name,
            source_uris=uris,
            file_type=self.native_config.file_type,
            autodetect_schema=self.native_config.autodetect_schema,
            derived_columns=self._derived_columns(),
            target_exists=self._target_exists,
            partition_column=self.config_dict.get("partition_column"),
            cluster_columns=self.config_dict.get("cluster_columns"),
            format_options=self._build_format_options(),
            staging_dataset=self._staging_dataset,
            chunk_label=chunk_label,
            write_disposition="replace" if self._is_replace else "append",
            incremental=self._incremental,
            column_hints=self._column_hints,
            target_location=self._target_location,
            table_format=self.native_config.table_format,
            filters=self._filters,
            omni_location=(
                self.native_config.omni_location if self.native_config.is_s3 else None
            ),
            external_schema=self._external_schema,
            source_connection=(
                self.native_config.source_connection
                if self.native_config.is_s3
                else None
            ),
            # Fallback FROM prefix for Databricks COPY INTO when a chunk's files
            # span multiple directories.
            source_uri_root=self.native_config.source_uri,
        )

    def _load_chunk(self, chunk: list, chunk_num: int, total_chunks: int) -> int:
        files = [f for f, _ in chunk]
        uris = [f.full_uri for f in files]
        rows_for_log = [(f.full_uri, cv, f.generation) for f, cv in chunk]

        if self._incremental:
            load_ids, started_at = self.state_manager.record_loads_started_bulk(
                self.pipeline_name, rows_for_log
            )
        else:
            load_ids = [None] * len(files)
            started_at = None

        chunk_label = self._format_chunk_label(chunk, chunk_num, total_chunks)
        self.logger.info(chunk_label)

        spec = self._build_spec(uris, chunk_label)

        try:
            result = self.destination.native_load_chunk(spec)
        except Exception as exc:
            if self._incremental:
                self.state_manager.record_loads_failed_bulk(
                    pipeline_name=self.pipeline_name,
                    rows=rows_for_log,
                    load_ids=load_ids,
                    error=str(exc)[:4000],
                    started_at=started_at,
                )
            raise

        self._target_exists = True

        if self._incremental:
            size_by_load_id = {load_id: f.size for f, load_id in zip(files, load_ids)}
            loaded_rows_by_load_id = {
                load_id: int(result.rows_by_uri.get(f.full_uri, 0))
                for f, load_id in zip(files, load_ids)
            }
            try:
                self.state_manager.record_loads_success_bulk(
                    pipeline_name=self.pipeline_name,
                    rows=rows_for_log,
                    load_ids=load_ids,
                    job_id=result.job_id,
                    size_bytes_by_load_id=size_by_load_id,
                    loaded_rows_by_load_id=loaded_rows_by_load_id,
                    started_at=started_at,
                )
            except Exception as exc:
                # The warehouse load succeeded — never mark these loads as
                # failed, that would re-load and duplicate data on retry.
                # The 'started' rows already inserted by record_loads_started_bulk
                # protect against duplicates for STALE_HOURS (24h); after that
                # window the files will be re-loaded, so the operator must
                # repair the state log manually if recovery takes longer.
                self.logger.error(
                    "Warehouse load succeeded but failed to record success "
                    "state for %d file(s). The state log shows them as "
                    "'started'; they will be skipped on retries within the "
                    "staleness window (24h) but re-loaded after that. "
                    "Repair the state log manually if needed: %s",
                    len(files),
                    exc,
                )
                raise

        return result.rows_loaded

    # ------------------------------------------------------------------
    # Derived columns
    # ------------------------------------------------------------------

    def _derived_columns(self) -> list:
        from dlt_saga.destinations.base import DerivedColumn

        file_name_expr = self.destination.native_load_file_name_expr()
        cols = [
            DerivedColumn(
                name=self._INGESTED_AT_COLUMN,
                sql_expr=f"TIMESTAMP '{self.destination.escape_string_literal(self._ingest_time_iso)}'",
                sql_type=self.destination.type_name("timestamp"),
            )
        ]
        if self.native_config.include_file_metadata:
            cols.append(
                DerivedColumn(
                    name=self._FILE_NAME_COLUMN,
                    sql_expr=file_name_expr,
                    sql_type=self.destination.type_name("string"),
                )
            )
            if (
                self.native_config.filename_date_regex
                and self.native_config.filename_date_format
            ):
                regex = self.destination.escape_string_literal(
                    self.native_config.filename_date_regex
                )
                fmt = self.destination.escape_string_literal(
                    self.native_config.filename_date_format
                )
                cols.append(
                    DerivedColumn(
                        name=self._FILE_DATE_COLUMN,
                        sql_expr=self.destination.parse_filename_timestamp_expr(
                            file_name_expr, regex, fmt
                        ),
                        sql_type=self.destination.type_name("timestamp"),
                    )
                )
        return cols

    def _parse_filters(self) -> list:
        """Parse declarative ``filters:`` from config for SQL pushdown."""
        from dlt_saga.utility.filters import parse_filters

        return parse_filters(
            self.config_dict.get("filters"), context=self.pipeline_name
        )

    def _build_column_hints(self) -> dict:
        """Resolve config.columns to {normalized_col_name_lower: bq_sql_type}.

        Keys are normalized via dlt snake_case so both raw and normalized names
        in the config resolve to the same key.  Values are destination SQL types.

        Raises:
            ValueError: If two distinct raw column names normalize to the same
                key (e.g. ``OrderDate`` and ``order_date``) — silently keeping
                only the last one would drop a type hint without any signal.
        """
        raw_columns = self.native_config.columns
        if not raw_columns:
            return {}

        hints: dict = {}
        source_for_key: dict = {}
        for col_name, col_def in raw_columns.items():
            if not isinstance(col_def, dict):
                continue
            data_type = col_def.get("data_type", "")
            if not data_type:
                continue
            norm_key = normalize_identifier(col_name).lower()
            if norm_key in source_for_key and source_for_key[norm_key] != col_name:
                raise ValueError(
                    f"Column hint collision: {source_for_key[norm_key]!r} and "
                    f"{col_name!r} both normalize to {norm_key!r}. Use a single "
                    "canonical name in the columns: block."
                )
            source_for_key[norm_key] = col_name
            hints[norm_key] = self.destination.dlt_type_to_native(str(data_type))
        return hints

    def _build_external_schema(self) -> Optional[list]:
        """Ordered all-STRING external-table schema for headerless CSV/TSV.

        Returns a positional ``[(normalized_name, "STRING"), ...]`` list built
        from ``columns:`` (in file order) when the source is CSV with autodetect
        off. The external table reads every field as STRING (never parse-fails on
        headerless data); SAFE_CAST in the load SELECT — driven by column_hints —
        converts to the declared target types. Returns None otherwise (autodetect
        or non-CSV), leaving discovery to infer the schema.
        """
        cfg = self.native_config
        if cfg.file_type != "csv" or cfg.autodetect_schema or not cfg.columns:
            return None
        return [(normalize_identifier(name), "STRING") for name in cfg.columns]

    def _build_format_options(self) -> dict:
        opts: dict = {}
        if self.native_config.file_type == "csv":
            opts.update(self._build_csv_format_options())
        if self.native_config.max_bad_records:
            opts["max_bad_records"] = self.native_config.max_bad_records
        if self.native_config.ignore_unknown_values:
            opts["ignore_unknown_values"] = self.native_config.ignore_unknown_values
        return opts

    def _build_csv_format_options(self) -> dict:
        cfg = self.native_config
        opts: dict = {}
        if cfg.csv_separator:
            opts["field_delimiter"] = cfg.csv_separator
        if cfg.csv_skip_leading_rows:
            opts["skip_leading_rows"] = cfg.csv_skip_leading_rows
        if cfg.csv_quote_character is not None:
            # Empty string is meaningful: it disables quoting entirely (required
            # for headerless TSV whose fields contain raw, unescaped quotes, e.g.
            # JSON columns). Distinguish "" (disable) from None (unset → default).
            opts["quote_character"] = cfg.csv_quote_character
        if cfg.csv_null_marker:
            opts["null_marker"] = cfg.csv_null_marker
        if cfg.encoding:
            opts["encoding"] = cfg.encoding
        if cfg.csv_allow_quoted_newlines:
            opts["allow_quoted_newlines"] = True
        if cfg.csv_allow_jagged_rows:
            opts["allow_jagged_rows"] = True
        if cfg.csv_preserve_ascii_control_characters:
            opts["preserve_ascii_control_characters"] = True
        return opts

    # ------------------------------------------------------------------
    # Finalize helpers
    # ------------------------------------------------------------------

    def _write_load_info(self, total_rows: int, first_run: bool) -> None:
        started = datetime.fromisoformat(self._ingest_time_iso)
        finished = datetime.now(timezone.utc)
        record = {
            "pipeline_name": self.pipeline_name,
            "destination_name": (
                self.destination.config.__class__.__name__.lower().replace(
                    "destinationconfig", ""
                )
            ),
            "destination_type": self.context.get_destination_type(),
            "dataset_name": self._schema,
            "table_name": self.table_name,
            "row_count": total_rows,
            "started_at": started,
            "finished_at": finished,
            "first_run": first_run,
            "saved_at": finished.isoformat(),
        }
        try:
            self.destination.save_load_info(self._schema, [record])
        except Exception as exc:
            self.logger.warning(
                "Failed to write _saga_load_info: %s; "
                "run will not appear in `saga report`",
                exc,
            )

    def _sync_target_table_options(self) -> None:
        """Reconcile destination-level table options (e.g. partition_expiration_days).

        Named distinctly from BasePipeline._sync_destination_table_options (which
        takes a list of loaded tables) because native_load operates on a single
        known target table — the override would otherwise have an incompatible
        signature.

        Best-effort: never fail a successful load if the post-load ALTER fails.
        """
        try:
            self.destination.sync_table_options(self._schema, self.table_name)
        except Exception as exc:
            self.logger.warning(
                "Failed to sync destination table options for %s.%s: %s",
                self._schema,
                self.table_name,
                exc,
            )

    def _reconcile_target_docs(self) -> None:
        """Write the configured descriptions/classification onto the target table.

        The target is created by native DDL rather than dlt, so this reconcile is
        its only source of docs. Best-effort, like the dlt-based path.
        """
        target_config = TargetConfig(
            columns=self.config_dict.get("columns"),
            description=self.config_dict.get("description"),
            classification=self.config_dict.get("classification"),
            persist_docs=self.config_dict.get("persist_docs"),
        )
        self._reconcile_table_docs(
            self._schema,
            target_config,
            target_config.resolve_table_description(self._generated_description()),
        )

    def _generated_description(self) -> str:
        """Table description used when none is configured: the files loaded."""
        source_uri = self.native_config.source_uri
        # file_pattern is relative to each partition folder the walk lists.
        if (
            self._date_mode
            and self._incremental
            and self.native_config.partition_prefix_pattern
        ):
            source_uri += self.native_config.partition_prefix_pattern
        source_uri = source_uri.rstrip("/")
        pattern = self.native_config.file_pattern
        patterns = [pattern] if isinstance(pattern, str) else list(pattern or [])
        locations = ", ".join(f"{source_uri}/{p}" for p in patterns) or source_uri
        return f"Data from {locations} ({self.native_config.file_type})"

    def _build_load_info_entry(self, loaded: int) -> dict:
        t = self._phase_timings
        return {
            "pipeline": {"pipeline_name": self.pipeline_name},
            "destination_name": self.destination.config.__class__.__name__.lower().replace(
                "destinationconfig", ""
            ),
            "dataset_name": self._schema,
            "total_pipeline_duration": sum(t.values()),
            "initialization_duration": t.get("init", 0),
            "extraction_duration": t.get("discover", 0),
            "load_duration": t.get("load", 0),
            "finalize_duration": t.get("finalize", 0),
            "row_counts": {self.table_name: loaded} if loaded else {},
        }

    # ------------------------------------------------------------------
    # Utility
    # ------------------------------------------------------------------

    def _validate_uri_scheme_against_destination(self) -> None:
        uri = self.native_config.source_uri
        scheme = uri.split("://")[0] if "://" in uri else ""
        supported = self.destination.supported_native_load_uri_schemes()
        if scheme not in supported:
            raise ValueError(
                f"Source URI scheme {scheme!r} is not supported by destination "
                f"{self.context.get_destination_type()!r}. Supported: {supported}"
            )

    def _validate_load_batch_size_against_destination(self) -> None:
        limit = self.destination.native_load_max_files_per_chunk()
        batch = self.native_config.load_batch_size
        if limit is not None and batch > limit:
            raise ValueError(
                f"load_batch_size={batch} exceeds the {limit} files the "
                f"{self.context.get_destination_type()!r} destination can load in "
                f"one statement. Set load_batch_size to {limit} or less."
            )

    def _validate_databricks_only_fields(self) -> None:
        """Raise early for Databricks-only fields set on a non-Databricks destination."""
        is_databricks = self.destination.__class__.__name__ == "DatabricksDestination"
        if self.native_config.target_location and not is_databricks:
            raise ValueError(
                "target_location only applies to Databricks targets. "
                "Remove it from the config or switch to destination_type: databricks."
            )
        if self.native_config.table_format != "delta" and not is_databricks:
            raise ValueError(
                f"table_format={self.native_config.table_format!r} only applies to "
                "Databricks targets. Remove it or switch to destination_type: databricks."
            )
        if is_databricks:
            fmt = self.native_config.table_format
            if fmt == "iceberg" and self.config_dict.get("cluster_columns"):
                raise ValueError(
                    "Liquid Clustering (cluster_columns) is Delta-only. "
                    "Use partition_column for Iceberg, or switch to "
                    "table_format: delta_uniform to keep clustering."
                )

    def _resolve_target_location(self) -> Optional[str]:
        """Resolve the external-table LOCATION for Databricks targets.

        Priority:
        1. Explicit per-pipeline ``target_location`` config field.
        2. Custom ``naming_module.generate_target_location()`` hook
           (mirrors ``generate_schema_name`` / ``generate_table_name``).
        3. ``default_generate_target_location()`` — framework default that
           returns ``<storage_root>/<group>/<table>/`` or ``None`` when no
           ``storage_root`` is configured (caller falls back to managed UC).
        """
        is_databricks = self.destination.__class__.__name__ == "DatabricksDestination"
        if not is_databricks:
            return None

        if self.native_config.target_location:
            return self.native_config.target_location

        storage_root = getattr(self.destination.config, "storage_root", None)

        hook_result = self._invoke_target_location_hook(storage_root)
        if hook_result:
            return hook_result

        from dlt_saga.pipeline_config import default_generate_target_location
        from dlt_saga.utility.naming import get_environment

        return default_generate_target_location(
            self._get_naming_segments(),
            get_environment(),
            storage_root,
            pipeline_group=self.config_dict.get("pipeline_group") or None,
            table_name=self.table_name,
        )

    def _invoke_target_location_hook(
        self, storage_root: Optional[str]
    ) -> Optional[str]:
        """Call ``naming_module.generate_target_location()`` if defined.

        Returns the hook's return value, or ``None`` if no naming module is
        configured, the function is missing, or the hook returns ``None``.
        Errors are caught and logged at debug level so a buggy hook doesn't
        abort the load — the caller falls back to the framework default.
        """
        try:
            from dlt_saga.pipeline_config.naming import call_hook, load_naming_module
            from dlt_saga.project_config import get_project_config
            from dlt_saga.utility.naming import get_environment

            project_config = get_project_config()
            module = load_naming_module({"naming_module": project_config.naming_module})
            if not module or not hasattr(module, "generate_target_location"):
                return None

            return call_hook(
                module.generate_target_location,
                self._get_naming_segments(),
                get_environment(),
                storage_root,
                layer="ingest",
                schema=self.config_dict.get("schema_name"),
                table=self.table_name,
            )
        except Exception as exc:
            self.logger.debug(
                "naming_module.generate_target_location() raised: %s", exc
            )
            return None

    def _get_naming_segments(self) -> list:
        """Return the identifier segments fed to the naming module.

        For file-based configs, derives ``[group, sub_1, ..., name]`` from
        ``config_path`` (extension stripped). For other config sources that
        don't expose a path, falls back to ``[pipeline_group, base_table_name]``
        — enough to keep the naming defaults working without coupling to a
        specific source identifier shape.
        """
        from pathlib import Path

        config_path = self.config_dict.get("config_path") or ""
        if config_path:
            parts = Path(config_path).parts
            if "configs" in parts:
                idx = parts.index("configs")
                segments = list(parts[idx + 1 :])
            else:
                segments = list(parts)
            if segments:
                last = segments[-1]
                for ext in (".yml", ".yaml"):
                    if last.endswith(ext):
                        segments[-1] = last[: -len(ext)]
                        break
                return segments

        group = self.config_dict.get("pipeline_group") or ""
        base = self.base_table_name or ""
        return [s for s in (group, base) if s]

    @contextmanager
    def _phase(self, name: str):
        import time

        t0 = time.time()
        yield
        self._phase_timings[name] = time.time() - t0

    def _format_chunk_label(
        self, chunk: list, chunk_num: int, total_chunks: int
    ) -> str:
        files = [f for f, _ in chunk]
        cursors = sorted({cv for _, cv in chunk if cv is not None})
        cursor_info = f", dates {cursors[0]}-{cursors[-1]}" if cursors else ""
        total_mb = sum(f.size for f in files) / 1_048_576
        return (
            f"Loading chunk {chunk_num}/{total_chunks}: "
            f"{len(files)} file(s){cursor_info}, {total_mb:.1f} MB"
        )
