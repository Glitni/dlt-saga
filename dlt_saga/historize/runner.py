"""Historize runner — orchestrates the historization of a single pipeline.

Coordinates state management, SQL generation, and execution to transform
raw snapshot data into SCD2 historized tables.
"""

import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Tuple

from dlt_saga.historize.column_types import (
    ColumnType,
    TypeReconciliation,
    TypeSpellingError,
    leaf_paths,
    parse_type,
    reconcile_types,
)
from dlt_saga.historize.config import HistorizeConfig
from dlt_saga.historize.historize_only import HistorizeOnlyConfig, is_historize_only
from dlt_saga.historize.sql import (
    KEY_SWEEP_STAMP_COLUMN,
    HistorizeSqlBuilder,
    KeySweepBatch,
    build_source_relation,
    failed_cast_alias,
    json_column_native_type,
)
from dlt_saga.historize.state import (
    FingerprintChanges,
    HistorizeLogEntry,
    HistorizeStateManager,
    LateArrivals,
    SnapshotDiscovery,
)
from dlt_saga.pipeline_config.base_config import resolve_write_disposition
from dlt_saga.utility.cli.logging import YELLOW, PrefixedLoggerAdapter, colorize
from dlt_saga.utility.filters import (
    and_filter,
    filter_where_clause,
    format_json_path,
)
from dlt_saga.utility.sql import looks_like_missing_table

if TYPE_CHECKING:
    from dlt_saga.destinations.base import TableLayout

logger = logging.getLogger(__name__)


def _as_instant(value: Any) -> datetime:
    """A timestamp read from the destination as an aware datetime.

    A value without a zone is UTC: saga writes its own timestamps in UTC, and
    a destination may store them in a zone-less column.
    """
    instant = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if instant.tzinfo is None:
        return instant.replace(tzinfo=timezone.utc)
    return instant


class HistorizeRunner:
    """Orchestrates historization for a single pipeline.

    Flow:
    1. Validate configuration
    2. Determine mode (full reprocess vs incremental vs partial refresh)
    3. Discover value columns from INFORMATION_SCHEMA
    4. Discover unprocessed snapshots
    5. Execute historization SQL
    6. Log results
    """

    def __init__(
        self,
        pipeline_name: str,
        historize_config: HistorizeConfig,
        destination: Any,
        database: str,
        schema: str,
        source_table_name: str,
        target_table_name: str,
        config_dict: dict = None,
        full_refresh: bool = False,
        partial_refresh: bool = False,
        historize_from: Optional[str] = None,
        log_prefix: Optional[str] = None,
        deletion_key_tables: Optional[Mapping[str, Tuple[str, str]]] = None,
    ):
        self.pipeline_name = pipeline_name
        # Per deletion_keys pipeline, the (schema, table) holding its sweeps.
        self.deletion_key_tables: Dict[str, Tuple[str, str]] = dict(
            deletion_key_tables or {}
        )
        # Per deletion_keys pipeline, the newest sweep applied; read per run.
        self._consumed_key_sweeps: Dict[str, str] = {}
        # What max_deleted_fraction rejected this run, as message fragments.
        self._rejected_key_sweeps: List[str] = []
        # The log entry of the run's own step, held until its key sweeps are
        # applied; only held while the flag is set.
        self._hold_log_entry = False
        self._held_log_entry: Optional[HistorizeLogEntry] = None
        # The boundary a partial refresh clears log entries from, when that
        # is held together with the entry replacing them.
        self._held_log_clear_from: Optional[str] = None
        self.config = historize_config
        self.config_dict = config_dict or {}
        self.destination = destination
        self.database = database
        self.schema = schema
        self.source_table_name = source_table_name
        self.target_table_name = target_table_name
        self.full_refresh = full_refresh
        self.partial_refresh = partial_refresh
        self.historize_from = historize_from
        self.log_prefix = log_prefix
        self.logger = (
            PrefixedLoggerAdapter(logger, log_prefix) if log_prefix else logger
        )

        # Only a historize-only pipeline names its source: with an ingest step
        # the source is the ingested table, and the same keys may belong to the
        # adapter.
        external = (
            HistorizeOnlyConfig.from_dict(self.config_dict)
            if is_historize_only(self.config_dict)
            else None
        )
        if external and external.source_table:
            # An external delivery may live in another project/catalog. When
            # source_database is set explicitly, qualify BOTH discovery and the
            # data read with it (discovery already reads cross-project via
            # columns_query; passing it here keeps the data read in step rather
            # than silently hitting the destination's own project). Omitted →
            # None, so get_full_table_id keeps its default own-project behavior.
            configured_db = external.source_database
            self._src_database = configured_db or database
            self._src_schema = external.source_schema
            self._src_table = external.source_table
            self.source_table_id = destination.get_full_table_id(
                self._src_schema, self._src_table, database=configured_db
            )
            name_parts = [configured_db, self._src_schema, self._src_table]
        else:
            self._src_database = database
            self._src_schema = schema
            self._src_table = source_table_name
            self.source_table_id = destination.get_full_table_id(
                schema, source_table_name
            )
            name_parts = [schema, source_table_name]
        # Unquoted, for the generated table description.
        self._source_name = ".".join(p for p in name_parts if p)

        # Every source read selects from this: the table, or the derived
        # relation adding historize.json_columns, bound once the source's
        # catalog types are read (see _bind_source_relation). source_table_id
        # stays the identity used in logs, state rows and messages.
        # scan_relation is the same with only the derived columns the scans
        # around a run read (see _scanned_column_names).
        self.source_relation = self.source_table_id
        self.scan_relation = self.source_table_id

        # Target table in same schema (or override)
        target_schema = self.config.schema_name or schema
        self.target_schema = target_schema
        self.target_table_id = destination.get_full_table_id(
            target_schema, target_table_name
        )

        self.state_manager = HistorizeStateManager(
            destination, database, target_schema, log_prefix=log_prefix
        )

        # Parse declarative historize.filters once and render to a SQL
        # WHERE body. Reused by the SqlBuilder for in-CTE source reads
        # and by the runner's own ancillary queries (stats, snapshot
        # discovery, partial-refresh boundary resolution).
        self._filter_sql: Optional[str] = self._parse_historize_filters()

        # Populated by the first _source_columns() call; see that method.
        self._source_columns_cache: Optional[List[str]] = None
        # Lower-cased column name → the catalog's type, read with the names.
        self._source_column_types: Dict[str, str] = {}

        self.sql_builder = HistorizeSqlBuilder(
            config=self.config,
            destination=destination,
            source_table_id=self.source_table_id,
            target_table_id=self.target_table_id,
            primary_key=self.config.primary_key,
            source_database=self._src_database,
            source_schema=self._src_schema,
            source_table=self._src_table,
            target_table_name=target_table_name,
            target_schema=target_schema,
            filter_sql=self._filter_sql,
        )

    @property
    def _target_fqn(self) -> str:
        """Unquoted target FQN for messages (``target_table_id`` is SQL-quoted)."""
        return f"{self.database}.{self.target_schema}.{self.target_table_name}"

    @property
    def _target_display(self) -> str:
        """Yellow target FQN for log lines; error messages use :attr:`_target_fqn`."""
        return colorize(self._target_fqn, YELLOW)

    def _parse_historize_filters(self) -> Optional[str]:
        """Parse ``historize.filters`` and render to a destination SQL WHERE body."""
        from dlt_saga.utility.filters import parse_filters

        specs = parse_filters(
            self.config.filters,
            context=f"historize.filters in {self.pipeline_name}",
        )
        return self.destination.render_filter(specs) or None if specs else None

    def destroy(self, dry_run: bool = False) -> Dict[str, Any]:
        """Tear down this pipeline's historize footprint (no rebuild).

        The teardown counterpart to a full refresh's drop phase. The historize
        log is the ownership gate: the historized table is dropped only if the
        log records a run for this ``pipeline_name``, so a coincidentally-named
        table this pipeline never created is left untouched. The table that
        gets dropped is the runner's freshly-resolved target (the log's stored
        ``target_table`` is not a reliable identifier — the SQL paths persist a
        fully-qualified id while the empty-source path persists a bare name).

        Args:
            dry_run: When True, report what would be dropped without deleting
                anything.

        Returns the facts of the teardown; the caller composes the user-facing
        summary (one line per pipeline).

        Returns:
            Dict with ``schema``, ``table`` (bare name, None when the pipeline
            owns no historize footprint), ``table_id`` (qualified, for logging),
            ``dropped`` (the table existed and was/would be dropped), and
            ``log_cleared`` (the pipeline owned a footprint, so its log entries
            were/would be cleared).
        """
        owned = self.state_manager.get_historized_targets(self.pipeline_name)
        if not owned:
            self.logger.debug(
                f"No historize footprint recorded for {self.pipeline_name}"
            )
            return {
                "schema": self.target_schema,
                "table": None,
                "table_id": None,
                "dropped": False,
                "log_cleared": False,
            }

        table = self.target_table_name
        table_id = self.destination.get_full_table_id(self.target_schema, table)
        dropped = False
        if self.destination.table_exists(self.target_schema, table):
            if not dry_run:
                self.destination.drop_table(self.target_schema, table)
            dropped = True
        else:
            self.logger.debug(f"Historized table already gone: {table_id}")

        if not dry_run:
            self.state_manager.clear_log_entries(self.pipeline_name)

        return {
            "schema": self.target_schema,
            "table": table,
            "table_id": table_id,
            "dropped": dropped,
            "log_cleared": True,
        }

    def _resolve_persist_docs(self):
        """Resolve persist_docs for the historized table.

        ``historize.persist_docs`` overrides the top-level ``persist_docs`` for
        the historized table only, mirroring the ``table_format`` resolution
        chain. Returns whatever ``TargetConfig`` accepts (bool / dict / None).
        """
        if self.config.persist_docs is not None:
            return self.config.persist_docs
        return self.config_dict.get("persist_docs")

    def _resolve_description(self) -> Optional[str]:
        """historize.description overrides the top-level table description."""
        if self.config.description is not None:
            return self.config.description
        return self.config_dict.get("description")

    def _resolve_classification(self) -> Optional[List[str]]:
        """historize.classification overrides the top-level table classification."""
        if self.config.classification is not None:
            return self.config.classification
        return self.config_dict.get("classification")

    def _resolve_columns(self) -> Optional[Dict[str, Any]]:
        """Merge historize.columns over the top-level columns, per column per key.

        A key present in ``historize.columns`` overrides only the fields it sets
        (e.g. just classification) and inherits the rest from the top level.
        """
        base = self.config_dict.get("columns") or {}
        override = self.config.columns or {}
        if not override:
            return base or None
        merged = {col: dict(hints) for col, hints in base.items()}
        for col, hints in override.items():
            merged[col] = {**merged.get(col, {}), **hints}
        return merged

    def _system_column_descriptions(self) -> Dict[str, str]:
        """Canned descriptions for the historize system columns (auto-documentation)."""
        c = self.config
        if c.is_insert_only:
            return {
                c.valid_from_column: (
                    "The snapshot the row was first delivered in; the row is "
                    "never updated afterwards."
                ),
            }
        if c.is_scd1:
            descriptions = {
                c.valid_from_column: (
                    "When the row's current values took effect (the snapshot "
                    "they first appeared in)."
                ),
            }
            if c.emits_is_deleted:
                descriptions[c.valid_from_column] = (
                    "When the row's current values took effect (the snapshot "
                    "they first appeared in, or for a deleted key, the snapshot "
                    "or key sweep it disappeared from)."
                )
                descriptions[c.is_deleted_column] = (
                    "TRUE when the key has been deleted at source; the row keeps "
                    "the values it was last seen with."
                )
            return descriptions
        return {
            c.valid_from_column: (
                "SCD2 validity start: when this version of the row became current."
            ),
            c.valid_to_column: (
                "SCD2 validity end: when this version was superseded "
                "(NULL is the current, open version)."
            ),
            c.is_deleted_column: (
                "SCD2 deletion marker: TRUE on a marker row for a key deleted at "
                "source. Closed change rows are FALSE."
            ),
        }

    def _generated_table_description(self) -> str:
        """Table description used when none is configured."""
        if self.config.is_insert_only:
            return f"Each key in {self._source_name} as first delivered (insert-only)"
        if self.config.is_scd1:
            return f"Latest version of each key in {self._source_name} (SCD1)"
        return f"Version history of {self._source_name} (SCD2)"

    def _reconcile_descriptions(self) -> None:
        """Reconcile column/table descriptions onto the historized table.

        The historized table is built by saga SQL (dlt never sees it), so this
        is its only source of descriptions. Source-column docs come from the
        pipeline config (reusing ``TargetConfig`` so composition matches the
        ingest table exactly); SCD2 system columns get canned descriptions, and
        the table a generated one unless a description is configured.
        Columns left out by ``exclude_columns`` simply aren't in the table, so
        the reconcile skips them. Best-effort — never fails the historize run.
        """
        if not self.destination.supports_description_reconcile():
            return

        from dlt_saga.pipelines.target.config import TargetConfig

        cfg = TargetConfig(
            columns=self._resolve_columns(),
            description=self._resolve_description(),
            classification=self._resolve_classification(),
            persist_docs=self._resolve_persist_docs(),
        )

        column_descriptions = cfg.get_column_description_map()
        if cfg.persist_docs.columns:
            # Config columns win over the canned SCD2 defaults on any overlap.
            column_descriptions = {
                **self._system_column_descriptions(),
                **column_descriptions,
            }
        table_description = cfg.resolve_table_description(
            self._generated_table_description()
        )

        if not column_descriptions and table_description is None:
            return

        try:
            self.destination.reconcile_descriptions(
                self.target_schema,
                self.target_table_name,
                descriptions=column_descriptions,
                table_description=table_description,
            )
        except Exception as exc:
            self.logger.warning(
                "Failed to reconcile historized descriptions for %s.%s: %s",
                self.target_schema,
                self.target_table_name,
                exc,
            )

    def run(self) -> Dict[str, Any]:
        """Execute historization and return stats.

        Returns:
            Dict with keys: mode, snapshots_processed, new_or_changed_rows,
            deleted_rows, duration, status
        """
        started_at = datetime.now(timezone.utc)
        run_start = time.time()
        try:
            self._validate_config()
        except ValueError as e:
            # Invalid config — the run never started. Developer feedback, not a
            # run outcome: config_error keeps it out of the run records and the
            # historize log, and the CLI summary displays it (no traceback).
            return {**self._failed_stats(e, run_start), "config_error": True}

        try:
            stats = self._execute_run(started_at, run_start)
            self._reconcile_descriptions()
            self._reconcile_layout()
            stats["duration"] = time.time() - run_start
            stats["status"] = "completed"
            return stats
        except ValueError as e:
            # Raised by a check against source/target state (NULL keys, a missing
            # table, a config change needing --full-refresh): a failed run,
            # recorded, whose message already says what to do — no traceback.
            self._record_failure(started_at, e)
            return self._failed_stats(e, run_start)
        except Exception as e:
            # Unexpected errors — include traceback for debugging
            self.logger.error(
                f"Historization failed for {self.pipeline_name}: {e}", exc_info=True
            )
            self._record_failure(started_at, e)
            return self._failed_stats(e, run_start)

    @staticmethod
    def _failed_stats(error: Exception, run_start: float) -> Dict[str, Any]:
        """Result dict for a failed run."""
        return {
            "mode": "failed",
            "snapshots_processed": 0,
            "new_or_changed_rows": 0,
            "deleted_rows": 0,
            "duration": time.time() - run_start,
            "status": "failed",
            "error": str(error),
        }

    def _validate_config(self) -> None:
        """Validate the config and the destination's support for it.

        Reads no source or target state, so a ``ValueError`` here means the run
        never started.
        """
        self.config.validate()
        self._validate_destination_capabilities()
        unresolved = [
            source.pipeline
            for source in self.config.deletion_key_specs
            if source.pipeline not in self.deletion_key_tables
        ]
        if unresolved:
            raise ValueError(
                f"historize.deletion_keys names pipeline(s) {unresolved} that "
                "are not enabled pipelines of this project. Use the pipeline "
                "name 'saga list' shows."
            )

    def _record_failure(self, started_at: datetime, error: Exception) -> None:
        """Write a ``status='failed'`` log entry so the failure shows in reports.

        Without this a genuine run failure leaves no trace in
        ``_saga_historize_log`` — ``saga report`` only ever sees ``completed``
        rows, so failed historize runs are invisible. ``snapshot_value`` is NULL
        so the entry never becomes a baseline (``get_pipeline_state`` filters on
        ``status='completed' AND snapshot_value IS NOT NULL``). Best-effort: a
        logging failure must not mask the original error, so this never raises.
        """
        try:
            self.state_manager.ensure_log_table()
            self.state_manager.write_log_entry(
                HistorizeLogEntry(
                    pipeline_name=self.pipeline_name,
                    # Fully-qualified ids, matching the success-path log entries
                    # (the other three write sites use *_id) so the
                    # _saga_historize_log source/target columns are consistent.
                    source_table=self.source_table_id,
                    target_table=self.target_table_id,
                    snapshot_value=None,
                    new_or_changed_rows=0,
                    deleted_rows=0,
                    config_fingerprint=self.state_manager.compute_fingerprint(
                        self.config
                    ),
                    is_full_reprocess=self.full_refresh,
                    started_at=started_at,
                    finished_at=datetime.now(timezone.utc),
                    status="failed",
                    source_columns=self._recorded_source_columns(),
                )
            )
        except Exception as log_exc:  # noqa: BLE001 — best-effort, never mask
            self.logger.debug(
                "Could not record historize failure for %s in the log: %s",
                self.pipeline_name,
                log_exc,
            )

    def _execute_run(self, started_at: datetime, run_start: float) -> Dict[str, Any]:
        """Core historization logic: state check, mode selection, execution.

        Separated from run() to keep cyclomatic complexity within limits. Runs
        after :meth:`_validate_config`. Raises ValueError for a failed check
        against source/target state, Exception for unexpected failures.
        """
        timings = {}

        self._guard_source_columns()
        self._bind_source_relation()

        # Init phase: fetch state (creates log table on first access if needed)
        t = time.time()
        self._ensure_target_schema()
        state = self.state_manager.get_pipeline_state(
            self.pipeline_name, with_key_sweeps=bool(self.config.deletion_key_specs)
        )

        self._check_config_changes(state)

        if self.config.is_insert_only:
            return self._execute_insert_only(state, started_at, t)

        self._load_consumed_key_sweeps(state)

        is_partial = self.partial_refresh or self.historize_from is not None

        # Early exit for incremental with no new snapshots.
        # Skipped for partial refresh — it reprocesses a specific window
        # regardless of incremental state.
        new_snapshots = None
        discovery = None
        baseline_snapshot = state.last_snapshot_value
        lookback: Optional[Tuple[str, str]] = None
        if not self.full_refresh and not is_partial and state.has_successful_run:
            discovery = self.state_manager.discover_unprocessed_snapshots(
                state=state,
                source_table_id=self._discovery_relation(),
                snapshot_column=self.config.snapshot_column,
                filter_sql=self._filter_sql,
                primary_key=self.sql_builder.guarded_key_columns,
                cast_checks=self.sql_builder.failed_cast_checks(),
            )
            new_snapshots = discovery.snapshots

            # Late-arrival detection runs even when nothing sits above the
            # watermark — a late file for an already-processed snapshot is
            # exactly the case where watermark-only discovery finds nothing.
            lookback = self._watermark_lookback(state)
            discovery, baseline_snapshot = self._apply_late_arrivals(
                state, discovery, baseline_snapshot, lookback
            )
            new_snapshots = discovery.snapshots

            if not new_snapshots and lookback is None:
                stats = self._run_without_new_snapshots(state, started_at, t)
                return stats

        # Runs before mode selection, so a full refresh refuses *before*
        # clear_log_entries + CREATE OR REPLACE destroy the existing history.
        self._check_rows_to_process(discovery, lookback)

        value_columns = self._discover_value_columns()
        if self.config.is_scd1:
            # Before any setup: a full reprocess drops the target first.
            self._guard_order_by(value_columns)

        # Mode selection:
        # - partial_refresh/historize_from + no prior run → full reprocess
        #   (nothing to clone; warn if historize_from was specified)
        # - partial_refresh/historize_from + has prior run → partial refresh
        # - full_refresh or first run → full reprocess
        # - otherwise → incremental
        needs_full = self.full_refresh or not state.has_successful_run
        value_columns = self._prepare_existing_target(needs_full, value_columns)

        timings["init"] = time.time() - t

        t = time.time()
        if needs_full:
            self._setup_full_reprocess(value_columns, is_partial, state)
        timings["setup"] = time.time() - t

        t = time.time()
        self._hold_log_entry = bool(self.config.deletion_key_specs)
        if self.config.is_scd1:
            stats = self._run_scd1(
                value_columns,
                started_at,
                needs_full,
                is_partial,
                new_snapshots,
                lookback,
            )
        elif is_partial and not needs_full:
            stats = self._run_partial_refresh(value_columns, started_at)
        elif needs_full:
            stats = self._run_full_reprocess(value_columns, started_at)
        else:
            stats = self._run_incremental(
                value_columns, started_at, new_snapshots, baseline_snapshot
            )
        rebuilt_from = self._rebuilt_from(stats, needs_full, is_partial)
        if self.config.deletion_key_specs:
            self._apply_key_sweeps_after(stats, rebuilt_from, value_columns, started_at)
        timings["execute"] = time.time() - t

        stats["timings"] = timings
        return stats

    def _rebuilt_from(
        self, stats: Dict[str, Any], needs_full: bool, is_partial: bool
    ) -> Optional[str]:
        """Where the run rebuilt history from: ``""`` for all of it, None for none.

        Key sweeps from there on are applied again. A partial refresh that
        found no snapshots still names its boundary, which is how a sweep the
        guard rejected is applied on request.
        """
        rebuilt_from = stats.pop("rebuilt_from", None)
        if needs_full:
            return ""
        if rebuilt_from is None and is_partial:
            return self.historize_from
        return rebuilt_from

    def _load_consumed_key_sweeps(
        self, state: "HistorizeStateManager.PipelineState"
    ) -> None:
        """Read which key sweeps earlier runs applied; none before a rebuild."""
        if (
            self.config.deletion_key_specs
            and state.has_successful_run
            and not self.full_refresh
        ):
            self._consumed_key_sweeps = dict(state.key_sweeps)

    def _run_without_new_snapshots(
        self,
        state: "HistorizeStateManager.PipelineState",
        started_at: datetime,
        init_start: float,
    ) -> Dict[str, Any]:
        """Finish a run whose source holds nothing new: apply key sweeps, if any."""
        pending = self._pending_key_sweeps(rebuilt_from=None)
        timings = {"init": time.time() - init_start}
        if pending:
            t = time.time()
            stats = self._run_key_sweeps_only(state, pending, started_at)
            timings["execute"] = time.time() - t
        else:
            self.logger.info(f"No new snapshots to historize for {self.pipeline_name}")
            stats = self._empty_stats("incremental")
        stats["timings"] = timings
        return stats

    def _key_table_id(self, pipeline: str) -> str:
        schema, table = self.deletion_key_tables[pipeline]
        return self.destination.get_full_table_id(schema, table)

    def _pending_key_sweeps(self, rebuilt_from: Optional[str]) -> List[KeySweepBatch]:
        """The sweeps this run applies, per ``deletion_keys`` entry that has any.

        A sweep is pending when it is newer than the last one applied for its
        entry, or stamped at or after ``rebuilt_from``: the point the run
        rebuilt the target's history from, which removed what those sweeps
        had written. ``""`` rebuilds from the beginning.

        Only a sweep whose load completed is applied (see
        :meth:`_completed_sweep_runs`). A batch names its sweeps by range, so
        an entry gets one batch per unbroken run of completed sweeps.
        """
        batches = []
        discovered = self._discover_key_sweeps(rebuilt_from)
        for source in self.config.deletion_key_specs:
            runs = self._completed_sweep_runs(
                source.pipeline, discovered.get(source.pipeline) or []
            )
            previous: Optional[str] = None
            for run in runs:
                if previous is None:
                    previous = self._previous_key_sweep(
                        source.pipeline, run[0], rebuilt_from
                    )
                batches.append(
                    KeySweepBatch(
                        key_table_id=self._key_table_id(source.pipeline),
                        sweeps=tuple(run),
                        scope_column=source.scope_column,
                        previous_sweep=previous,
                    )
                )
                previous = run[-1]
        return batches

    def _completed_sweep_runs(
        self, pipeline: str, sweeps: List[Tuple[Any, str]]
    ) -> List[List[str]]:
        """Group a key table's pending sweeps into runs of completed ones.

        A stamp is visible in the key table from the first rows of its load,
        and stays there when the load fails partway. Such a sweep lacks keys
        that exist, so it is left out: a sweep counts once the key pipeline
        has recorded a completed load that spans its stamp. ``sweeps`` are
        ``(stamp, stamp as text)`` pairs, oldest first.
        """
        if not sweeps:
            return []
        spans = self._completed_load_spans(pipeline)
        runs: List[List[str]] = [[]]
        skipped = []
        for stamp, text in sweeps:
            at = _as_instant(stamp)
            if any(start <= at <= end for start, end in spans):
                runs[-1].append(text)
            else:
                skipped.append(text)
                runs.append([])
        if skipped:
            self.logger.info(
                f"{len(skipped)} key sweep(s) of '{pipeline}' not applied: no "
                f"completed load of that pipeline is recorded for them "
                f"(earliest: {skipped[0]})"
            )
        return [run for run in runs if run]

    def _completed_load_spans(self, pipeline: str) -> List[Tuple[datetime, datetime]]:
        """When each completed load of a key pipeline started and finished.

        Read from the load records the pipeline writes once a run has loaded
        everything. Empty when it has recorded none.
        """
        from dlt_saga.project_config import get_load_info_table_name

        schema, _ = self.deletion_key_tables[pipeline]
        table_id = self.destination.get_full_table_id(
            schema, get_load_info_table_name()
        )
        safe_name = self.destination.escape_string_literal(pipeline)
        sql = (
            f"SELECT started_at, finished_at, saved_at FROM {table_id} "
            f"WHERE pipeline_name = '{safe_name}' AND started_at IS NOT NULL"
        )
        try:
            rows = list(self.destination.execute_sql(sql, schema))
        except Exception as exc:
            if not looks_like_missing_table(exc):
                raise
            return []
        spans = []
        for row in rows:
            finished = row.finished_at or row.saved_at
            if finished is not None:
                spans.append((_as_instant(row.started_at), _as_instant(finished)))
        return spans

    def _previous_key_sweep(
        self, pipeline: str, first_pending: str, rebuilt_from: Optional[str]
    ) -> Optional[str]:
        """The newest sweep before the pending ones, or None when there is none.

        Normally the last sweep applied. When sweeps already applied are
        pending again (history was rebuilt from before them), it is read from
        the key table, so a sweep judges the same rows as when first applied.
        """
        consumed = self._consumed_key_sweeps.get(pipeline)
        if not consumed or rebuilt_from == "":
            return None
        if consumed < first_pending:
            return consumed
        stamp = self.destination.quote_identifier(KEY_SWEEP_STAMP_COLUMN)
        safe = self.destination.escape_string_literal(first_pending)
        cast = self.destination.cast_to_string(f"MAX({stamp})")
        rows = list(
            self.destination.execute_sql(
                f"SELECT {cast} AS sweep FROM {self._key_table_id(pipeline)} "
                f"WHERE {stamp} < TIMESTAMP '{safe}'",
                self.schema,
            )
        )
        return rows[0].sweep if rows else None

    def _key_sweeps_sql(self, pipeline: str, rebuilt_from: Optional[str]) -> str:
        """SELECT of one key table's pending sweeps: ``(sweep_at, sweep)`` rows."""
        stamp = self.destination.quote_identifier(KEY_SWEEP_STAMP_COLUMN)
        consumed = self._consumed_key_sweeps.get(pipeline)
        bounds = []
        if consumed and rebuilt_from != "":
            safe = self.destination.escape_string_literal(consumed)
            bounds.append(f"{stamp} > TIMESTAMP '{safe}'")
            if rebuilt_from:
                safe = self.destination.escape_string_literal(rebuilt_from)
                bounds.append(f"{stamp} >= TIMESTAMP '{safe}'")
        where = f" WHERE {' OR '.join(bounds)}" if bounds else ""
        cast = self.destination.cast_to_string(stamp)
        return (
            f"SELECT {stamp} AS sweep_at, {cast} AS sweep "
            f"FROM {self._key_table_id(pipeline)}{where} GROUP BY {stamp}"
        )

    def _discover_key_sweeps(
        self, rebuilt_from: Optional[str]
    ) -> Dict[str, List[Tuple[Any, str]]]:
        """The pending sweeps per ``deletion_keys`` pipeline, oldest first.

        Each as ``(stamp, stamp as text)``.

        One query over every key table. When it fails, each table is read on
        its own, so the one that is missing or lacks a column is named and the
        others still count.
        """
        pipelines = [source.pipeline for source in self.config.deletion_key_specs]
        if len(pipelines) > 1:
            union = " UNION ALL ".join(
                f"SELECT {index} AS source_index, sweep_at, sweep "
                f"FROM ({self._key_sweeps_sql(pipeline, rebuilt_from)}) AS s{index}"
                for index, pipeline in enumerate(pipelines)
            )
            try:
                rows = list(
                    self.destination.execute_sql(
                        f"{union} ORDER BY source_index, sweep_at", self.schema
                    )
                )
            except Exception as exc:
                self.logger.debug(f"Reading the key tables one by one: {exc}")
            else:
                found: Dict[str, List[Tuple[Any, str]]] = {}
                for row in rows:
                    if row.sweep is not None:
                        found.setdefault(pipelines[int(row.source_index)], []).append(
                            (row.sweep_at, row.sweep)
                        )
                return found
        return {
            pipeline: self._discover_key_table_sweeps(pipeline, rebuilt_from)
            for pipeline in pipelines
        }

    def _discover_key_table_sweeps(
        self, pipeline: str, rebuilt_from: Optional[str]
    ) -> List[Tuple[Any, str]]:
        """The pending sweeps in one key table, oldest first."""
        sql = f"{self._key_sweeps_sql(pipeline, rebuilt_from)} ORDER BY sweep_at"
        try:
            rows = list(self.destination.execute_sql(sql, self.schema))
        except Exception:
            schema, table = self.deletion_key_tables[pipeline]
            if self._key_table_columns(pipeline) == set():
                self.logger.info(
                    f"No key sweeps for {self.pipeline_name} yet: the table of "
                    f"'{pipeline}' ({schema}.{table}) does not exist."
                )
                return []
            self._explain_unreadable_key_table(pipeline)
            raise
        return [(row.sweep_at, row.sweep) for row in rows if row.sweep is not None]

    def _key_table_columns(self, pipeline: str) -> Optional[set]:
        """Lower-cased column names of a key table: empty when it doesn't exist.

        None when the catalog can't be read, which says nothing either way.
        """
        schema, table = self.deletion_key_tables[pipeline]
        try:
            listed = self.destination.list_table_columns(schema, table)
        except Exception as exc:
            self.logger.debug(f"Could not read the columns of {schema}.{table}: {exc}")
            return None
        return {name.lower() for name, _ in listed}

    def _explain_unreadable_key_table(self, pipeline: str) -> None:
        """Raise a ``ValueError`` naming the columns a key table lacks, when it does.

        Called when reading the sweeps failed; returns when the table has
        every column a sweep needs, leaving the original error to the caller.
        """
        schema, table = self.deletion_key_tables[pipeline]
        columns = self._key_table_columns(pipeline)
        if not columns:
            return
        needed = [KEY_SWEEP_STAMP_COLUMN, *self.config.primary_key]
        needed += [
            source.scope_column
            for source in self.config.deletion_key_specs
            if source.pipeline == pipeline and source.scope_column
        ]
        missing = [column for column in needed if column.lower() not in columns]
        if missing:
            raise ValueError(
                f"historize.deletion_keys: the table of pipeline '{pipeline}' "
                f"({schema}.{table}) lacks column(s) {missing}. A key table "
                f"carries {KEY_SWEEP_STAMP_COLUMN}, this pipeline's primary_key "
                "and the scope column."
            )

    def _guard_key_sweeps(
        self, batches: List[KeySweepBatch], delivered_until: str
    ) -> List[KeySweepBatch]:
        """Drop the sweeps that would delete more than ``max_deleted_fraction``.

        Returns the batches left to apply, split around each dropped sweep.
        A dropped sweep is recorded as applied, so the next sweep is judged
        on its own, and is reported through :meth:`_raise_rejected_key_sweeps`
        once the others have been applied.
        """
        limits = {
            self._key_table_id(source.pipeline): source
            for source in self.config.deletion_key_specs
            if source.max_deleted_fraction is not None
        }
        self._rejected_key_sweeps = []
        if not any(batch.key_table_id in limits for batch in batches):
            return batches
        rows = self.destination.execute_sql(
            self.sql_builder.build_key_sweep_guard_sql(batches, delivered_until),
            self.schema,
        )
        rejected = self._rejected_sweeps(batches, rows or [], limits)
        kept: List[KeySweepBatch] = []
        for index, batch in enumerate(batches):
            run: List[str] = []
            previous = batch.previous_sweep
            for sweep in batch.sweeps:
                if sweep in rejected.get(index, ()):
                    if run:
                        kept.append(self._key_sweep_run(batch, run, previous))
                        previous, run = run[-1], []
                    continue
                run.append(sweep)
            if run:
                kept.append(self._key_sweep_run(batch, run, previous))
        return kept

    def _rejected_sweeps(
        self, batches: List[KeySweepBatch], rows: Any, limits: Mapping[str, Any]
    ) -> Dict[int, set]:
        """The sweeps over their limit, per index into ``batches``.

        ``rows`` are the guard's counts per stamp and ``limits`` the entries
        with a ``max_deleted_fraction``, by key table. The guard counts per
        stamp, so entries sharing one are judged together, against the
        strictest of their limits.
        """
        owners: Dict[str, List[int]] = {}
        for index, batch in enumerate(batches):
            for sweep in batch.sweeps:
                owners.setdefault(sweep, []).append(index)
        rejected: Dict[int, set] = {}
        for row in rows:
            indexes = owners.get(row.sweep, [])
            limited = [
                limits[batches[index].key_table_id]
                for index in indexes
                if batches[index].key_table_id in limits
            ]
            judged, missing = int(row.judged_rows or 0), int(row.missing_rows or 0)
            if not limited or not judged:
                continue
            limit = min(source.max_deleted_fraction or 1.0 for source in limited)
            if missing / judged > limit:
                for index in indexes:
                    rejected.setdefault(index, set()).add(row.sweep)
                names = ", ".join(f"'{source.pipeline}'" for source in limited)
                self._rejected_key_sweeps.append(
                    f"the sweep of {names} at {row.sweep} would "
                    f"delete {missing:,} of the {judged:,} keys it judges "
                    f"({missing / judged:.0%}, max_deleted_fraction {limit:.0%})"
                )
        return rejected

    @staticmethod
    def _key_sweep_run(
        batch: KeySweepBatch, sweeps: List[str], previous: Optional[str]
    ) -> KeySweepBatch:
        return KeySweepBatch(
            key_table_id=batch.key_table_id,
            sweeps=tuple(sweeps),
            scope_column=batch.scope_column,
            previous_sweep=previous,
        )

    def _apply_key_sweeps(
        self,
        batches: List[KeySweepBatch],
        value_columns: List[str],
        delivered_until: str,
    ) -> Tuple[int, int]:
        """Apply the pending sweeps; return ``(reopened, deleted)`` rows written.

        ``delivered_until`` is the watermark the source is historized to: its
        deliveries up to there count as presences of a key. Records the newest
        sweep of each entry as applied, whether it was applied or rejected by
        the guard.
        """
        reopened = deleted = 0
        try:
            kept = self._guard_key_sweeps(batches, delivered_until)
            if kept:
                sweep_count = sum(len(batch.sweeps) for batch in kept)
                self.logger.info(
                    f"Applying {sweep_count} key sweep(s) to {self._target_display}"
                )
                reopened, deleted = self._script_counts(
                    self.destination.execute_sql(
                        self.sql_builder.build_key_sweep_sql(
                            value_columns, kept, delivered_until
                        ),
                        self.schema,
                    )
                )
        except Exception:
            for source in self.config.deletion_key_specs:
                self._explain_unreadable_key_table(source.pipeline)
            raise
        by_table = {
            self._key_table_id(source.pipeline): source.pipeline
            for source in self.config.deletion_key_specs
        }
        for batch in batches:
            pipeline = by_table[batch.key_table_id]
            newest = max(batch.sweeps[-1], self._consumed_key_sweeps.get(pipeline, ""))
            self._consumed_key_sweeps[pipeline] = newest
        return reopened, deleted

    def _raise_rejected_key_sweeps(self) -> None:
        """Fail the run when the guard rejected a sweep, after the rest was applied."""
        if not self._rejected_key_sweeps:
            return
        raise ValueError(
            f"{self.pipeline_name}: "
            + "; ".join(self._rejected_key_sweeps)
            + ". Not applied. If "
            "the deletions are real, raise max_deleted_fraction and apply the "
            "sweep with --historize-from <its timestamp>."
        )

    def _run_key_sweeps_only(
        self,
        state: "HistorizeStateManager.PipelineState",
        pending: List[KeySweepBatch],
        started_at: datetime,
    ) -> Dict[str, Any]:
        """Apply new key sweeps on a run with no new snapshots of the source."""
        value_columns = self._prepare_existing_target(
            False, self._discover_value_columns()
        )
        reopened, deleted = self._apply_key_sweeps(
            pending, value_columns, state.last_snapshot_value
        )
        self._log_completed_run(
            state.last_snapshot_value,
            reopened,
            deleted,
            started_at,
            is_full_reprocess=False,
        )
        self._raise_rejected_key_sweeps()
        return {
            "mode": "incremental",
            "snapshots_processed": 0,
            "new_or_changed_rows": reopened,
            "deleted_rows": deleted,
        }

    def _apply_key_sweeps_after(
        self,
        stats: Dict[str, Any],
        rebuilt_from: Optional[str],
        value_columns: List[str],
        started_at: datetime,
    ) -> None:
        """Apply key sweeps once the run has written the source's own history.

        The run's log entry was held back (see :meth:`_log_completed_run`) and
        is written here, with the sweeps applied: the run rebuilt history from
        ``rebuilt_from``, which removed what later sweeps had written, so the
        watermark must not advance before they are back. A run that fails in
        between logs nothing and is redone.
        """
        held, self._held_log_entry = self._held_log_entry, None
        self._hold_log_entry = False
        pending = self._pending_key_sweeps(rebuilt_from)
        # A run that logged nothing (a partial refresh with no snapshots in
        # its window) applies sweeps against the stored watermark.
        watermark = held.snapshot_value if held else None
        if pending and watermark is None:
            watermark = self.state_manager.get_pipeline_state(
                self.pipeline_name
            ).last_snapshot_value
        if not pending or watermark is None:
            if held:
                self._write_held_log_entry(held)
            return
        reopened, deleted = self._apply_key_sweeps(pending, value_columns, watermark)
        if held:
            held.new_or_changed_rows += reopened
            held.deleted_rows += deleted
            held.key_sweeps = json.dumps(self._consumed_key_sweeps, sort_keys=True)
            held.finished_at = datetime.now(timezone.utc)
            self._write_held_log_entry(held)
        else:
            self._log_completed_run(
                watermark, reopened, deleted, started_at, is_full_reprocess=False
            )
        stats["new_or_changed_rows"] += reopened
        stats["deleted_rows"] += deleted
        self._raise_rejected_key_sweeps()

    def _write_held_log_entry(self, held: HistorizeLogEntry) -> None:
        """Write the run's held log entry, after the clearing held with it."""
        clear_from, self._held_log_clear_from = self._held_log_clear_from, None
        if clear_from is not None:
            self.state_manager.clear_log_entries_from(self.pipeline_name, clear_from)
        self.state_manager.write_log_entry(held)

    def _guard_null_primary_keys(self, discovery: Optional[SnapshotDiscovery]) -> None:
        """Refuse to historize source rows whose primary key contains NULL.

        The primary key *is* the SCD2 identity, and SQL equality is never true
        for NULL. Change detection partitions by the PK, where ``NULL`` groups
        with ``NULL``, so a NULL-keyed entity does produce change rows — but the
        MERGE that closes the previously-open row (``ON t.pk = n.pk``) never
        matches, and neither do the deletion-marker joins. Every run therefore
        leaves another permanently-open row for the same key, and the "exactly one
        open row per key" invariant the historized table exists to provide is
        quietly gone.

        There is no correct NULL-safe answer to "which entity is this", so this
        fails as a config error rather than producing history nobody can trust.
        A column declared in ``nullable_key_columns`` is the exception: NULL is
        a key value there, the joins compare it null-safe, and the guard skips it.

        Args:
            discovery: An incremental run's snapshot discovery, which already
                checked the primary key over exactly the rows it found — no
                second query. ``None`` for full/partial refreshes, which have no
                such scan and fall back to a ``LIMIT 1`` probe over the whole
                filtered source.
        """
        if discovery is not None:
            offending = discovery.null_pk_columns
            where = (
                f" (snapshot {discovery.null_pk_snapshot})"
                if discovery.null_pk_snapshot
                else ""
            )
        else:
            offending = self._probe_null_primary_keys()
            where = ""

        if not offending:
            return

        cols = ", ".join(f"'{c}'" for c in offending)
        raise ValueError(
            f"Primary key column(s) {cols} contain NULL in "
            f"{self.source_table_id}{where}. The primary key is the SCD2 identity, "
            f"and NULL never equals NULL in SQL, so these rows would accumulate a "
            f"new permanently-open history row on every run instead of versioning "
            f"one entity. Fix the source so the key is always populated, choose a "
            f"primary_key that is, or exclude the rows with a "
            f"'historize.filters' entry (op: is_not_null). If earlier runs already "
            f"wrote duplicate open rows for a NULL key, rebuild afterwards with "
            f"'saga historize -s \"{self.pipeline_name}\" --full-refresh'."
        )

    def _check_rows_to_process(
        self,
        discovery: Optional[SnapshotDiscovery],
        lookback: Optional[Tuple[str, str]],
    ) -> None:
        """Refuse NULL keys and warn about failed casts in the rows a run reads.

        ``discovery`` is an incremental run's, ``None`` for a full or partial
        refresh; ``lookback`` adds the stretch re-read below the watermark.
        """
        self._guard_null_primary_keys(discovery)
        if lookback is not None and discovery is not None:
            self._check_rows_below_watermark(
                self.sql_builder.snapshot_scope(*lookback), discovery
            )
        self._warn_failed_casts(discovery)

    def _check_rows_below_watermark(
        self, scope_sql: str, discovery: SnapshotDiscovery
    ) -> None:
        """Give rows a run reads at or below the watermark discovery's two checks.

        Discovery checked the snapshots above the watermark. ``scope_sql``
        selects the rows read below it: a NULL key there is refused, and
        failed casts are added to ``discovery``.
        """
        offending = self._probe_null_primary_keys(scope_sql)
        if offending:
            self._guard_null_primary_keys(
                SnapshotDiscovery(snapshots=[], null_pk_columns=offending)
            )
        discovery.failed_casts = sorted(
            set(discovery.failed_casts) | set(self._probe_failed_casts(scope_sql))
        )

    def _watermark_lookback(
        self, state: "HistorizeStateManager.PipelineState"
    ) -> Optional[Tuple[str, str]]:
        """The stretch at or below the watermark an incremental run re-reads.

        ``(start, watermark)`` under ``watermark_lookback_hours``, ``None``
        when the key is unset. A watermark that can't be parsed gives no
        lookback, since the alternative is re-reading the whole source.
        """
        hours = self.config.watermark_lookback_hours
        watermark = state.last_snapshot_value
        if hours is None or watermark is None:
            return None
        start = self.state_manager.watermark_minus(watermark, timedelta(hours=hours))
        if start is None:
            self.logger.warning(
                f"{self.pipeline_name}: could not parse watermark '{watermark}' "
                f"to apply watermark_lookback_hours={hours}; reading only the "
                f"rows above it in this run"
            )
            return None
        return start, watermark

    def _probe_null_primary_keys(self, scope_sql: Optional[str] = None) -> List[str]:
        """Return the primary-key columns holding NULL anywhere in the source.

        The full/partial-refresh fallback: those paths read the whole filtered
        source and have no earlier scan of it to fold the check into.
        ``scope_sql`` narrows it to the rows a run reads.
        """
        probe_sql = self.sql_builder.build_null_pk_probe_sql(scope_sql)
        if probe_sql is None:
            return []

        rows = list(self.destination.execute_sql(probe_sql, self.schema))
        if not rows:
            return []

        row = rows[0]
        aliases = self.sql_builder.null_pk_probe_aliases()
        guarded = self.sql_builder.guarded_key_columns
        return [
            pk for pk, alias in zip(guarded, aliases) if getattr(row, alias, 0)
        ] or guarded

    def _apply_late_arrivals(
        self,
        state: "HistorizeStateManager.PipelineState",
        discovery: SnapshotDiscovery,
        baseline_snapshot: Optional[str],
        lookback: Optional[Tuple[str, str]] = None,
    ) -> tuple:
        """Fold late-arrival detection into the incremental discovery result.

        Returns ``(discovery, baseline_snapshot)`` — either unchanged
        (no in-window late arrivals, or the retention guard refused), or the
        replay window from the earliest late snapshot with the baseline
        re-anchored below it. ``lookback`` is the run's watermark lookback
        (see :meth:`_watermark_lookback`), which decides what the warning of
        a run that doesn't replay has to report.
        """
        late = self._find_late_arrivals(state)
        if not late:
            return discovery, baseline_snapshot

        # Detect-and-warn default: replay only when explicitly enabled. The
        # warning is the forcing function — late data never disappears
        # silently — while the history-rewriting rewind stays opt-in.
        if self.config.detect_late_arrivals is not True:
            self._warn_late_arrivals_left_out(late, lookback)
            return discovery, baseline_snapshot

        if late.ignored_count:
            self.logger.warning(
                f"{self.pipeline_name}: {late.ignored_count} late-arriving "
                f"snapshot(s) older than late_arrival_window_days="
                f"{self.config.late_arrival_window_days} ignored "
                f"(earliest: {late.ignored_min}). Replay them manually with "
                f"--historize-from if they should enter history."
            )
        if not late.min_snapshot:
            return discovery, baseline_snapshot

        replay = self.state_manager.discover_unprocessed_snapshots(
            state=state,
            source_table_id=self._discovery_relation(),
            snapshot_column=self.config.snapshot_column,
            filter_sql=self._filter_sql,
            primary_key=self.sql_builder.guarded_key_columns,
            min_snapshot_inclusive=late.min_snapshot,
            cast_checks=self.sql_builder.failed_cast_checks(),
        )
        if self.config.is_scd1:
            # scd1 ranks every version against the stored one, so re-merging
            # the window settles late versions without unwinding anything —
            # no rewind, so no retention guard and no baseline.
            self.logger.warning(
                f"{self.pipeline_name}: {late.snapshot_count} late-arriving "
                f"snapshot(s) at or below the watermark "
                f"(earliest: {late.min_snapshot}); re-merging "
                f"{len(replay.snapshots)} snapshot(s) from that boundary"
            )
            return replay, baseline_snapshot
        # Retention guard: the rewind deletes target history in the replay
        # window and rebuilds it from raw, so every historized snapshot in the
        # window must still exist in raw. Partition expiration on the raw
        # table can violate that — replaying would silently truncate history,
        # which is worse than the late file staying unprocessed. (The
        # partial-refresh path's MIN-clamp can't catch this shape: the late
        # rows themselves just landed, so raw's MIN is below the boundary
        # while expired neighbors leave holes inside the window.)
        missing = self._target_snapshots_missing_from_source(
            late.min_snapshot, replay.snapshots
        )
        if missing:
            self.logger.warning(
                f"{self.pipeline_name}: {late.snapshot_count} late-arriving "
                f"snapshot(s) detected (earliest: {late.min_snapshot}), but "
                f"the source no longer contains {len(missing)} historized "
                f"snapshot(s) in the replay window "
                f"(earliest missing: {missing[0]}) — likely partition "
                f"expiration. Skipping automatic replay to avoid truncating "
                f"history. Handle manually with --historize-from, or set "
                f"detect_late_arrivals: false to silence detection."
            )
            return discovery, baseline_snapshot

        self.logger.warning(
            f"{self.pipeline_name}: {late.snapshot_count} late-arriving "
            f"snapshot(s) at or below the watermark "
            f"(earliest: {late.min_snapshot}); rewinding and replaying "
            f"{len(replay.snapshots)} snapshot(s) from that boundary"
        )
        return replay, self._resolve_pre_boundary_snapshot(late.min_snapshot)

    def _warn_late_arrivals_left_out(
        self, late: LateArrivals, lookback: Optional[Tuple[str, str]]
    ) -> None:
        """Warn about the late snapshots a run that doesn't replay leaves out.

        Under a watermark lookback the run still merges the ones at or after
        its start, so only older ones are left out; with none of those there
        is nothing to warn about.
        """
        total = late.snapshot_count + late.ignored_count
        earliest = late.ignored_min or late.min_snapshot
        left_out = "not historized"
        if lookback is not None and earliest is not None:
            start = lookback[0]
            if datetime.fromisoformat(earliest) >= datetime.fromisoformat(start):
                self.logger.debug(
                    f"{total} late-arriving snapshot(s) at or below the watermark "
                    f"(earliest: {earliest}) are inside the watermark lookback "
                    f"and merged by this run"
                )
                return
            left_out = (
                f"the ones before {start}, where watermark_lookback_hours "
                f"starts reading, are not historized"
            )
        self.logger.warning(
            f"{self.pipeline_name}: {total} late-arriving snapshot(s) "
            f"found at or below the watermark (earliest: {earliest}) — "
            f"{left_out}. Set 'detect_late_arrivals: true' under "
            f"historize: to replay them automatically, replay "
            f"manually with --historize-from, or set it to false to "
            f"silence this warning."
        )

    def _find_late_arrivals(
        self, state: "HistorizeStateManager.PipelineState"
    ) -> Optional[LateArrivals]:
        """Run late-arrival detection when the config and source support it.

        Detection compares ``arrival_column`` (warehouse load time) against the
        previous run's start, so it only makes sense when:

        - ``detect_late_arrivals`` is not explicitly disabled (unset detects and
          warns; ``true`` detects and replays; ``false`` skips entirely);
        - ``snapshot_column`` differs from ``arrival_column`` — when they are the
          same column (the default snapshot config), snapshots are stamped at
          load time and are monotonic by construction, so late arrival is
          impossible and the common case pays no extra query;
        - the source retains snapshot history. ``append`` and ``historize``
          (external delivery) sources accumulate snapshots, so a rewind can
          replay them from the raw table. ``replace``/``merge`` sources
          overwrite prior snapshot rows — a rewind there would destroy correct
          history and rebuild from partial data, so detection is skipped;
        - the arrival column actually exists in the source (external deliveries
          may not carry one).
        """
        cfg = self.config
        if cfg.detect_late_arrivals is False:
            return None
        if cfg.arrival_column == cfg.snapshot_column:
            return None
        base = resolve_write_disposition(self.config_dict).split("+", 1)[0]
        if base not in ("append", "historize"):
            self.logger.debug(
                f"Late-arrival detection skipped for {self.pipeline_name}: "
                f"'{base}' sources do not retain snapshot history to replay"
            )
            return None
        if not self._source_can_reference(cfg.arrival_column):
            msg = (
                f"Late-arrival detection skipped for {self.pipeline_name}: "
                f"arrival column '{cfg.arrival_column}' not present in source"
            )
            # Unset (detect + warn) is the default and fires for every pipeline
            # without an arrival column, so it stays at debug. An explicit
            # ``detect_late_arrivals: true`` asked for replay: silently doing
            # nothing there would read as "no late data" run after run.
            if cfg.detect_late_arrivals is True:
                self.logger.warning(msg)
            else:
                self.logger.debug(msg)
            return None
        return self.state_manager.find_late_arrivals(
            state=state,
            source_table_id=self.scan_relation,
            snapshot_column=cfg.snapshot_column,
            arrival_column=cfg.arrival_column,
            filter_sql=self._filter_sql,
            window_days=cfg.late_arrival_window_days,
            # Detection runs on every insert_only run, so its read is bounded.
            bound_by_window=cfg.is_insert_only,
        )

    def _source_columns(self) -> List[str]:
        """The source relation's columns: the table's, then any ``json_columns``.

        Every column-dependent check in the run (the config guard, value-column
        discovery, the arrival-column probe) filters this one result, so a
        column can't be visible to one of them and absent from another — and
        a derived column counts as a source column everywhere.
        """
        derived = [spec.name for spec in self.config.json_column_specs]
        return self._table_columns() + derived

    def _table_columns(self) -> List[str]:
        """The source table's own columns, read once per run and cached.

        The destination's ``columns_query`` contract limits this to
        materializable columns; pseudo-columns are absent by design and are
        handled separately by the checks that accept one.
        """
        if self._source_columns_cache is None:
            sql = self.destination.columns_query(
                self._src_database, self._src_schema, self._src_table
            )
            rows = list(self.destination.execute_sql(sql, self.schema))
            self._source_columns_cache = [row.column_name for row in rows]
            self._source_column_types = {
                row.column_name.lower(): row.data_type for row in rows
            }
        return self._source_columns_cache

    def _recorded_source_columns(self) -> Optional[str]:
        """The source's column names as a JSON list, for the log entry.

        A nested column's fields follow as dotted paths (``meta.owner``), so a
        field the source drops can be warned about once, like a column.
        ``None`` when the run never read them (it failed before doing so).
        """
        if self._source_columns_cache is None:
            return None
        recorded = list(self._source_columns())
        for column in self._table_columns():
            parsed = self._parsed_type(self._source_column_types.get(column.lower()))
            if parsed is not None and parsed.is_nested:
                recorded.extend(leaf_paths(parsed, column))
        return json.dumps(recorded)

    @staticmethod
    def _parsed_type(spelling: Optional[str]) -> Optional[ColumnType]:
        """A catalog spelling as a type tree, or ``None`` when not parseable.

        Unparseable reads as "not comparable", which the callers treat the
        way they treated every type before: a different spelling is a change.
        """
        if not spelling:
            return None
        try:
            return parse_type(spelling)
        except TypeSpellingError:
            return None

    def _source_can_reference(self, column: str) -> bool:
        """Whether generated SQL can read ``column`` off the source table.

        True for a real column, and for a pseudo-column: those are absent from
        the catalog but resolve on a direct scan of the table they belong to,
        which is all the queries that ask this need.

        Case-insensitive — every supported destination resolves column
        references without regard to case, so a config that spells a column
        differently from the catalog still produces working SQL.
        """
        if self.destination.is_pseudo_column(column):
            return True
        return column.lower() in {col.lower() for col in self._source_columns()}

    def _guard_source_columns(self) -> None:
        """Refuse configs naming columns the generated SQL cannot read.

        Runs before any query that references them. Without it a bad
        ``snapshot_column`` / ``primary_key`` / ``merge_key`` surfaces as the
        destination's own "unrecognized name" error, mid-run and without saying
        which config key is at fault.

        A pseudo-column is accepted as the snapshot column — the SQL builder
        projects it under an alias — but not as a primary key or merge key: the
        primary key is materialized into the historized table, and a
        destination that reserves the name for pseudo-columns rejects it there.
        """
        if not self._table_columns():
            raise ValueError(
                f"Source table {self.source_table_id} has no columns. "
                f"Check that it exists and that the pipeline's source "
                f"configuration points at the right table."
            )
        self._guard_json_columns()
        source_columns = self._source_columns()

        referenced = [
            ("snapshot_column", [self.config.snapshot_column], True),
            ("primary_key", list(self.config.primary_key or []), False),
            ("merge_key", list(self.config.merge_key or []), False),
            ("order_by", list(self.config.order_by or []), True),
            (
                "deletion_keys scope.column",
                [
                    source.scope_column
                    for source in self.config.deletion_key_specs
                    if source.scope_column
                ],
                False,
            ),
        ]
        missing = [
            (key, col)
            for key, cols, pseudo_ok in referenced
            for col in cols
            if not (pseudo_ok and self.destination.is_pseudo_column(col))
            and not self._source_can_reference_real(col)
        ]
        if not missing:
            return

        lines = [
            f"Historize config for '{self.pipeline_name}' references columns "
            f"that are not in {self.source_table_id}:"
        ]
        lines += [f"  - {key}: '{col}'" for key, col in missing]
        for key, col in missing:
            if self.destination.is_pseudo_column(col):
                lines.append(
                    f"'{col}' is a pseudo-column. It is usable as snapshot_column "
                    f"(and as arrival_column), but not as {key}: those columns are "
                    f"written into the historized table, and the destination "
                    f"reserves this name."
                )
        lines.append(f"Available columns: {', '.join(source_columns)}")
        raise ValueError("\n".join(lines))

    def _bind_source_relation(self) -> None:
        """Build the relation every source read selects from.

        A ``json_columns`` expression depends on the catalog type of the
        column it reads, so this follows :meth:`_guard_source_columns`, which
        reads the source's columns and checks that every entry reads one of
        them.
        """
        specs = self.config.json_column_specs
        self.source_relation = build_source_relation(
            self.destination,
            self.source_table_id,
            specs,
            self._source_column_types,
        )
        scanned = self._scanned_column_names()
        self.scan_relation = build_source_relation(
            self.destination,
            self.source_table_id,
            [spec for spec in specs if spec.name.lower() in scanned],
            self._source_column_types,
        )
        self.sql_builder.set_source_relation(
            self.source_relation, self._source_column_types, self.scan_relation
        )

    def _discovery_relation(self) -> str:
        """What snapshot discovery reads: the scan relation, unless it also checks casts."""
        if self.sql_builder.failed_cast_checks():
            return self.source_relation
        return self.scan_relation

    def _scanned_column_names(self) -> set:
        """Lower-cased names of the columns the scans around a run read.

        Discovery, the late-row and NULL-key checks and the dedup window read
        the snapshot, arrival, key, dedup and filter columns and nothing else.
        They select from ``scan_relation``, which derives only the
        ``json_columns`` among these, so they don't read the JSON behind the
        value columns: a destination isn't relied on to leave an unreferenced
        derived column unevaluated.
        """
        from dlt_saga.utility.filters import parse_filters

        cfg = self.config
        names = [
            cfg.snapshot_column,
            cfg.arrival_column,
            cfg.dedup_column,
            *(cfg.primary_key or []),
            *(cfg.merge_key or []),
            *(spec.column for spec in parse_filters(cfg.filters) or []),
        ]
        return {name.lower() for name in names if name}

    def _guard_json_columns(self) -> None:
        """Refuse ``json_columns`` that don't fit the source table.

        Each must read a column of the table itself — not another derived one,
        which the relation computes alongside — as must its ``when``
        conditions, and its output name must not shadow one of the table's
        columns.
        """
        table_columns = {col.lower() for col in self._table_columns()}
        problems = []
        for spec in self.config.json_column_specs:
            if spec.name.lower() in table_columns:
                problems.append(
                    f"  - '{spec.name}' is already a column of the source; "
                    f"choose another output name"
                )
            if spec.column.lower() not in table_columns:
                problems.append(
                    f"  - '{spec.name}' reads column '{spec.column}', which is "
                    f"not a column of the source"
                )
            problems += [
                f"  - '{spec.name}' has a 'when' on column '{condition.column}', "
                f"which is not a column of the source"
                for condition in spec.when
                if condition.column.lower() not in table_columns
            ]
        if not problems:
            return
        lines = [
            f"historize.json_columns for '{self.pipeline_name}' doesn't fit "
            f"{self.source_table_id}:",
            *problems,
            f"Available columns: {', '.join(self._table_columns())}",
        ]
        raise ValueError("\n".join(lines))

    def _warn_failed_casts(self, discovery: Optional[SnapshotDiscovery]) -> None:
        """Warn about ``json_columns`` holding values that didn't convert.

        Those values are written as NULL — a payload whose format or field
        names drifted would otherwise go unnoticed. An incremental run's
        discovery already checked the rows it found; full and partial
        refreshes (``discovery`` is None) probe the filtered source, from
        ``--historize-from`` on when given.
        """
        if discovery is not None:
            failed = discovery.failed_casts
        else:
            failed = self._probe_failed_casts()
        specs = {spec.name: spec for spec in self.config.json_column_specs}
        for name in failed:
            spec = specs[name]
            location = f"{spec.column}.{format_json_path(spec.path)}"
            outcome = "left out of the array" if spec.array else "written as NULL"
            self.logger.warning(
                f"{self.pipeline_name}: json_columns '{name}' has values at "
                f"'{location}' that don't convert to {spec.data_type}; they are "
                f"{outcome}. Check the source format, or declare another "
                f"data_type (text keeps the raw value)."
            )

    def _probe_failed_casts(self, scope_sql: Optional[str] = None) -> List[str]:
        """Names of the ``json_columns`` with unconvertible values in the source.

        ``scope_sql`` narrows the probe to the rows a run reads.
        """
        probe_sql = self.sql_builder.build_failed_cast_probe_sql(
            snapshot_from=self.historize_from, scope_sql=scope_sql
        )
        if probe_sql is None:
            return []
        rows = list(self.destination.execute_sql(probe_sql, self.schema))
        if not rows:
            return []
        return [
            name
            for i, (name, _) in enumerate(self.sql_builder.failed_cast_checks())
            if getattr(rows[0], failed_cast_alias(i), 0)
        ]

    def _source_can_reference_real(self, column: str) -> bool:
        """Whether ``column`` is a real (materializable) column of the source."""
        return column.lower() in {col.lower() for col in self._source_columns()}

    def _target_snapshots_missing_from_source(
        self, boundary: str, source_snapshots: List[str]
    ) -> List[str]:
        """Historized snapshots in the replay window that raw no longer has.

        Every target ``valid_from`` at or above the rewind boundary was stamped
        from a real source snapshot (changes, deletion markers, and closes all
        carry snapshot values), so after a replay the window must be
        reconstructible from raw alone. A non-empty result means raw lost part
        of the window — typically partition expiration — and the caller must
        not rewind. Both sides render through the destination's
        ``cast_to_string``, so the set comparison is format-consistent.
        """
        q_vf = self.destination.quote_identifier(self.config.valid_from_column)
        cast_expr = self.destination.cast_to_string(q_vf)
        safe_boundary = self.destination.escape_string_literal(boundary)
        sql = f"""
            SELECT DISTINCT {cast_expr} AS snapshot_val
            FROM {self.target_table_id}
            WHERE {q_vf} >= TIMESTAMP '{safe_boundary}'
        """
        try:
            rows = list(self.destination.execute_sql(sql, self.schema))
        except Exception as exc:
            # A missing target is handled with a friendly error later in the
            # run (_guard_target_exists); don't pre-empt it here.
            if looks_like_missing_table(exc):
                return []
            raise
        target_vals = {row.snapshot_val for row in rows}
        return sorted(target_vals - set(source_snapshots))

    def _resolve_pre_boundary_snapshot(self, min_snapshot: str) -> Optional[str]:
        """Resolve the change-detection baseline for a late-arrival replay.

        The replay's baseline must be stamped strictly before the rewind
        boundary: after the rollback prefix runs, the target's open rows hold
        the state as of the last snapshot below the boundary, and the baseline
        stamp anchors them in the LEAD sequencing. Any value below the boundary
        works (baseline rows are never inserted); the greatest source snapshot
        below it is the natural choice. None (late data predates all history)
        degrades gracefully: no baseline union, and the rollback deletes the
        whole target — a clean rebuild through the incremental path.
        """
        q_snapshot = self.destination.quote_identifier(self.config.snapshot_column)
        cast_expr = self.destination.cast_to_string(f"MAX({q_snapshot})")
        safe_min = self.destination.escape_string_literal(min_snapshot)
        base_where = f"{q_snapshot} < TIMESTAMP '{safe_min}'"
        sql = f"""
            SELECT {cast_expr} AS baseline_snapshot
            FROM {self.scan_relation}
            WHERE {and_filter(self._filter_sql, base_where)}
        """
        rows = list(self.destination.execute_sql(sql, self.schema))
        return rows[0].baseline_snapshot if rows else None

    def _guard_target_exists(self, needs_full: bool) -> None:
        """Fail clearly if an incremental/partial run's historized target is gone.

        An incremental or partial refresh assumes the historized target from the
        prior run still exists (it MERGEs into / clones it). State is keyed on the
        pipeline name, so renaming ``table_name`` / ``schema_name`` still
        finds the prior run's log entry — but the target now lives under a new
        name, so the run would otherwise fail with a raw "table not found".
        Surface the actual cause and the fix instead of that opaque error.
        """
        if needs_full:
            return
        if self.destination.table_exists(self.target_schema, self.target_table_name):
            return
        raise ValueError(
            f"Historized table {self.target_table_id} does not exist, but a prior "
            f"successful run is recorded for pipeline '{self.pipeline_name}'. This "
            f"usually means the historize output table/dataset was renamed (or the "
            f"table was dropped) since the last run. Run "
            f"'saga historize -s \"{self.pipeline_name}\" --full-refresh' to rebuild."
        )

    def _setup_full_reprocess(
        self,
        value_columns: List[str],
        is_partial: bool,
        state: "HistorizeStateManager.PipelineState",
    ) -> None:
        """Prepare for full reprocess: warn if historize_from is being ignored, clear log, create table."""
        if is_partial and not self.partial_refresh and not state.has_successful_run:
            self.logger.warning(
                f"No prior historization run found for {self.pipeline_name}. "
                f"--historize-from {self.historize_from} will be ignored; "
                "running full reprocess instead."
            )
        self.state_manager.clear_log_entries(self.pipeline_name)
        self._create_target_table(value_columns, replace=True)

    def _validate_destination_capabilities(self) -> None:
        """Validate that the destination supports the configured historize options."""
        dest_type = type(self.destination).__name__
        self._validate_json_columns_on_destination()

        if (
            self.config.partition_column
            and not self.destination.supports_partitioning()
        ):
            raise ValueError(
                f"Destination {dest_type} does not support partitioning. "
                f"Remove 'partition_column' from the historize section of "
                f"pipeline '{self.pipeline_name}'."
            )
        if self.config.cluster_columns and not self.destination.supports_clustering():
            raise ValueError(
                f"Destination {dest_type} does not support clustering. "
                f"Remove 'cluster_columns' from the historize section of "
                f"pipeline '{self.pipeline_name}'."
            )
        if self.config.cluster_columns and self._is_databricks_iceberg():
            raise ValueError(
                f"Databricks Iceberg tables do not support cluster_columns. "
                f"Remove 'cluster_columns' from the historize section of "
                f"pipeline '{self.pipeline_name}', or use table_format: delta_uniform "
                f"if you need both Delta and Iceberg compatibility."
            )

    def _validate_json_columns_on_destination(self) -> None:
        """Reject ``json_columns`` combinations the destination can't read.

        The derived relation is a subquery, and a pseudo-column survives
        neither ``SELECT *`` nor a projection, so a pseudo-column snapshot or
        arrival column can't be read through it. An output name the
        destination reserves for pseudo-columns can't be created.
        """
        specs = self.config.json_column_specs
        if not specs:
            return
        for spec in specs:
            if self.destination.is_pseudo_column(spec.name):
                raise ValueError(
                    f"historize.json_columns.{spec.name}: the destination "
                    f"reserves this name for pseudo-columns; choose another "
                    f"output name"
                )
        for key in ("snapshot_column", "arrival_column"):
            column = getattr(self.config, key)
            if self.destination.is_pseudo_column(column):
                raise ValueError(
                    f"historize.json_columns can't be combined with the "
                    f"pseudo-column {key} '{column}' in '{self.pipeline_name}': "
                    f"the source is read through a subquery, which doesn't "
                    f"carry pseudo-columns. Use a real column as {key}."
                )

    def _is_databricks_iceberg(self) -> bool:
        table_format = self.config.table_format or "native"
        return (
            table_format == "iceberg"
            and type(self.destination).__name__ == "DatabricksDestination"
        )

    def _create_cluster_columns(self) -> Optional[List[str]]:
        """Clustering for a newly created target: explicit config, else the default.

        The default, ``[valid_to, valid_from]``, is the key every SCD2 read
        filters on — ``valid_to IS NULL`` for current state, ``valid_from <= T
        < valid_to`` for as-of — and the one the incremental MERGE matches
        open rows by. It applies at create time only; an existing table keeps
        its clustering unless ``cluster_columns`` is set explicitly (see
        ``_reconcile_layout``). An explicit empty list creates an unclustered
        table.
        """
        if self.config.cluster_columns is not None:
            return list(self.config.cluster_columns) or None
        if not self.destination.supports_clustering() or self._is_databricks_iceberg():
            return None
        if not self.config.has_validity_end:
            # One row per key: valid_from is what "changed since T" reads filter on.
            return [self.config.valid_from_column]
        return [self.config.valid_to_column, self.config.valid_from_column]

    @property
    def _rebuild_command(self) -> str:
        # Scoped to THIS pipeline — a bare `saga historize --full-refresh` (no
        # selector) would reprocess every historized table.
        return f'saga historize -s "{self.pipeline_name}" --full-refresh'

    def _reconcile_layout(self) -> None:
        """Enforce an explicit partition/cluster config on the existing target.

        ``CREATE TABLE`` applies the layout only when the table is created, so
        a config edit after the first run would otherwise never reach the
        table. Only *explicit* settings are enforced: an unset
        ``cluster_columns`` leaves whatever the table has (the create-time
        default never re-lays-out a table nobody asked to change). Clustering
        is reconciled in place — spec-only, the warehouse reclusters lazily.
        Partitioning can't be, so a mismatch is reported and left for a full
        refresh. A dedup window is checked against the resulting layout.
        Best-effort — never fails the historize run.
        """
        cfg = self.config
        if (
            cfg.partition_column is None
            and cfg.cluster_columns is None
            and not cfg.dedup_window_key
        ):
            return
        # A full refresh just created the table with the configured layout.
        if self.full_refresh or not self.destination.supports_clustering_reconcile():
            self._warn_unpruned_dedup_window(None)
            return
        try:
            layout = self.destination.get_table_layout(
                self.target_schema, self.target_table_name
            )
            if layout is None:
                return
            self._check_partitioning(layout)
            self._reconcile_clustering(layout)
            self._warn_unpruned_dedup_window(layout)
        except Exception as exc:
            self.logger.warning(
                "Failed to reconcile layout of %s.%s: %s",
                self.target_schema,
                self.target_table_name,
                exc,
            )

    def _check_partitioning(self, layout: "TableLayout") -> None:
        desired = self.config.partition_column
        if not desired:
            return
        # Destinations that can't combine the two create the table clustered
        # and unpartitioned whenever it has clustering, configured or the
        # create-time default, so that's not a mismatch.
        if (
            self.config.cluster_columns or layout.cluster_columns
        ) and not self.destination.supports_clustering_on_partitioned_table():
            return
        current = layout.partition_column
        if current is not None and current.lower() == desired.lower():
            return
        self.logger.warning(
            "Historized table %s is partitioned by %s but historize.partition_column "
            "is '%s'. Partitioning can't be changed in place — run '%s' to rebuild "
            "with the configured layout.",
            self._target_display,
            f"'{current}'" if current else "nothing",
            desired,
            self._rebuild_command,
        )

    def _reconcile_clustering(self, layout: "TableLayout") -> None:
        desired = self.config.cluster_columns
        if desired is None:
            return
        current = layout.cluster_columns
        if [c.lower() for c in current] == [c.lower() for c in desired]:
            return
        if (
            layout.partition_column
            and not self.destination.supports_clustering_on_partitioned_table()
        ):
            self.logger.warning(
                "Historized table %s is partitioned by '%s', so historize."
                "cluster_columns %s can't be applied in place — run '%s' to rebuild "
                "with the configured layout.",
                self._target_display,
                layout.partition_column,
                list(desired),
                self._rebuild_command,
            )
            return
        self.destination.set_clustering_columns(
            self.target_schema, self.target_table_name, list(desired)
        )
        layout.cluster_columns = list(desired)
        self.logger.info(
            "Reconciled clustering on %s: %s → %s",
            self._target_display,
            current or "none",
            list(desired) or "none",
        )

    def _check_config_changes(self, state) -> None:
        """Refuse a run whose config no longer matches the stored history.

        Runs for every mode, partial refresh included: a change to the keys,
        the strategy or the hashed columns affects every stored row, and a
        partial refresh is no substitute for the full refresh that applies it.
        A full refresh applies the new config by rebuilding, so it passes. An
        edit that only narrows change detection is not refused; it applies
        from this run on and is logged so the point it took effect is visible.
        """
        changes = self.state_manager.fingerprint_changes(state, self.config)
        if self.full_refresh:
            return
        if changes.blocking:
            self._raise_config_changed_error(changes)
        if changes.narrowed:
            lines = changes.describe(changes.narrowed)
            if "exclude_columns" in changes.narrowed:
                lines.append(
                    f"  (an excluded column already on {self._target_display} "
                    f"keeps its history and gets NULL in new versions; "
                    f"'{self._rebuild_command}' or dropping the column by hand "
                    f"removes it)"
                )
            self.logger.info(
                f"Change detection narrowed for {self.pipeline_name}; applies "
                f"from this run on, existing versions are kept:\n" + "\n".join(lines)
            )

    def _raise_config_changed_error(self, changes: "FingerprintChanges") -> None:
        """Raise a ValueError with a human-readable diff of config changes."""
        previous, current = changes.previous, changes.current
        lines = changes.describe(changes.blocking + changes.narrowed)
        if previous.get("strategy") == "scd1" and current.get("strategy") == "scd2":
            lines.append(
                "  (scd1 kept only the latest version per key — the rebuilt "
                "scd2 history starts from what the source still holds)"
            )
        if (
            previous.get("delivery") == "full"
            and current.get("delivery") == "incremental"
            and previous.get("track_deletions") != current.get("track_deletions")
        ):
            lines.append(
                "  (track_deletions follows delivery unless set; incremental "
                "deliveries have no deletions, so the rebuilt history has no "
                "deletion markers)"
            )
        if "is_deleted_output" in changes.blocking:
            lines.append(
                f"  (is_deleted_output: whether the table has the "
                f"{self.config.is_deleted_column} column, which track_deletions "
                "and deletion_keys add to an scd1 table)"
            )
        diff = "\n".join(lines)
        rebuild_cmd = f"Run '{self._rebuild_command}' to rebuild."
        is_partial = self.partial_refresh or self.historize_from is not None
        if is_partial:
            suffix = (
                "Note: --partial-refresh and --historize-from are not substitutes "
                "for semantic config changes (PK, strategy, tracked columns).\n"
                + rebuild_cmd
            )
        else:
            suffix = rebuild_cmd
        raise ValueError(f"Historization config changed:\n{diff}\n{suffix}")

    def _discover_value_columns(self) -> List[str]:
        """Discover non-PK, non-system columns from the source table."""
        columns = self.sql_builder.select_value_columns(self._source_columns())

        if not columns:
            hint = (
                f" exclude_columns {self.config.exclude_columns} leaves none."
                if self.config.exclude_columns
                else " Check that the table exists and has non-system columns."
            )
            raise ValueError(f"No value columns found in {self.source_table_id}.{hint}")

        hash_columns = self.sql_builder._get_hash_columns(columns)
        if not hash_columns:
            hint = ""
            if self.config.ignore_columns:
                hint = (
                    f" ignore_columns {self.config.ignore_columns} covers all "
                    f"value columns — every row will hash the same, so no SCD2 "
                    f"changes will ever be detected."
                )
            elif self.config.track_columns:
                hint = (
                    f" track_columns {self.config.track_columns} does not match "
                    f"any columns in the source table."
                )
            raise ValueError(
                f"Change-detection hash for '{self.pipeline_name}' would be built "
                f"over zero columns.{hint} Adjust track_columns or ignore_columns."
            )

        self.logger.debug(
            f"Discovered {len(columns)} value columns for change detection"
        )
        return columns

    def _guard_order_by(self, value_columns: List[str]) -> None:
        """Refuse scd1 ranking columns the historized table won't carry.

        Each run ranks incoming versions against the stored row, so every
        ``order_by`` column must exist on both sides: a value column, or
        ``snapshot_column`` (stored as ``valid_from``). A primary-key or
        system column would rank on the source side only.
        """
        carried = {c.lower() for c in value_columns}
        snapshot = self.config.snapshot_column.lower()
        missing = [
            col
            for col in self.config.effective_order_by
            if col.lower() != snapshot and col.lower() not in carried
        ]
        if not missing:
            return
        raise ValueError(
            f"historize.order_by for '{self.pipeline_name}' names column(s) "
            f"{missing} that the historized table doesn't carry. scd1 compares "
            f"each new version against the stored row, so order_by may only "
            f"name value columns or snapshot_column "
            f"('{self.config.snapshot_column}'). Value columns: "
            f"{', '.join(value_columns)}"
        )

    def _prepare_existing_target(
        self, needs_full: bool, value_columns: List[str]
    ) -> List[str]:
        """Check and reconcile the target a non-full run is about to write into.

        A full reprocess recreates the target from the source's columns, so
        it needs neither; every other mode writes into the existing table,
        which must exist and be brought in line with what the source has
        become. Returns the value columns to write.
        """
        self._guard_target_exists(needs_full)
        if needs_full:
            return value_columns
        return self._reconcile_target_columns(value_columns)

    def _reconcile_target_columns(self, value_columns: List[str]) -> List[str]:
        """Bring the existing target's value columns in line with the source.

        The target was created from the source's columns at the time and
        every write lists columns by name, so source schema drift would
        otherwise fail the run or, under scd1, leave a dropped column's stale
        value on an updated row. Runs before any write, in every mode that
        writes into the existing table (incremental, partial refresh, a
        late-arrival replay):

        - A column the source gained is added to the target with the source's
          type. Rows written before it existed hold NULL; the next version of
          a key with a value opens as usual, since from unknown to known is a
          change.
        - A column the source dropped stays on the target, keeping its
          history, and is read from the source as a typed NULL
          (``HistorizeSqlBuilder.set_absent_source_columns``), so a key's next
          version carries NULL rather than a value the source no longer
          delivers. Warned about the first run it is missing. A column added
          to ``exclude_columns`` after the target was built goes the same way,
          minus the warning — and minus the hash, so excluding it opens no
          versions.
        - A struct column (or array of structs) that gained or lost fields is
          the nested form of the two cases above and goes the same way, on a
          destination that supports it: the target's struct is widened with
          the new fields (NULL on earlier rows) and every source read
          reshapes the value to the target's field order, with a field the
          source dropped read as NULL (``_reconcile_nested_fields``). The row
          hash serialises a struct field by field, so a widened struct whose
          new field is NULL on both sides hashes the same, and only a key
          with a value there opens a version — as for a new column.
        - A column whose type changed is refused, a nested scalar's included:
          the stored history can't take the new type in place, and a widening
          the destination would accept still changes the string-serialised
          hash of every row.

        Returns the value columns to write: the source's, followed by the
        dropped ones. Schema drift is not a config change, so it never trips
        the full-refresh prompt.
        """
        target_columns = self.destination.list_table_columns(
            self.target_schema, self.target_table_name
        )
        target_types = {name.lower(): (name, dtype) for name, dtype in target_columns}
        nested = self._guard_column_types(target_types, value_columns)
        self._reconcile_nested_fields(nested)

        added = [c for c in value_columns if c.lower() not in target_types]
        for column in added:
            self.destination.add_column(
                self.target_schema,
                self.target_table_name,
                column,
                self._source_column_type(column) or "",
            )
        if added:
            self.logger.info(
                f"Added column(s) {added} to {self._target_display}: new in "
                f"{self.source_table_id}; rows written before now hold NULL"
            )

        carried = {c.lower() for c in value_columns}
        carried |= {c.lower() for c in self.config.primary_key}
        carried |= {c.lower() for c in self.sql_builder._output_exclude}
        absent = [
            (name, dtype)
            for lower, (name, dtype) in target_types.items()
            if lower not in carried
        ]
        if not absent:
            return value_columns
        # A column the target has and the source read doesn't is read as NULL
        # either way; only the reporting differs. Excluded by config is a
        # choice, announced once by the fingerprint check when it took effect.
        excluded = {c.lower() for c in self.config.exclude_columns}
        dropped = [name for name, _ in absent if name.lower() not in excluded]
        if dropped:
            self._warn_dropped_columns(dropped)
        kept = [name for name, _ in absent if name.lower() in excluded]
        if kept:
            self.logger.debug(
                f"Column(s) {kept} are in exclude_columns but still on "
                f"{self._target_display}; read as NULL"
            )
        self.sql_builder.set_absent_source_columns(dict(absent))
        return list(value_columns) + [name for name, _ in absent]

    def _guard_column_types(
        self,
        target_types: Dict[str, Tuple[str, str]],
        value_columns: List[str],
    ) -> List[Tuple[str, ColumnType, ColumnType, TypeReconciliation]]:
        """Refuse a source column whose type differs from the target's.

        A table column's type comes from the destination's own catalog, as the
        target's does, and the target's column was created from the source's,
        so the spellings match unless the type really changed. A derived
        column's is the type its ``json_columns`` entry declares, compared
        through the destination's spelling of it.

        A nested type that differs only in its fields is not a change but
        drift, on a destination that can take it in place; those are returned
        as ``(column, target type, source type, reconciliation)`` for
        ``_reconcile_nested_fields``, and a key column is never among them —
        its value must match the stored key exactly. A nested scalar whose
        type changed is refused with its dotted path.
        """
        normalize = self.destination.normalize_type_name
        changed: List[str] = []
        nested: List[Tuple[str, ColumnType, ColumnType, TypeReconciliation]] = []
        keys = {c.lower() for c in self.config.primary_key}
        for column in list(self.config.primary_key) + list(value_columns):
            stored = target_types.get(column.lower())
            source_type = self._source_column_type(column)
            if stored is None or source_type is None:
                continue
            if normalize(source_type) == normalize(stored[1]):
                continue
            reconciled = self._reconcile_nested_type(stored[1], source_type)
            if reconciled is not None and column.lower() not in keys:
                target_parsed, source_parsed, outcome = reconciled
                if outcome.compatible:
                    nested.append((column, target_parsed, source_parsed, outcome))
                    continue
                changed.append(f"{column}.{outcome.conflict}")
                continue
            changed.append(
                f"{column}: {stored[1]} in the historized table, "
                f"{source_type} in the source"
            )
        if changed:
            lines = [
                f"Source {self.source_table_id} changed the type of column(s) the "
                f"historized table {self._target_fqn} already holds:"
            ]
            lines += [f"  - {line}" for line in changed]
            lines.append(
                f"A column's type can't be changed in place. Revert the source, or "
                f"run '{self._rebuild_command}' to rebuild the history with the new "
                f"type from what the source still holds."
            )
            raise ValueError("\n".join(lines))
        return nested

    def _reconcile_nested_type(
        self, stored_spelling: str, source_spelling: str
    ) -> Optional[Tuple[ColumnType, ColumnType, TypeReconciliation]]:
        """Compare two nested spellings field by field, or ``None``.

        ``None`` when the destination does not reconcile nested fields, when
        either spelling is not parseable, or when neither side is nested —
        in each case the caller falls back to spelling comparison, which
        reads a difference as a type change.
        """
        if not self.destination.supports_nested_evolution():
            return None
        target_parsed = self._parsed_type(stored_spelling)
        source_parsed = self._parsed_type(source_spelling)
        if target_parsed is None or source_parsed is None:
            return None
        if not (target_parsed.is_nested or source_parsed.is_nested):
            return None
        outcome = reconcile_types(
            target_parsed, source_parsed, self.destination.normalize_type_name
        )
        return target_parsed, source_parsed, outcome

    def _reconcile_nested_fields(
        self, nested: List[Tuple[str, ColumnType, ColumnType, TypeReconciliation]]
    ) -> None:
        """Take a nested column's field drift in place.

        Fields the source gained widen the target's column; every source read
        of the column then goes through the destination's reshape to the
        target's (now merged) type, which puts the fields in the target's
        order and reads a field the source dropped as NULL — so the hash, the
        insert and the stored rows all agree on one shape. Reshaping is also
        what keeps a field order change from reading as a change of value.
        """
        if not nested:
            return
        expressions: Dict[str, str] = {}
        removed: List[str] = []
        for column, target_parsed, source_parsed, outcome in nested:
            if outcome.added:
                self.destination.widen_column_type(
                    self.target_schema,
                    self.target_table_name,
                    column,
                    target_parsed,
                    outcome.merged,
                )
                self.logger.info(
                    f"Added nested field(s) {[f'{column}.{p}' for p in outcome.added]} "
                    f"to {self._target_display}: new in {self.source_table_id}; "
                    f"rows written before now hold NULL there"
                )
            removed.extend(f"{column}.{p}" for p in outcome.removed)
            expressions[column] = self.destination.reshape_expression(
                self.destination.quote_identifier(column), source_parsed, outcome.merged
            )
        if removed:
            self._warn_removed_nested_fields(removed)
        self.sql_builder.set_reshaped_source_columns(expressions)

    def _warn_removed_nested_fields(self, removed: List[str]) -> None:
        """Report nested fields the source no longer has, loudly the first time.

        The log records nested paths next to the column names
        (``_recorded_source_columns``), so the judgement is the same as for
        a dropped column: new since the last run warns, already absent then
        logs at debug.
        """
        previous = self.state_manager.get_last_source_columns(self.pipeline_name)
        previous_lower = None if previous is None else {c.lower() for c in previous}
        new = [
            p for p in removed if previous_lower is None or p.lower() in previous_lower
        ]
        if new:
            self.logger.warning(
                f"Source {self.source_table_id} no longer has nested field(s) "
                f"{new}. {self._target_display} keeps them with their history; "
                f"new versions carry NULL there."
            )
        old = [p for p in removed if p not in new]
        if old:
            self.logger.debug(
                f"Nested field(s) {old} still absent from {self.source_table_id}; "
                f"read as NULL"
            )

    def _source_column_type(self, column: str) -> Optional[str]:
        """The destination type ``column`` has in the source relation.

        A table column's comes from the catalog; a derived column's is the
        type its ``json_columns`` entry casts to, the one a full reprocess
        creates it with. ``None`` for a column the relation doesn't have.
        """
        for spec in self.config.json_column_specs:
            if spec.name.lower() == column.lower():
                return json_column_native_type(self.destination, spec)
        return self._source_column_types.get(column.lower())

    def _warn_dropped_columns(self, dropped: List[str]) -> None:
        """Report columns the source no longer has, loudly only the first time.

        A drop is often unintended upstream, but it is permanent: without the
        last run's column list the warning would repeat on every run and be
        tuned out. Unknown (older log rows) counts as first time.
        """
        previous = self.state_manager.get_last_source_columns(self.pipeline_name)
        previous_lower = None if previous is None else {c.lower() for c in previous}
        new = [
            c for c in dropped if previous_lower is None or c.lower() in previous_lower
        ]
        if new:
            self.logger.warning(
                f"Source {self.source_table_id} no longer has column(s) {new}. "
                f"{self._target_display} keeps them with their history; new "
                f"versions carry NULL."
            )
        old = [c for c in dropped if c not in new]
        if old:
            self.logger.debug(
                f"Column(s) {old} still absent from {self.source_table_id}; "
                f"read as NULL"
            )

    def _ensure_target_schema(self) -> None:
        """Create the schema holding the historize log and target if missing.

        Historize has no dlt load to create it, as ingest does. Destinations
        with schema-level access management (BigQuery) sync it with its
        access; a failed sync falls back to a plain create.
        """
        sync_with_access = getattr(self.destination, "sync_dataset_and_access", None)
        if callable(sync_with_access) and sync_with_access(self.target_schema):
            return
        self.destination.ensure_schema_exists(self.target_schema)

    def _create_target_table(
        self, value_columns: List[str], replace: bool = False
    ) -> None:
        """Create the historized target table."""
        if replace:
            # DROP first — BigQuery/Databricks rejects CREATE OR REPLACE TABLE
            # when the new spec changes partitioning or clustering.
            drop_sql = self.sql_builder.build_drop_target_table_sql()
            self.destination.execute_sql(drop_sql, self.schema)

        sql = self.sql_builder.build_create_target_table_sql(
            value_columns,
            replace=replace,
            cluster_columns=self._create_cluster_columns(),
        )
        self.destination.execute_sql(sql, self.schema)
        action = "Replaced" if replace else "Created"
        self.logger.info(f"{action} historized table: {self.target_table_id}")

    def _resolve_max_snapshot(self) -> Optional[str]:
        """The source's latest snapshot, read before a whole-source reprocess.

        Used both as the reprocess upper bound and as the recorded baseline.
        Reading it afterwards would record a snapshot that arrived between the
        reprocess read and the max read as "processed" — the next run then
        discovers nothing past it and that snapshot is skipped forever.
        Bounding the reads with <= max keeps the baseline exactly in step with
        what was historized. ``None`` for an empty or fully-filtered source.
        """
        q_snapshot = self.destination.quote_identifier(self.config.snapshot_column)
        cast_max = self.destination.cast_to_string(f"MAX({q_snapshot})")
        max_sql = (
            f"SELECT {cast_max} AS last_snapshot "
            f"FROM {self.scan_relation}{filter_where_clause(self._filter_sql)}"
        )
        max_rows = list(self.destination.execute_sql(max_sql, self.schema))
        return max_rows[0].last_snapshot if max_rows else None

    def _run_full_reprocess(
        self, value_columns: List[str], started_at: datetime
    ) -> Dict[str, Any]:
        """Execute full reprocess: rebuild entire historized table from all raw data."""
        self.logger.info(
            f"Historizing {self.pipeline_name} → {self._target_display}: "
            "all snapshots (full reprocess)"
        )

        tgt = self.target_table_id
        max_snapshot = self._resolve_max_snapshot()

        # An empty/fully-filtered source has no snapshot, so no baseline exists.
        # Skip processing and the log entry rather than record a NULL-snapshot
        # "completed" run: such an entry poisons state (the next run reads it as
        # the baseline and feeds NULL into snapshot discovery). The target table
        # was already (re)created empty by _setup_full_reprocess; the next run
        # re-runs full reprocess, which is correct — nothing has been historized.
        if max_snapshot is None:
            self.logger.info(
                f"Source for {self.pipeline_name} is empty; nothing to historize. "
                "No baseline recorded."
            )
            return {
                "mode": "full_reprocess",
                "snapshots_processed": "all",
                "new_or_changed_rows": 0,
                "deleted_rows": 0,
            }

        sql = self.sql_builder.build_full_reprocess_sql(
            value_columns, snapshot_upper_bound=max_snapshot
        )
        self.logger.debug(f"Full reprocess SQL ({len(sql)} chars)")
        written = self.destination.execute_dml(sql, self.schema)

        finished_at = datetime.now(timezone.utc)

        if self.config.track_deletions:
            # The statement's count doesn't tell deletion markers from versions.
            stats_sql = f"""
                SELECT SUM(CASE WHEN {self.config.is_deleted_column} THEN 1 ELSE 0 END) AS deleted_rows
                FROM {tgt}
            """
            rows = list(self.destination.execute_sql(stats_sql, self.schema))
            deleted = (rows[0].deleted_rows if rows else 0) or 0
        else:
            deleted = 0
        new_or_changed = written - deleted
        self.logger.debug(
            f"Full reprocess complete for {self.pipeline_name}: "
            f"{new_or_changed:,} rows, {deleted:,} deletions"
        )

        self._log_completed_run(
            max_snapshot,
            new_or_changed,
            deleted,
            started_at,
            is_full_reprocess=True,
            finished_at=finished_at,
        )

        return {
            "mode": "full_reprocess",
            "snapshots_processed": "all",
            "new_or_changed_rows": new_or_changed,
            "deleted_rows": deleted,
        }

    def _run_incremental(
        self,
        value_columns: List[str],
        started_at: datetime,
        new_snapshots: List[str],
        baseline_snapshot: Optional[str],
    ) -> Dict[str, Any]:
        """Execute incremental historization: process only new snapshots.

        ``baseline_snapshot`` is the change-detection reference: normally the
        watermark (last historized snapshot), or the resolved pre-boundary
        snapshot when a late-arrival rewind replays a window that starts at or
        below the watermark. None means no baseline exists (replay from the
        beginning of history).
        """
        self.logger.info(
            f"Historizing {self.pipeline_name} → {self._target_display}: "
            f"{len(new_snapshots)} new snapshot(s)"
        )

        # Reference snapshot for LEAD-based change detection
        last_historized = baseline_snapshot

        # Build and execute incremental SQL. rollback_prefix=True makes the in-place
        # write re-entrant: a crash between this SQL and the log write leaves the
        # watermark un-advanced, so the next run re-runs the same batch — the prefix
        # undoes the prior attempt first, preventing duplicated history.
        sql = self.sql_builder.build_incremental_sql(
            value_columns=value_columns,
            new_snapshots=new_snapshots,
            last_historized_snapshot=last_historized,
            rollback_prefix=True,
        )
        self.logger.debug(f"Incremental SQL ({len(sql)} chars)")

        t_sql = time.time()
        new_or_changed, deleted = self._script_counts(
            self.destination.execute_sql(sql, self.schema)
        )
        self.logger.debug(f"Incremental SQL executed in {time.time() - t_sql:.1f}s")

        finished_at = datetime.now(timezone.utc)
        self.logger.debug(
            f"Incremental historization complete for {self.pipeline_name}: "
            f"{len(new_snapshots)} snapshot(s), {new_or_changed} changes, "
            f"{deleted} deletions"
        )

        # Log with last snapshot value for state tracking
        self._log_completed_run(
            new_snapshots[-1],
            new_or_changed,
            deleted,
            started_at,
            is_full_reprocess=False,
            finished_at=finished_at,
        )

        return {
            "mode": "incremental",
            "snapshots_processed": len(new_snapshots),
            "new_or_changed_rows": new_or_changed,
            "deleted_rows": deleted,
            # The rollback prefix removed everything dated from here on.
            "rebuilt_from": new_snapshots[0],
        }

    def _run_scd1(
        self,
        value_columns: List[str],
        started_at: datetime,
        needs_full: bool,
        is_partial: bool,
        new_snapshots: Optional[List[str]],
        lookback: Optional[Tuple[str, str]] = None,
    ) -> Dict[str, Any]:
        """Merge the latest version per key into the target (``strategy: scd1``).

        One statement serves every mode (see ``build_scd1_sql``); the modes
        differ only in which source rows are in scope. A partial refresh runs
        in place — re-merging a window can't move a key off its highest-ranked
        version, so there is no history to unwind and nothing to clone. It
        also can't remove a version that has since left the source; that takes
        a full refresh. (A key leaving the *snapshots*, with ``track_deletions``,
        is a deletion and is applied in every mode.)

        ``lookback`` (see :meth:`_watermark_lookback`) extends an incremental
        run's read below the watermark, in the same statement: a row already
        merged ranks level with or below the stored one and writes nothing.
        """
        if needs_full:
            return self._run_scd1_full(value_columns, started_at)
        if is_partial:
            return self._run_scd1_partial(value_columns, started_at)

        snapshots = list(new_snapshots or [])
        read_range = snapshots
        reread = ""
        if lookback is not None:
            start, watermark = lookback
            # A late-arrival replay may already start further back.
            start = min([start, *snapshots[:1]], key=datetime.fromisoformat)
            read_range = [start, snapshots[-1] if snapshots else watermark]
            reread = f", re-reading from {start}"
        self.logger.info(
            f"Historizing {self.pipeline_name} → {self._target_display}: "
            f"{len(snapshots)} new snapshot(s){reread} (scd1)"
        )
        changed, deleted = self._execute_scd1(
            self.sql_builder.build_scd1_sql(value_columns, snapshots=read_range)
        )
        self._log_completed_run(
            read_range[-1], changed, deleted, started_at, is_full_reprocess=False
        )
        stats: Dict[str, Any] = {
            "mode": "incremental",
            "snapshots_processed": len(snapshots),
            "new_or_changed_rows": changed,
            "deleted_rows": deleted,
        }
        if lookback is not None:
            stats["lookback_from"] = read_range[0]
        return stats

    def _run_scd1_full(
        self, value_columns: List[str], started_at: datetime
    ) -> Dict[str, Any]:
        """Rebuild the scd1 target from the whole source (recreated empty first)."""
        max_snapshot = self._resolve_max_snapshot()
        if max_snapshot is None:
            self.logger.info(
                f"Source for {self.pipeline_name} is empty; nothing to historize. "
                "No baseline recorded."
            )
            return {**self._empty_stats("full_reprocess"), "snapshots_processed": "all"}

        self.logger.info(
            f"Historizing {self.pipeline_name} → {self._target_display}: "
            "all snapshots (full reprocess, scd1)"
        )
        changed, deleted = self._execute_scd1(
            self.sql_builder.build_scd1_sql(
                value_columns, snapshot_upper_bound=max_snapshot, target_is_empty=True
            )
        )
        self._log_completed_run(
            max_snapshot, changed, deleted, started_at, is_full_reprocess=True
        )
        return {
            "mode": "full_reprocess",
            "snapshots_processed": "all",
            "new_or_changed_rows": changed,
            "deleted_rows": deleted,
        }

    def _run_scd1_partial(
        self, value_columns: List[str], started_at: datetime
    ) -> Dict[str, Any]:
        """Re-merge the source from the partial-refresh boundary, in place."""
        effective_from_date, snapshots, _ = self._resolve_partial_window(
            self.target_schema, with_lag_reference=False
        )
        if not snapshots:
            return self._empty_stats("partial_refresh")

        self.logger.info(
            f"Historizing {self.pipeline_name} → {self._target_display} from "
            f"{effective_from_date}: {len(snapshots)} snapshot(s) to reprocess (scd1)"
        )
        changed, deleted = self._execute_scd1(
            self.sql_builder.build_scd1_sql(value_columns, snapshots=snapshots)
        )
        self._write_partial_log(
            effective_from_date, snapshots, changed, deleted, started_at
        )
        return {
            "mode": "partial_refresh",
            "snapshots_processed": len(snapshots),
            "new_or_changed_rows": changed,
            "deleted_rows": deleted,
        }

    def _execute_scd1(self, sql: str) -> Tuple[int, int]:
        """Run scd1 SQL; return ``(new_or_changed, deleted)`` rows written.

        With deletions tracked the SQL is a script that ends by selecting both
        counts; otherwise it is one statement and its affected-row count is
        the number written.
        """
        self.logger.debug(f"SCD1 SQL ({len(sql)} chars)")
        if not self.sql_builder.scd1_reports_own_counts:
            return self.destination.execute_dml(sql, self.schema), 0
        return self._script_counts(self.destination.execute_sql(sql, self.schema))

    def _execute_insert_only(
        self,
        state: "HistorizeStateManager.PipelineState",
        started_at: datetime,
        init_start: float,
    ) -> Dict[str, Any]:
        """Insert each key not yet stored (``strategy: insert_only``).

        Every kind of run is the same statement over different source rows
        (see ``build_insert_only_sql``): a full reprocess recreates the
        target and reads every snapshot, a partial refresh deletes the stored
        rows from its boundary and reads the snapshots from there, an
        incremental run reads the snapshots above the watermark. Snapshots
        are processed in batches of ``batch_max_rows``, each recorded as it
        completes, so the watermark advances batch by batch.

        An incremental run first inserts the rows that arrived late, at or
        below the watermark. Those are read by the predicate that detected
        them rather than by replaying their snapshots: every other row down
        there has been through the insert already. They go first because
        the predicate is anchored on the last recorded run, which the first
        recorded batch replaces.
        """
        timings: Dict[str, float] = {}
        is_partial = self.partial_refresh or self.historize_from is not None
        needs_full = self.full_refresh or not state.has_successful_run
        mode = (
            "full_reprocess"
            if needs_full
            else "partial_refresh"
            if is_partial
            else "incremental"
        )

        boundary: Optional[str] = None
        late_scope: Optional[str] = None
        late_snapshots = 0
        if needs_full:
            discovery = self._discover_with_row_counts(
                self.state_manager.PipelineState()
            )
        elif is_partial:
            boundary = self._resolve_partial_boundary()
            discovery = self._discover_with_row_counts(state, from_snapshot=boundary)
        else:
            discovery = self._discover_with_row_counts(state)
            late_scope, late_snapshots = self._late_rows_scope(state)

        if not needs_full and not discovery.snapshots and late_scope is None:
            timings["init"] = time.time() - init_start
            self.logger.info(f"No new snapshots to historize for {self.pipeline_name}")
            return {**self._empty_stats(mode), "timings": timings}

        self._guard_null_primary_keys(discovery)
        if late_scope is not None:
            self._check_rows_below_watermark(late_scope, discovery)
        self._warn_failed_casts(discovery)

        value_columns = self._discover_value_columns()
        if self.config.dedup_window_key:
            self._guard_dedup_window_column(value_columns)
        value_columns = self._prepare_existing_target(needs_full, value_columns)
        timings["init"] = time.time() - init_start

        t = time.time()
        if needs_full:
            self._setup_full_reprocess(value_columns, is_partial, state)
        elif boundary is not None:
            self.destination.execute_sql(
                self.sql_builder.build_delete_from_sql(boundary), self.schema
            )
            self.state_manager.clear_log_entries_from(self.pipeline_name, boundary)
        timings["setup"] = time.time() - t

        t = time.time()
        inserted = 0
        if late_scope is not None:
            inserted += self._insert_only_late_rows(
                value_columns, late_scope, state, started_at
            )
        inserted += self._insert_only_snapshots(
            value_columns, discovery, started_at, needs_full
        )
        timings["execute"] = time.time() - t

        return {
            "mode": mode,
            "snapshots_processed": "all"
            if needs_full
            else len(discovery.snapshots) + late_snapshots,
            "new_or_changed_rows": inserted,
            "deleted_rows": 0,
            "timings": timings,
        }

    def _discover_with_row_counts(
        self,
        state: "HistorizeStateManager.PipelineState",
        from_snapshot: Optional[str] = None,
    ) -> SnapshotDiscovery:
        """Snapshots to process with their row counts, plus the key/cast checks."""
        return self.state_manager.discover_unprocessed_snapshots(
            state=state,
            source_table_id=self._discovery_relation(),
            snapshot_column=self.config.snapshot_column,
            filter_sql=self._filter_sql,
            primary_key=self.sql_builder.guarded_key_columns,
            min_snapshot_inclusive=from_snapshot,
            cast_checks=self.sql_builder.failed_cast_checks(),
            with_row_counts=self.config.batch_max_rows is not None,
        )

    def _late_rows_scope(
        self, state: "HistorizeStateManager.PipelineState"
    ) -> Tuple[Optional[str], int]:
        """WHERE body selecting the late rows to insert, and how many snapshots hold them.

        ``(None, 0)`` when there are none. Detection reads no further back
        than ``late_arrival_window_days``, so late snapshots older than that
        are neither inserted nor reported.
        """
        late = self._find_late_arrivals(state)
        if not late or not late.min_snapshot:
            return None, 0
        self.logger.info(
            f"{self.pipeline_name}: {late.snapshot_count} snapshot(s) at or "
            f"below the watermark hold late-arriving rows "
            f"(earliest: {late.min_snapshot}); inserting those rows"
        )
        scope = self.state_manager.late_rows_predicate(
            state,
            self.config.snapshot_column,
            self.config.arrival_column,
            min_snapshot=late.min_snapshot,
        )
        return scope, late.snapshot_count

    def _guard_dedup_window_column(self, value_columns: List[str]) -> None:
        """Refuse a dedup window the stored rows can't be bounded by, before any write.

        Raises:
            ValueError: the dedup window column is missing from the source or
                not carried into the historized table, or its type can't
                carry the configured window.
        """
        column = self.config.dedup_column or ""
        key = self.config.dedup_window_key
        remedy = (
            f"Set dedup_window_column to a source column that is carried into "
            f"the historized table, or remove {key} to check the whole table."
        )
        if self._source_column_type(column) is None:
            raise ValueError(
                f"historize.{key} bounds the stored-key check on '{column}', "
                f"which {self.source_table_id} doesn't have. {remedy}"
            )
        carried = {c.lower() for c in [*self.sql_builder.primary_key, *value_columns]}
        if column.lower() not in carried:
            raise ValueError(
                f"historize.{key} bounds the stored-key check on '{column}', "
                f"which the historized table doesn't have: snapshot_column, "
                f"saga's own columns and exclude_columns are not carried into "
                f"it. {remedy}"
            )
        self.sql_builder.stored_scope_literal_keyword(self._dedup_column_type())

    def _warn_unpruned_dedup_window(self, layout: Optional["TableLayout"]) -> None:
        """Warn when the target's layout gives the dedup window nothing to prune by.

        ``layout`` is the table's own; ``None`` judges the layout a new table
        is created with.
        """
        dest = self.destination
        if not self.config.dedup_window_key:
            return
        if not (dest.supports_partitioning() or dest.supports_clustering()):
            return
        if layout is None:
            partition_column = self.config.partition_column
            cluster_columns = self._create_cluster_columns() or []
        else:
            partition_column = layout.partition_column
            cluster_columns = layout.cluster_columns
        warning = self.config.dedup_window_layout_warning(
            partition_column, cluster_columns
        )
        if warning:
            self.logger.warning(f"{self.pipeline_name}: {warning}")

    def _dedup_column_type(self) -> str:
        """Catalog type of the dedup window column in the source relation."""
        return self._source_column_type(self.config.dedup_column or "") or ""

    def _insert_only_late_rows(
        self,
        value_columns: List[str],
        late_scope: str,
        state: "HistorizeStateManager.PipelineState",
        started_at: datetime,
    ) -> int:
        """Insert the late rows and record the run at the unchanged watermark."""
        inserted = self._run_insert_only_batch(
            value_columns,
            self.sql_builder.insert_only_source_filter(scope_sql=late_scope),
        )
        self._log_completed_run(
            state.last_snapshot_value,
            inserted,
            0,
            started_at,
            is_full_reprocess=False,
        )
        self.logger.info(
            f"{self.pipeline_name}: {inserted} late-arriving row(s) inserted"
        )
        return inserted

    def _insert_only_snapshots(
        self,
        value_columns: List[str],
        discovery: SnapshotDiscovery,
        started_at: datetime,
        is_full_reprocess: bool,
    ) -> int:
        """Insert the discovered snapshots batch by batch; return rows written."""
        if not discovery.snapshots:
            if is_full_reprocess:
                self.logger.info(
                    f"Source for {self.pipeline_name} is empty; nothing to "
                    "historize. No baseline recorded."
                )
            return 0
        batches = self._snapshot_batches(discovery)
        self.logger.info(
            f"Historizing {self.pipeline_name} → {self._target_display}: "
            f"{len(discovery.snapshots)} snapshot(s) in {len(batches)} batch(es) "
            "(insert_only)"
        )
        inserted = 0
        for index, batch in enumerate(batches, start=1):
            written = self._run_insert_only_batch(
                value_columns,
                self.sql_builder.insert_only_source_filter(snapshots=batch),
            )
            self._log_completed_run(
                batch[-1], written, 0, started_at, is_full_reprocess=is_full_reprocess
            )
            if len(batches) > 1:
                self.logger.info(
                    f"Batch {index}/{len(batches)} done: {len(batch)} snapshot(s) "
                    f"through {batch[-1]}, {written} row(s) inserted"
                )
            inserted += written
        return inserted

    def _snapshot_batches(self, discovery: SnapshotDiscovery) -> List[List[str]]:
        """Group consecutive snapshots into batches of at most ``batch_max_rows``.

        A snapshot larger than the limit is a batch of its own. Without a
        limit every snapshot is in one batch.
        """
        limit = self.config.batch_max_rows
        if limit is None:
            return [list(discovery.snapshots)]
        batches: List[List[str]] = []
        rows_in_batch = 0
        for snapshot, rows in zip(discovery.snapshots, discovery.row_counts):
            if batches and rows_in_batch + rows <= limit:
                batches[-1].append(snapshot)
                rows_in_batch += rows
            else:
                batches.append([snapshot])
                rows_in_batch = rows
        return batches

    def _run_insert_only_batch(
        self, value_columns: List[str], source_filter: str
    ) -> int:
        """Insert one batch's new keys; return the number of rows written.

        With a dedup window the stored-key check is bounded by the
        dedup window column's values the batch holds, read first so the bound
        is a constant the destination can prune by.
        """
        stored_scope = None
        if self.config.dedup_window_key:
            stored_scope = self._stored_scope(source_filter)
            if stored_scope is None:
                return 0
            self.logger.debug(f"Stored-key check bounded by: {stored_scope}")
        sql = self.sql_builder.build_insert_only_sql(
            value_columns, source_filter, stored_scope
        )
        self.logger.debug(f"Insert-only SQL ({len(sql)} chars)")
        return self.destination.execute_dml(sql, self.schema)

    def _stored_scope(self, source_filter: str) -> Optional[str]:
        """Predicate bounding the stored-key check for one batch; None when it is empty."""
        column_type = self._dedup_column_type()
        if self.config.dedup_window_hours is not None:
            spans_sql = self.sql_builder.build_batch_spans_sql(source_filter)
            spans = [
                (
                    None if row.span_start is None else str(row.span_start),
                    None if row.span_end is None else str(row.span_end),
                )
                for row in self.destination.execute_sql(spans_sql, self.schema)
            ]
            return self.sql_builder.build_stored_span_scope_sql(spans, column_type)
        days_sql = self.sql_builder.build_batch_days_sql(source_filter)
        days = [
            None if row.batch_day is None else str(row.batch_day)
            for row in self.destination.execute_sql(days_sql, self.schema)
        ]
        return self.sql_builder.build_stored_scope_sql(days, column_type)

    def _log_completed_run(
        self,
        snapshot_value: str,
        new_or_changed: int,
        deleted: int,
        started_at: datetime,
        is_full_reprocess: bool,
        finished_at: Optional[datetime] = None,
    ) -> None:
        """Record a completed run; ``snapshot_value`` becomes the watermark.

        ``finished_at`` defaults to now; callers that finish writing before
        their stats queries pass the earlier time. With ``deletion_keys`` the
        entry of the run's own step is held until its key sweeps are applied
        (see :meth:`_apply_key_sweeps_after`).
        """
        entry = HistorizeLogEntry(
            pipeline_name=self.pipeline_name,
            source_table=self.source_table_id,
            target_table=self.target_table_id,
            snapshot_value=snapshot_value,
            new_or_changed_rows=new_or_changed,
            deleted_rows=deleted,
            config_fingerprint=self.state_manager.compute_fingerprint(self.config),
            is_full_reprocess=is_full_reprocess,
            started_at=started_at,
            finished_at=finished_at or datetime.now(timezone.utc),
            status="completed",
            source_columns=self._recorded_source_columns(),
            key_sweeps=json.dumps(self._consumed_key_sweeps, sort_keys=True)
            if self.config.deletion_key_specs
            else None,
        )
        if self._hold_log_entry:
            self._held_log_entry = entry
            return
        self.state_manager.write_log_entry(entry)

    def _run_partial_refresh(
        self,
        value_columns: List[str],
        started_at: datetime,
    ) -> Dict[str, Any]:
        """Clone-and-swap partial re-historization.

        1. Resolve effective_from_date (min raw snapshot or clamped historize_from)
        2. Discover snapshots to reprocess + LAG reference (before cloning)
        3. Clone → rollback → incremental on staging → swap → update log
        """
        import uuid

        run_id = uuid.uuid4().hex[:8]
        target_schema = self.config.schema_name or self.schema

        effective_from_date, snapshots_to_reprocess, lag_reference = (
            self._resolve_partial_window(target_schema)
        )
        if not snapshots_to_reprocess:
            return self._empty_stats("partial_refresh")

        self.logger.info(
            f"Historizing {self.pipeline_name} → {self._target_display} from "
            f"{effective_from_date}: "
            f"{len(snapshots_to_reprocess)} snapshot(s) to reprocess"
        )

        return self._execute_clone_and_swap(
            run_id=run_id,
            target_schema=target_schema,
            effective_from_date=effective_from_date,
            snapshots_to_reprocess=snapshots_to_reprocess,
            lag_reference=lag_reference,
            value_columns=value_columns,
            started_at=started_at,
        )

    @staticmethod
    def _empty_stats(mode: str) -> Dict[str, Any]:
        """Stats for a run that found nothing to process."""
        return {
            "mode": mode,
            "snapshots_processed": 0,
            "new_or_changed_rows": 0,
            "deleted_rows": 0,
        }

    def _resolve_partial_window(
        self, target_schema: str, with_lag_reference: bool = True
    ) -> tuple:
        """Resolve a partial refresh's boundary and the snapshots it covers.

        ``with_lag_reference=False`` skips the change-detection reference
        lookup (returned as ``None``) for callers that don't need one.

        Returns:
            ``(effective_from_date, snapshots_to_reprocess, lag_reference)``;
            ``snapshots_to_reprocess`` is empty (and logged) when nothing sits
            at or above the boundary.
        """
        effective_from_date = self._resolve_partial_boundary()

        # Discover snapshots to reprocess before cloning (avoids clone cost on early exit)
        snapshots_to_reprocess, lag_reference = self._discover_reprocess_snapshots(
            effective_from_date, target_schema, with_lag_reference=with_lag_reference
        )
        if not snapshots_to_reprocess:
            self.logger.info(
                f"No snapshots to reprocess from {effective_from_date} for "
                f"{self.pipeline_name}; nothing to do."
            )
        return effective_from_date, snapshots_to_reprocess, lag_reference

    def _resolve_partial_boundary(self) -> str:
        """The snapshot a partial refresh reprocesses from, clamped to the source.

        Raises:
            ValueError: The source holds no snapshots.
        """
        effective_from_date, clamped = self._resolve_effective_from_date()
        if effective_from_date is None:
            raise ValueError(
                f"No raw snapshots found in {self.source_table_id}; "
                "cannot determine reprocessing boundary."
            )
        if clamped:
            self.logger.warning(
                f"--historize-from {self.historize_from} predates earliest raw snapshot "
                f"({effective_from_date}). Using {effective_from_date} as effective start date."
            )
        return effective_from_date

    def _execute_clone_and_swap(
        self,
        run_id: str,
        target_schema: str,
        effective_from_date: str,
        snapshots_to_reprocess: List[str],
        lag_reference: Optional[str],
        value_columns: List[str],
        started_at: datetime,
    ) -> Dict[str, Any]:
        """Clone target, rollback + re-run on staging, swap into place.

        Manages the staging/backup/keys lifecycle with try/finally cleanup.
        """
        staging_name = f"{self.target_table_name}__staging_{run_id}"
        staging_table_id = self.destination.get_full_table_id(
            target_schema, staging_name
        )
        backup_name = f"{self.target_table_name}__backup_{run_id}"
        backup_table_id = self.destination.get_full_table_id(target_schema, backup_name)
        keys_table_id = self.destination.get_full_table_id(
            target_schema, f"_rehistorize_keys_{run_id}"
        )

        swap_succeeded = False

        try:
            self.destination.clone_table(self.target_table_id, staging_table_id)
            self.logger.debug(f"Cloned {self.target_table_id} → {staging_table_id}")

            staging_builder = HistorizeSqlBuilder(
                config=self.config,
                destination=self.destination,
                source_table_id=self.source_table_id,
                target_table_id=staging_table_id,
                primary_key=self.config.primary_key,
                source_database=self._src_database,
                source_schema=self._src_schema,
                source_table=self._src_table,
                filter_sql=self._filter_sql,
                source_relation=self.source_relation,
                source_column_types=self._source_column_types,
                scan_relation=self.scan_relation,
            )
            # The clone has every column the target has, so the staging read
            # must project the ones the source no longer delivers the same way
            # the reconcile declared them on the main builder.
            staging_builder.set_absent_source_columns(
                self.sql_builder.absent_source_columns
            )
            staging_builder.set_reshaped_source_columns(
                self.sql_builder.reshaped_source_columns
            )

            self._rollback_staging(
                staging_builder, effective_from_date, run_id, target_schema
            )

            # No rollback_prefix here: the staging path already rolled back via
            # _rollback_staging (build_rollback_sql) against the clone, and gets
            # crash-safety from clone-and-swap. The prefix's boundary-only rollback
            # would wrongly touch unaffected keys' history on the clone.
            incremental_sql = staging_builder.build_incremental_sql(
                value_columns=value_columns,
                new_snapshots=snapshots_to_reprocess,
                last_historized_snapshot=lag_reference,
                rollback_prefix=False,
            )
            new_or_changed, deleted = self._script_counts(
                self.destination.execute_sql(incremental_sql, target_schema)
            )
            self.logger.debug("Incremental re-run on staging complete")

            self._swap_tables(staging_table_id, backup_table_id, target_schema)
            swap_succeeded = True

            self._write_partial_log(
                effective_from_date,
                snapshots_to_reprocess,
                new_or_changed,
                deleted,
                started_at,
            )
            return {
                "mode": "partial_refresh",
                "snapshots_processed": len(snapshots_to_reprocess),
                "new_or_changed_rows": new_or_changed,
                "deleted_rows": deleted,
                "rebuilt_from": effective_from_date,
            }

        except Exception:
            if not swap_succeeded:
                flag = (
                    "--partial-refresh"
                    if self.partial_refresh
                    else f"--historize-from {effective_from_date}"
                )
                self.logger.info(
                    f"Original table is untouched. Re-run with {flag} to retry."
                )
            raise
        finally:
            try:
                self.destination.execute_sql(
                    f"DROP TABLE IF EXISTS {keys_table_id}", target_schema
                )
            except Exception as e:
                self.logger.debug(f"Could not drop keys table {keys_table_id}: {e}")

            if not swap_succeeded:
                try:
                    self.destination.execute_sql(
                        f"DROP TABLE IF EXISTS {staging_table_id}", target_schema
                    )
                except Exception as e:
                    self.logger.debug(
                        f"Could not drop staging table {staging_table_id}: {e}"
                    )

    def _rollback_staging(
        self,
        staging_builder: HistorizeSqlBuilder,
        effective_from_date: str,
        run_id: str,
        target_schema: str,
    ) -> None:
        """Execute rollback phases on the staging table.

        Phase 1: create affected-keys table (DDL, outside transaction).
        Phases 2-3: DELETE + UPDATE (in transaction if supported).
        """
        rollback_stmts = staging_builder.build_rollback_sql(
            effective_from_date, run_id, target_schema
        )

        # Phase 1: create affected-keys table (DDL, must be outside transaction)
        self.destination.execute_sql(rollback_stmts[0], target_schema)

        # Phases 2-3: DELETE + UPDATE
        if self.destination.supports_transactions():
            self.destination.execute_sql("BEGIN TRANSACTION", target_schema)
            try:
                self.destination.execute_sql(rollback_stmts[1], target_schema)
                self.destination.execute_sql(rollback_stmts[2], target_schema)
                self.destination.execute_sql("COMMIT", target_schema)
            except Exception:
                try:
                    self.destination.execute_sql("ROLLBACK", target_schema)
                except Exception as rb_exc:
                    self.logger.debug(
                        "ROLLBACK failed after rollback statement error: %s",
                        rb_exc,
                    )
                raise
        else:
            self.destination.execute_sql(rollback_stmts[1], target_schema)
            self.destination.execute_sql(rollback_stmts[2], target_schema)

    @staticmethod
    def _script_counts(result: Any) -> Tuple[int, int]:
        """``(new_or_changed, deleted)`` from a script ending in its counts row.

        The sums are NULL when the script wrote nothing.
        """
        rows = list(result or [])
        if not rows:
            return 0, 0
        return rows[0].new_or_changed_rows or 0, rows[0].deleted_rows or 0

    def _swap_tables(
        self,
        staging_table_id: str,
        backup_table_id: str,
        target_schema: str,
    ) -> None:
        """Swap staging into place: target → backup, staging → target, drop backup."""
        self.destination.rename_table(self.target_table_id, backup_table_id)
        try:
            self.destination.rename_table(staging_table_id, self.target_table_id)
        except Exception:
            self.logger.error(
                "Staging → target rename failed; restoring original from backup"
            )
            try:
                self.destination.rename_table(backup_table_id, self.target_table_id)
            except Exception:
                self.logger.error(
                    f"CRITICAL: Could not restore target from backup. "
                    f"Manual recovery: rename {backup_table_id} → "
                    f"{self.target_table_id}"
                )
            raise
        self.destination.execute_sql(
            f"DROP TABLE IF EXISTS {backup_table_id}", target_schema
        )
        self.logger.debug(
            f"Swap complete: {staging_table_id} is now {self.target_table_id}"
        )

    def _write_partial_log(
        self,
        effective_from_date: str,
        snapshots_to_reprocess: List[str],
        new_or_changed: int,
        deleted: int,
        started_at: datetime,
    ) -> None:
        """Clear stale log entries and write new entry after successful swap.

        While the new entry is held for key sweeps the clearing is held with
        it, so a run failing in between leaves the log as it was.
        """
        if self._hold_log_entry:
            self._held_log_clear_from = effective_from_date
        else:
            self.state_manager.clear_log_entries_from(
                self.pipeline_name, effective_from_date
            )
        self._log_completed_run(
            snapshots_to_reprocess[-1],
            new_or_changed,
            deleted,
            started_at,
            is_full_reprocess=False,
        )
        self.logger.debug(
            f"Partial re-historization complete for {self.pipeline_name}: "
            f"{len(snapshots_to_reprocess)} snapshot(s), "
            f"{new_or_changed} changes, {deleted} deletions"
        )

    def _resolve_effective_from_date(self) -> tuple:
        """Resolve the effective reprocessing boundary.

        Queries MIN(snapshot_col) from the source table.
        For --partial-refresh: returns min raw snapshot.
        For --historize-from: returns max(historize_from, min_raw_snapshot).

        Returns:
            Tuple of (effective_from_date_str, was_clamped):
            - effective_from_date_str: ISO timestamp string (format: YYYY-MM-DD HH:MM:SS)
            - was_clamped: True if historize_from was adjusted to min_raw_snapshot
        """
        src = self.scan_relation
        snapshot_col = self.destination.quote_identifier(self.config.snapshot_column)
        target_schema = self.config.schema_name or self.schema

        sql = f"SELECT MIN({snapshot_col}) AS min_snap FROM {src}{filter_where_clause(self._filter_sql)}"
        rows = list(self.destination.execute_sql(sql, target_schema))
        min_snap = rows[0].min_snap if rows else None

        if min_snap is None:
            return None, False

        # Normalize to timezone-aware datetime for safe comparison
        if hasattr(min_snap, "tzinfo") and min_snap.tzinfo is None:
            min_snap = min_snap.replace(tzinfo=timezone.utc)

        if self.partial_refresh:
            return min_snap.strftime("%Y-%m-%d %H:%M:%S"), False

        # historize_from case: compare with min_raw_snapshot
        hist_dt = datetime.fromisoformat(self.historize_from)
        if hist_dt.tzinfo is None:
            hist_dt = hist_dt.replace(tzinfo=timezone.utc)

        if hist_dt < min_snap:
            return min_snap.strftime("%Y-%m-%d %H:%M:%S"), True

        return self.historize_from, False

    def _discover_reprocess_snapshots(
        self,
        effective_from_date: str,
        target_schema: str,
        with_lag_reference: bool = True,
    ) -> tuple:
        """Discover snapshots to reprocess and the LAG reference snapshot.

        Args:
            effective_from_date: ISO timestamp string for the lower bound (inclusive).
            target_schema: Schema/dataset for query context.
            with_lag_reference: When False, skip the reference query and
                return ``None`` for it.

        Returns:
            Tuple of (snapshots_list, lag_reference):
            - snapshots_list: Chronologically ordered list of snapshot values >= boundary
            - lag_reference: Last snapshot value before the boundary, or None
        """
        src = self.scan_relation
        snapshot_col = self.destination.quote_identifier(self.config.snapshot_column)
        cast_expr = self.destination.cast_to_string(snapshot_col)
        safe_date = self.destination.escape_string_literal(effective_from_date)

        # Snapshots to reprocess
        forward_sql = f"""
            SELECT DISTINCT {cast_expr} AS snapshot_val
            FROM {src}
            WHERE {and_filter(self._filter_sql, f"{snapshot_col} >= TIMESTAMP '{safe_date}'")}
            ORDER BY snapshot_val
        """
        rows = list(self.destination.execute_sql(forward_sql, target_schema))
        snapshots = [row.snapshot_val for row in rows]
        if not with_lag_reference:
            return snapshots, None

        # Last snapshot before the boundary (used as LAG reference for incremental SQL)
        lag_sql = f"""
            SELECT {cast_expr} AS snapshot_val
            FROM {src}
            WHERE {and_filter(self._filter_sql, f"{snapshot_col} < TIMESTAMP '{safe_date}'")}
            ORDER BY {snapshot_col} DESC
            LIMIT 1
        """
        lag_rows = list(self.destination.execute_sql(lag_sql, target_schema))
        lag_reference = lag_rows[0].snapshot_val if lag_rows else None

        return snapshots, lag_reference
