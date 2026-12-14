"""State management for the historize command.

Tracks which snapshots have been historized via the _saga_historize_log table,
detects primary key configuration changes, and determines what work needs to be done.
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence, Tuple

from dlt_saga.utility.cli.logging import PrefixedLoggerAdapter
from dlt_saga.utility.sql import looks_like_missing_table

logger = logging.getLogger(__name__)

# Cluster columns for the historize-log table — single source of truth shared by
# the create-time DDL (``_create_table_ddl``) and ``saga maintenance``'s
# clustering reconcile, so new and reconciled tables match. Reads filter on
# pipeline_name (never the started_at partition).
LOG_CLUSTER_COLUMNS = ["pipeline_name"]


@dataclass
class HistorizeLogEntry:
    """A single entry in the _saga_historize_log table."""

    pipeline_name: str
    source_table: str
    target_table: str
    snapshot_value: Optional[str]  # NULL for a failed run (no baseline established)
    new_or_changed_rows: int
    deleted_rows: int
    config_fingerprint: str  # base64-encoded JSON of config affecting historization
    is_full_reprocess: bool
    started_at: Any
    finished_at: Any
    status: str  # 'completed' | 'failed'
    # JSON list of the source's column names as read by this run. Lets the
    # next run tell a column that just disappeared (worth a warning) from one
    # that has been gone for a while.
    source_columns: Optional[str] = None
    # JSON object: per deletion_keys pipeline, the newest sweep applied so far.
    # None for a pipeline without deletion_keys.
    key_sweeps: Optional[str] = None


# Columns added to the log table after its first release, with their logical
# type. A table created before one existed gets it on the first write that
# needs it (see ``write_log_entry``).
LOG_COLUMNS_ADDED_LATER = {"source_columns": "string", "key_sweeps": "string"}

# Fingerprint keys that only decide which columns the change-detection hash
# covers; see ``HistorizeStateManager.fingerprint_changes``. An excluded
# column leaves the output too, but on an existing target that is forward-only
# schema evolution (the column stays, read as NULL), so it is judged the same way.
DETECTION_KEYS = ("track_columns", "ignore_columns", "exclude_columns")


@dataclass
class FingerprintChanges:
    """How the config differs from the fingerprint of the last successful run.

    ``blocking`` keys invalidate the stored history (full refresh needed);
    ``narrowed`` keys only shrink change detection and apply going forward.
    ``previous``/``current`` are the decoded fingerprints, for messages.
    """

    blocking: List[str]
    narrowed: List[str]
    previous: dict
    current: dict

    def describe(self, keys: List[str]) -> List[str]:
        """``key: old → new`` lines for the given keys.

        A key holding a mapping on both sides (``json_columns``) is described
        per differing entry, so the line names what changed rather than
        restating every entry.
        """
        lines = []
        for key in keys:
            before, after = self.previous[key], self.current[key]
            if isinstance(before, dict) and isinstance(after, dict):
                for name in sorted(set(before) | set(after)):
                    if before.get(name) != after.get(name):
                        lines.append(
                            f"  {key}.{name}: {before.get(name)} → {after.get(name)}"
                        )
            else:
                lines.append(f"  {key}: {before} → {after}")
        return lines


@dataclass
class LateArrivals:
    """Snapshots found at or below the watermark that arrived after the last run.

    ``min_snapshot`` is the earliest late snapshot value inside the accepted
    lateness window — the rewind/replay boundary (None when every late snapshot
    fell outside the window). ``snapshot_count`` is how many distinct in-window
    late snapshot values were found. ``ignored_count``/``ignored_min`` describe
    late snapshots older than ``late_arrival_window_days``, which are reported
    but never replayed automatically.
    """

    min_snapshot: Optional[str]
    snapshot_count: int
    ignored_count: int = 0
    ignored_min: Optional[str] = None


@dataclass
class SnapshotDiscovery:
    """What incremental discovery found in the source above the watermark.

    ``null_pk_columns`` rides along because discovery already scans exactly the
    rows the run will process, with the same filter — checking the primary key
    for NULLs there costs no extra query, and the offending snapshot is known.
    Empty when no primary key was passed or every key value is populated.
    ``failed_casts`` rides along the same way: the ``json_columns`` whose
    values didn't convert to their declared type somewhere in those rows.
    """

    snapshots: List[str]
    null_pk_columns: List[str]
    null_pk_snapshot: Optional[str] = None
    failed_casts: List[str] = field(default_factory=list)
    # Source rows per snapshot, aligned with ``snapshots``; empty unless asked for.
    row_counts: List[int] = field(default_factory=list)


class HistorizeStateManager:
    """Manages historization state via _saga_historize_log table.

    Responsibilities:
    - Create the log table if it doesn't exist
    - Discover unprocessed snapshots by comparing ingest log with historize log
    - Detect primary key configuration changes
    - Write per-snapshot results to the log
    """

    def __init__(
        self,
        destination: Any,
        database: str,
        schema: str,
        log_prefix: Optional[str] = None,
    ):
        from dlt_saga.project_config import get_historize_log_table_name

        self.destination = destination
        self.database = database
        self.schema = schema
        self.log_table_name = get_historize_log_table_name()
        self.log_table_id = destination.get_full_table_id(schema, self.log_table_name)
        self.logger = (
            PrefixedLoggerAdapter(logger, log_prefix) if log_prefix else logger
        )

    def _create_table_ddl(self) -> str:
        """Generate DDL to create the log table using destination type names.

        Reads filter on ``pipeline_name`` (never ``started_at``), so the physical
        layout clusters on it to keep reads pruned as the log grows.
        ``partition_cluster_ddl`` reconciles per destination (BigQuery keeps the
        ``started_at`` partition and adds ``CLUSTER BY``; Databricks uses liquid
        clustering only; DuckDB emits neither).
        """
        d = self.destination
        q = self.log_table_id
        return f"""
            CREATE TABLE IF NOT EXISTS {q} (
                pipeline_name {d.type_name("string")},
                source_table {d.type_name("string")},
                target_table {d.type_name("string")},
                snapshot_value {d.type_name("string")},
                new_or_changed_rows {d.type_name("int64")},
                deleted_rows {d.type_name("int64")},
                config_fingerprint {d.type_name("string")},
                is_full_reprocess {d.type_name("bool")},
                started_at {d.type_name("timestamp")},
                finished_at {d.type_name("timestamp")},
                status {d.type_name("string")},
                source_columns {d.type_name("string")},
                key_sweeps {d.type_name("string")}
            )
            {d.partition_cluster_ddl("started_at", LOG_CLUSTER_COLUMNS)}
        """

    def ensure_log_table(self) -> None:
        """Create the historize log table if it doesn't exist."""
        ddl = self._create_table_ddl()
        self.destination.execute_sql(ddl, self.schema)
        self.logger.debug(f"Ensured historize log table exists: {self.log_table_id}")

    @dataclass
    class PipelineState:
        """Cached state from a single log table query."""

        last_snapshot_value: Optional[str] = None
        last_finished_at: Optional[Any] = None
        last_started_at: Optional[Any] = None
        config_fingerprint: Optional[str] = None  # base64-encoded JSON
        has_successful_run: bool = False
        # Per deletion_keys pipeline, the newest sweep applied; empty when
        # not asked for or unknown.
        key_sweeps: Dict[str, str] = field(default_factory=dict)

    def get_pipeline_state(
        self, pipeline_name: str, with_key_sweeps: bool = False
    ) -> "HistorizeStateManager.PipelineState":
        """Fetch all relevant state for a pipeline in a single query.

        Returns snapshot_value, finished_at, and config_fingerprint from the
        last successful run.
        Creates the log table on first access if it doesn't exist.

        ``with_key_sweeps`` also reads which key sweeps that run had applied.
        A log table created before the column existed is read without it:
        unknown only costs applying sweeps again, which changes nothing. Any
        other failure of the read is raised.
        """
        try:
            return self._read_pipeline_state(pipeline_name, with_key_sweeps)
        except Exception:
            if not with_key_sweeps or self._log_has_key_sweeps():
                raise
            return self._read_pipeline_state(pipeline_name, False)

    def _log_has_key_sweeps(self) -> bool:
        """Whether the log table has the ``key_sweeps`` column; False when unreadable."""
        try:
            return "key_sweeps" in self._log_columns()
        except Exception:
            return False

    def _read_pipeline_state(
        self, pipeline_name: str, with_key_sweeps: bool
    ) -> "HistorizeStateManager.PipelineState":
        q = self.log_table_id
        safe_name = self.destination.escape_string_literal(pipeline_name)
        key_sweeps = ", key_sweeps" if with_key_sweeps else ""
        # snapshot_value IS NOT NULL excludes empty-source runs: a full reprocess
        # over an empty/fully-filtered source has no max snapshot, so it does not
        # establish a baseline. Reading such an entry as the last successful run
        # would feed NULL into discover_unprocessed_snapshots (crash) and mask the
        # real prior baseline. Also self-heals pre-existing tables poisoned with a
        # NULL-snapshot completed row.
        sql = f"""
            SELECT snapshot_value, finished_at, started_at, config_fingerprint{key_sweeps}
            FROM {q}
            WHERE pipeline_name = '{safe_name}'
              AND status = 'completed'
              AND snapshot_value IS NOT NULL
            ORDER BY finished_at DESC
            LIMIT 1
        """
        try:
            rows = list(self.destination.execute_sql(sql, self.schema))
        except Exception as exc:
            # Only treat "table doesn't exist" as a recoverable case. Permission
            # denials, network errors, and SQL errors propagate so the operator
            # sees them instead of silently re-processing all history. With
            # key_sweeps the caller reads again without it first: a missing
            # column can read like a missing table.
            if with_key_sweeps or not looks_like_missing_table(exc):
                raise
            self.ensure_log_table()
            return self.PipelineState()

        if rows:
            return self.PipelineState(
                last_snapshot_value=rows[0].snapshot_value,
                last_finished_at=rows[0].finished_at,
                last_started_at=rows[0].started_at,
                config_fingerprint=rows[0].config_fingerprint,
                has_successful_run=True,
                key_sweeps=self._parse_key_sweeps(rows[0].key_sweeps)
                if with_key_sweeps
                else {},
            )
        return self.PipelineState()

    @staticmethod
    def _parse_key_sweeps(stored: Optional[str]) -> Dict[str, str]:
        """The applied sweeps a log row recorded; empty when it recorded none."""
        import json

        if not stored:
            return {}
        try:
            consumed = json.loads(stored)
        except ValueError:
            return {}
        if not isinstance(consumed, dict):
            return {}
        return {str(name): str(sweep) for name, sweep in consumed.items()}

    @staticmethod
    def compute_fingerprint(config: Any) -> str:
        """Compute a base64-encoded fingerprint of config settings that affect historization.

        Changes to any of these settings require a full refresh, as they alter
        how change detection works or what the output contains.
        """
        import base64
        import json

        fingerprint_data = {
            "primary_key": sorted(config.primary_key),
            "track_columns": sorted(config.track_columns)
            if config.track_columns
            else [],
            "ignore_columns": sorted(config.ignore_columns),
            "exclude_columns": sorted(config.exclude_columns),
            "snapshot_column": config.snapshot_column,
            "track_deletions": config.track_deletions,
            "table_format": config.table_format or "native",
            # Output column names rename the SCD2 columns. Changing one after the
            # historized table exists would emit SQL referencing columns the table
            # doesn't have, so it mandates a full refresh like the other keys here.
            "valid_from_column": config.valid_from_column,
            "valid_to_column": config.valid_to_column,
            "is_deleted_column": config.is_deleted_column,
            # merge_key scopes deletion / reappearance detection. Changing it
            # changes which historical rows would be marked as deleted vs. open
            # for any historical replay, so it mandates a full refresh.
            "merge_key": sorted(config.merge_key) if config.merge_key else [],
            # Filters affect *which* rows enter the historized table.  A
            # change requires a full rebuild — otherwise rows that no
            # longer pass the filter would survive as stale history.
            # Serialised with sort_keys so dict-order isn't load-bearing.
            "filters": json.dumps(config.filters or [], sort_keys=True),
            # The strategy decides the target's shape (every version vs. the
            # latest per key), and order_by decides which version is the
            # latest — both need a rebuild to apply to existing rows.
            "strategy": config.strategy,
            "order_by": config.effective_order_by,
            # Decides whether absence from a snapshot means anything, which
            # changes the versions and deletions scd2 already wrote. scd1 output
            # doesn't depend on it (its deletion tracking, the one place it
            # would, requires full), so it is pinned there: describing the
            # source differently must not force a rebuild that changes nothing.
            "delivery": config.delivery if config.has_validity_end else "full",
            # Whether the table carries the deleted flag: an scd1 table gains
            # the column with track_deletions or deletion_keys, which existing
            # rows don't have. Which pipelines deletion_keys lists is not
            # fingerprinted: a sweep only decides future deletions.
            "is_deleted_output": config.emits_is_deleted,
            # Each derived column's definition, by output name. An entry present
            # on both sides with another definition redefines what a stored
            # column holds, so it blocks (see fingerprint_changes); an entry on
            # one side only is schema evolution on the target, like a column
            # the source gains or drops. Defaults are spelled out, so
            # restating one isn't a change.
            "json_columns": {
                spec.name.lower(): spec.definition()
                for spec in config.json_column_specs
            },
        }
        return base64.b64encode(json.dumps(fingerprint_data).encode()).decode()

    @staticmethod
    def decode_fingerprint(encoded: str) -> dict:
        """Decode a base64-encoded config fingerprint back to a dict.

        Fingerprints written before ``strategy`` / ``delivery`` /
        ``json_columns`` / ``exclude_columns`` existed are scd2 /
        full-delivery / no-derived-column / nothing-excluded ones, so those
        keys are filled in rather than left absent: ``config_changed`` skips
        keys a stored fingerprint lacks, and changing any of them on such a
        table must still be judged.
        """
        import base64
        import json

        decoded = json.loads(base64.b64decode(encoded).decode())
        decoded.setdefault("strategy", "scd2")
        decoded.setdefault("order_by", [])
        decoded.setdefault("delivery", "full")
        decoded.setdefault("json_columns", {})
        decoded.setdefault("exclude_columns", [])
        decoded.setdefault(
            "is_deleted_output",
            decoded["strategy"] == "scd2" or bool(decoded.get("track_deletions")),
        )
        return decoded

    def fingerprint_changes(
        self, state: "HistorizeStateManager.PipelineState", config: Any
    ) -> "FingerprintChanges":
        """Fingerprint keys whose stored value differs from the config's.

        Comparison is done key-by-key against the stored fingerprint so that
        newly added fingerprint keys (e.g. table_format) don't produce false
        positives for pipelines whose stored fingerprint pre-dates the key.

        Most differences invalidate the stored history and block the run until
        a full refresh. One kind doesn't: ``track_columns`` / ``ignore_columns``
        / ``exclude_columns`` edited so that change detection only *narrows*
        (a column added to ``ignore_columns`` or ``exclude_columns``, one
        dropped from ``track_columns``). Versions already written were real
        changes at the time and stay correct; the hash is recomputed from the
        stored open row on every run, so the next run simply compares without
        the column. Such an edit is reported as ``narrowed`` and takes effect
        going forward. Widening (starting to track a column) still blocks:
        history before the edit has no versions for it, and whether that needs
        a rebuild is not the framework's call.

        ``json_columns`` blocks only when an entry kept across the edit was
        redefined (another column, path, type or condition): the stored column would
        otherwise change meaning mid-history under one name. Adding or
        removing an entry is schema evolution, reconciled on the target.
        """
        if not state.has_successful_run:
            return FingerprintChanges([], [], {}, {})
        previous = self.decode_fingerprint(state.config_fingerprint)
        current = self.decode_fingerprint(self.compute_fingerprint(config))
        differing = [
            key
            for key, value in current.items()
            if key in previous and previous[key] != value
        ]
        if "json_columns" in differing and not self._json_column_redefined(
            previous, current
        ):
            differing.remove("json_columns")
        detection = [key for key in differing if key in DETECTION_KEYS]
        narrowed: List[str] = []
        if detection and self._detection_narrowed(previous, current):
            narrowed = detection
            differing = [key for key in differing if key not in detection]
        return FingerprintChanges(differing, narrowed, previous, current)

    @staticmethod
    def _json_column_redefined(previous: dict, current: dict) -> bool:
        """Whether a derived column present before and after changed definition."""
        before = previous.get("json_columns") or {}
        after = current.get("json_columns") or {}
        return any(before[name] != after[name] for name in before.keys() & after)

    @staticmethod
    def _detection_narrowed(previous: dict, current: dict) -> bool:
        """Whether the hashed column set can only have shrunk.

        The hashed set is ``track_columns`` (every value column when unset)
        minus ``ignore_columns`` and ``exclude_columns``. Decided from config
        alone: when the new ``track_columns`` is unset the set is "everything
        but the ignored and excluded", which is a subset of the old one only
        if that was unset too and the removed columns only grew.
        """

        def removed(fingerprint: dict) -> set:
            return set(fingerprint.get("ignore_columns") or []) | set(
                fingerprint.get("exclude_columns") or []
            )

        prev_track = set(previous.get("track_columns") or [])
        cur_track = set(current.get("track_columns") or [])
        prev_removed, cur_removed = removed(previous), removed(current)
        if not cur_track:
            return not prev_track and prev_removed <= cur_removed
        hashed_now = cur_track - cur_removed
        if not prev_track:
            return not (hashed_now & prev_removed)
        return hashed_now <= prev_track - prev_removed

    def config_changed(
        self, state: "HistorizeStateManager.PipelineState", config: Any
    ) -> bool:
        """Whether a config change blocks the run until a full refresh."""
        return bool(self.fingerprint_changes(state, config).blocking)

    def write_log_entry(self, entry: HistorizeLogEntry) -> None:
        """Write a single log entry to the historize log table."""

        def _fmt(v: Any) -> str:
            if v is None:
                return "NULL"
            if isinstance(v, bool):
                return "TRUE" if v else "FALSE"
            if isinstance(v, int):
                return str(v)
            if isinstance(v, datetime):
                return f"TIMESTAMP '{v.isoformat()}'"
            return f"'{self.destination.escape_string_literal(str(v))}'"

        q = self.log_table_id
        # Named only when set, so a log table created before the column
        # existed is migrated by the pipelines that use it and no others.
        key_sweeps_column = ", key_sweeps" if entry.key_sweeps is not None else ""
        key_sweeps_value = (
            f",\n                {_fmt(entry.key_sweeps)}"
            if entry.key_sweeps is not None
            else ""
        )
        sql = f"""
            INSERT INTO {q}
            (pipeline_name, source_table, target_table, snapshot_value,
             new_or_changed_rows, deleted_rows,
             config_fingerprint, is_full_reprocess, started_at, finished_at, status,
             source_columns{key_sweeps_column})
            VALUES (
                {_fmt(entry.pipeline_name)},
                {_fmt(entry.source_table)},
                {_fmt(entry.target_table)},
                {_fmt(entry.snapshot_value)},
                {_fmt(entry.new_or_changed_rows)},
                {_fmt(entry.deleted_rows)},
                {_fmt(entry.config_fingerprint)},
                {_fmt(entry.is_full_reprocess)},
                {_fmt(entry.started_at)},
                {_fmt(entry.finished_at)},
                {_fmt(entry.status)},
                {_fmt(entry.source_columns)}{key_sweeps_value}
            )
        """
        try:
            self.destination.execute_sql(sql, self.schema)
        except Exception:
            # A log table created before a column existed rejects the insert.
            # Migrating only on failure keeps the happy path free of catalog
            # reads; nothing was written, so retrying once is safe. Any other
            # failure re-raises unchanged.
            written = {"source_columns"}
            if entry.key_sweeps is not None:
                written.add("key_sweeps")
            if not self._add_missing_log_columns(written):
                raise
            self.destination.execute_sql(sql, self.schema)

    def _add_missing_log_columns(self, written: set) -> bool:
        """Add the ``LOG_COLUMNS_ADDED_LATER`` columns a write named and the table lacks.

        Returns whether any column was added.
        """
        existing = self._log_columns()
        added = False
        for column, logical_type in LOG_COLUMNS_ADDED_LATER.items():
            if column in existing or column not in written:
                continue
            try:
                self.destination.add_column(
                    self.schema,
                    self.log_table_name,
                    column,
                    self.destination.type_name(logical_type),
                )
            except Exception:
                # Every pipeline in the schema shares this table, so another
                # one may have added the column while this one tried to.
                if column not in self._log_columns():
                    raise
            else:
                self.logger.info(f"Added column {column} to {self.log_table_id}")
            added = True
        return added

    def _log_columns(self) -> set:
        """Lower-cased names of the log table's columns, read from the catalog."""
        return {
            name.lower()
            for name, _ in self.destination.list_table_columns(
                self.schema, self.log_table_name
            )
        }

    def get_last_source_columns(self, pipeline_name: str) -> Optional[List[str]]:
        """The source column names the last successful run recorded.

        ``None`` when unknown: no successful run, a run logged before the
        column existed, or a log table that doesn't have it yet. Only steers
        how loudly a dropped column is reported, so it never raises.
        """
        import json

        q = self.log_table_id
        safe_name = self.destination.escape_string_literal(pipeline_name)
        sql = f"""
            SELECT source_columns
            FROM {q}
            WHERE pipeline_name = '{safe_name}'
              AND status = 'completed'
              AND snapshot_value IS NOT NULL
            ORDER BY finished_at DESC
            LIMIT 1
        """
        try:
            rows = list(self.destination.execute_sql(sql, self.schema))
        except Exception as exc:
            self.logger.debug(
                f"Could not read the last run's source columns for "
                f"{pipeline_name}: {exc}"
            )
            return None
        if not rows or not rows[0].source_columns:
            return None
        try:
            columns = json.loads(rows[0].source_columns)
        except ValueError:
            return None
        return [str(c) for c in columns] if isinstance(columns, list) else None

    def get_historized_targets(self, pipeline_name: str) -> List[str]:
        """Return the distinct target tables this pipeline's historize layer wrote.

        Ownership is read from the log rather than re-derived from the config's
        naming: the log records the ``target_table`` each run actually wrote
        under this ``pipeline_name``. ``saga destroy`` uses this so it can never
        drop a table it doesn't own — a coincidental name match on another
        pipeline's table is impossible, because that table was never logged
        under this pipeline_name. It also stays correct across placement /
        ``table_name`` renames, since the log holds the name used at write
        time (the real orphan) rather than the current derived name. Mirrors
        ``Destination.get_ingested_targets`` for the ingest layer.

        Returns an empty list when the log table doesn't exist (nothing was
        ever historized) or the pipeline has no entries.
        """
        q = self.log_table_id
        safe_name = self.destination.escape_string_literal(pipeline_name)
        sql = f"""
            SELECT DISTINCT target_table
            FROM {q}
            WHERE pipeline_name = '{safe_name}'
              AND target_table IS NOT NULL
        """
        try:
            rows = list(self.destination.execute_sql(sql, self.schema))
        except Exception as exc:
            if not looks_like_missing_table(exc):
                raise
            return []
        return [r.target_table for r in rows if getattr(r, "target_table", None)]

    def clear_log_entries(self, pipeline_name: str) -> None:
        """Delete all log entries for a pipeline (used during full refresh)."""
        q = self.log_table_id
        safe_name = self.destination.escape_string_literal(pipeline_name)
        sql = f"""
            DELETE FROM {q}
            WHERE pipeline_name = '{safe_name}'
        """
        try:
            self.destination.execute_sql(sql, self.schema)
            # Debug, not info: callers (full-refresh / destroy) own the
            # user-facing message.
            self.logger.debug(f"Cleared historize log entries for {pipeline_name}")
        except Exception as exc:
            # A missing log table is fine (nothing to clear on first run). But a
            # permission/transient failure must propagate: leaving stale
            # `completed` entries makes the next run go incremental against a
            # freshly rebuilt table — silent data divergence during full refresh.
            if not looks_like_missing_table(exc):
                raise
            self.logger.debug(f"No historize log entries to clear for {pipeline_name}")

    def clear_log_entries_from(self, pipeline_name: str, historize_from: str) -> None:
        """Delete log entries for snapshots on or after historize_from.

        Uses CAST(snapshot_value AS TIMESTAMP) for robust chronological comparison
        across destinations with differing string representations.

        Args:
            pipeline_name: Pipeline identifier.
            historize_from: ISO timestamp string for the lower bound (inclusive).
        """
        q = self.log_table_id
        safe_name = self.destination.escape_string_literal(pipeline_name)
        safe_from = self.destination.escape_string_literal(historize_from)
        sql = f"""
            DELETE FROM {q}
            WHERE pipeline_name = '{safe_name}'
              AND CAST(snapshot_value AS TIMESTAMP) >= TIMESTAMP '{safe_from}'
        """
        try:
            self.destination.execute_sql(sql, self.schema)
            self.logger.info(
                f"Cleared historize log entries from {historize_from} for {pipeline_name}"
            )
        except Exception as exc:
            # Missing log table is fine; a real failure must propagate rather
            # than silently leaving stale entries for the range being reprocessed.
            if not looks_like_missing_table(exc):
                raise
            self.logger.debug(
                f"No historize log entries to clear from {historize_from} "
                f"for {pipeline_name}"
            )

    def discover_unprocessed_snapshots(
        self,
        state: "HistorizeStateManager.PipelineState",
        source_table_id: str,
        snapshot_column: str,
        filter_sql: Optional[str] = None,
        primary_key: Optional[List[str]] = None,
        min_snapshot_inclusive: Optional[str] = None,
        cast_checks: Optional[Sequence[Tuple[str, str]]] = None,
        with_row_counts: bool = False,
    ) -> SnapshotDiscovery:
        """Discover snapshot values in the raw table that haven't been historized yet.

        Args:
            state: Pre-fetched pipeline state from get_pipeline_state()
            source_table_id: What to read the source from — the table id, or
                the derived relation when ``json_columns`` are configured
            snapshot_column: Column containing snapshot timestamps
            filter_sql: Optional pre-rendered SQL WHERE body (no leading
                ``WHERE``) applied to the source read so the discovered
                snapshots match what historize will actually process.
            primary_key: When given, the same scan also reports which of these
                columns contain NULL (see :class:`SnapshotDiscovery`). Folded in
                here rather than probed separately because this query already
                reads exactly the rows the run will process.
            min_snapshot_inclusive: When set, discover every snapshot at or
                after this value instead of strictly above the watermark — the
                replay window for a late-arrival rewind (see
                :meth:`find_late_arrivals`). Includes already-historized
                snapshots by design: the rewind replays them.
            cast_checks: ``(json column name, condition)`` pairs; the same scan
                reports the names whose condition held on some row (see
                ``HistorizeSqlBuilder.failed_cast_checks``).
            with_row_counts: Also report each snapshot's row count, for a
                caller that sizes its work by it.

        Returns:
            A :class:`SnapshotDiscovery` whose ``snapshots`` are ordered
            chronologically.
        """
        from dlt_saga.historize.sql import failed_cast_alias, null_pk_alias
        from dlt_saga.utility.filters import and_filter, filter_where_clause

        src = source_table_id
        q_snapshot = self.destination.quote_identifier(snapshot_column)
        cast_expr = self.destination.cast_to_string(q_snapshot)
        pk_cols = list(primary_key or [])
        checks = list(cast_checks or [])

        # DISTINCT vs GROUP BY on the same expression are equivalent; grouping is
        # what lets the NULL-key flags ride along per snapshot. The GROUP BY
        # repeats the expression rather than referencing the alias — portable
        # across all three destinations.
        null_flags = "".join(
            f", MAX(CASE WHEN {self.destination.quote_identifier(pk)} IS NULL "
            f"THEN 1 ELSE 0 END) AS {null_pk_alias(i)}"
            for i, pk in enumerate(pk_cols)
        )
        cast_flags = "".join(
            f", MAX(CASE WHEN {condition} THEN 1 ELSE 0 END) AS {failed_cast_alias(i)}"
            for i, (_, condition) in enumerate(checks)
        )
        count = ", COUNT(*) AS row_count" if with_row_counts else ""
        projection = f"{cast_expr} AS snapshot_val{null_flags}{cast_flags}{count}"
        grouped = bool(pk_cols or checks or with_row_counts)
        grouping = f"GROUP BY {cast_expr}" if grouped else ""

        if min_snapshot_inclusive is not None:
            safe_val = self.destination.escape_string_literal(min_snapshot_inclusive)
            base_where = f"{q_snapshot} >= TIMESTAMP '{safe_val}'"
            where = f" WHERE {and_filter(filter_sql, base_where)}"
        elif not state.has_successful_run:
            where = filter_where_clause(filter_sql)
        else:
            safe_val = self.destination.escape_string_literal(state.last_snapshot_value)
            base_where = f"{q_snapshot} > TIMESTAMP '{safe_val}'"
            where = f" WHERE {and_filter(filter_sql, base_where)}"

        distinct = "" if grouped else "DISTINCT "
        sql = f"""
            SELECT {distinct}{projection}
            FROM {src}{where}
            {grouping}
            ORDER BY snapshot_val
        """

        rows = list(self.destination.execute_sql(sql, self.schema))
        snapshots = [row.snapshot_val for row in rows]
        self.logger.debug(f"Discovered {len(snapshots)} unprocessed snapshot(s)")

        null_pk_columns: List[str] = []
        null_pk_snapshot: Optional[str] = None
        for row in rows:
            offending = [
                pk for i, pk in enumerate(pk_cols) if getattr(row, null_pk_alias(i), 0)
            ]
            if offending:
                null_pk_columns = offending
                null_pk_snapshot = row.snapshot_val
                break

        failed_casts = [
            name
            for i, (name, _) in enumerate(checks)
            if any(getattr(row, failed_cast_alias(i), 0) for row in rows)
        ]

        return SnapshotDiscovery(
            snapshots=snapshots,
            null_pk_columns=null_pk_columns,
            null_pk_snapshot=null_pk_snapshot,
            failed_casts=failed_casts,
            row_counts=[int(row.row_count) for row in rows] if with_row_counts else [],
        )

    def find_late_arrivals(
        self,
        state: "HistorizeStateManager.PipelineState",
        source_table_id: str,
        snapshot_column: str,
        arrival_column: str,
        filter_sql: Optional[str] = None,
        window_days: Optional[int] = None,
        bound_by_window: bool = False,
    ) -> Optional[LateArrivals]:
        """Find snapshots at or below the watermark that arrived after the last run.

        The incremental watermark assumes the snapshot column advances
        monotonically for the whole source. A row whose snapshot value is at or
        below the watermark but whose ``arrival_column`` (warehouse load time)
        postdates the previous run's start is a late arrival — watermark-only
        discovery would never see it. Comparing against the previous run's
        *start* (not finish) is deliberately conservative: a row loaded while
        that run was executing may or may not have been read, so it is offered
        again; the replay is idempotent, so the worst case is one redundant
        replay.

        Kept as a separate query rather than folded into
        :meth:`discover_unprocessed_snapshots`'s WHERE: an OR across the two
        predicates would defeat snapshot-column partition pruning on the common
        no-late-arrivals path, while this query prunes on ``arrival_column``
        (append-mode raw tables are auto-clustered on ``_dlt_ingested_at``).

        ``window_days`` bounds accepted lateness: late snapshots more than that
        many days behind the watermark are counted (``ignored_count``) but never
        offered for replay. Split with conditional aggregation so bounded and
        unbounded detection cost the same single scan.

        ``bound_by_window`` instead makes the window a lower bound on the
        snapshot in the WHERE, so the read prunes to the window on a source
        laid out by snapshot. Older late snapshots are then not seen at all:
        for a caller that runs detection on every run of a large source and
        would rather bound the read than be told about them.

        Returns None when there are no late arrivals (or no prior run to
        compare against).
        """
        if not state.has_successful_run or state.last_started_at is None:
            return None

        from dlt_saga.utility.filters import and_filter

        q_snapshot = self.destination.quote_identifier(snapshot_column)
        cast_expr = self.destination.cast_to_string(q_snapshot)
        base_where = self.late_rows_predicate(state, snapshot_column, arrival_column)

        window_bound = self._window_lower_bound(state.last_snapshot_value, window_days)
        if window_bound is not None and bound_by_window:
            safe_bound = self.destination.escape_string_literal(window_bound)
            base_where = f"{q_snapshot} >= TIMESTAMP '{safe_bound}' AND {base_where}"
            window_bound = None
        if window_bound is None:
            projection = f"""MIN({cast_expr}) AS min_snapshot,
                   COUNT(DISTINCT {cast_expr}) AS snapshot_count,
                   CAST(NULL AS {self.destination.type_name("string")}) AS ignored_min,
                   0 AS ignored_count"""
        else:
            safe_bound = self.destination.escape_string_literal(window_bound)
            in_window = f"{q_snapshot} >= TIMESTAMP '{safe_bound}'"
            projection = f"""MIN(CASE WHEN {in_window} THEN {cast_expr} END) AS min_snapshot,
                   COUNT(DISTINCT CASE WHEN {in_window} THEN {cast_expr} END) AS snapshot_count,
                   MIN(CASE WHEN NOT ({in_window}) THEN {cast_expr} END) AS ignored_min,
                   COUNT(DISTINCT CASE WHEN NOT ({in_window}) THEN {cast_expr} END) AS ignored_count"""

        sql = f"""
            SELECT {projection}
            FROM {source_table_id}
            WHERE {and_filter(filter_sql, base_where)}
        """
        rows = list(self.destination.execute_sql(sql, self.schema))
        if not rows:
            return None
        row = rows[0]
        if row.min_snapshot is None and not (row.ignored_count or 0):
            return None
        return LateArrivals(
            min_snapshot=row.min_snapshot,
            snapshot_count=int(row.snapshot_count or 0),
            ignored_count=int(row.ignored_count or 0),
            ignored_min=row.ignored_min,
        )

    def late_rows_predicate(
        self,
        state: "HistorizeStateManager.PipelineState",
        snapshot_column: str,
        arrival_column: str,
        min_snapshot: Optional[str] = None,
    ) -> str:
        """WHERE body matching rows at or below the watermark that arrived late.

        The one definition of a late row, shared by detection
        (:meth:`find_late_arrivals`) and by a run that processes those rows
        directly. ``min_snapshot`` adds a lower bound on the snapshot, which
        lets the read prune to where detection found them.
        """
        q_snapshot = self.destination.quote_identifier(snapshot_column)
        q_arrival = self.destination.quote_identifier(arrival_column)
        safe_wm = self.destination.escape_string_literal(state.last_snapshot_value)
        started = state.last_started_at
        started_iso = (
            started.isoformat() if hasattr(started, "isoformat") else str(started)
        )
        safe_started = self.destination.escape_string_literal(started_iso)
        predicate = (
            f"{q_snapshot} <= TIMESTAMP '{safe_wm}' "
            f"AND {q_arrival} > TIMESTAMP '{safe_started}'"
        )
        if min_snapshot is not None:
            safe_min = self.destination.escape_string_literal(min_snapshot)
            predicate = f"{q_snapshot} >= TIMESTAMP '{safe_min}' AND {predicate}"
        return predicate

    def _window_lower_bound(
        self, watermark: Optional[str], window_days: Optional[int]
    ) -> Optional[str]:
        """Render the accepted-lateness floor: watermark minus window_days.

        The watermark string is our own ``cast_to_string`` rendering of a
        timestamp, so it parses back with ``fromisoformat`` on every supported
        destination. If it ever doesn't, the window degrades to unbounded with
        a warning rather than blocking detection.
        """
        if window_days is None or watermark is None:
            return None
        bound = self.watermark_minus(watermark, timedelta(days=window_days))
        if bound is None:
            self.logger.warning(
                f"Could not parse watermark '{watermark}' to apply "
                f"late_arrival_window_days={window_days}; treating the window "
                f"as unbounded for this run"
            )
        return bound

    @staticmethod
    def watermark_minus(watermark: str, interval: timedelta) -> Optional[str]:
        """The watermark moved back by ``interval``; None when it doesn't parse."""
        try:
            return (datetime.fromisoformat(watermark) - interval).isoformat(sep=" ")
        except ValueError:
            return None
