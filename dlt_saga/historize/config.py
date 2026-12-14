"""Configuration for the historize command.

Defines HistorizeConfig which controls how snapshot data is historized:
into SCD2 tables with _dlt_valid_from/_dlt_valid_to periods, into SCD1
tables holding only the latest version per key, or into insert-only tables
holding each key as first delivered.
"""

import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from dlt_saga.utility.filters import (
    FilterSpec,
    JsonPath,
    json_path_definition,
    parse_filters,
    parse_json_path,
)
from dlt_saga.utility.filters import filter_field_metadata as _filter_field_metadata
from dlt_saga.utility.system_columns import HISTORIZE_SYSTEM_COLUMNS, SNAPSHOT_ALIAS

# Bare SQL identifier: letters/underscore start, then letters/digits/underscore.
# Column names interpolated into historize SQL are checked against this so a
# config value can't inject SQL or silently break unquoted interpolation.
_SQL_IDENT = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

STRATEGIES = ("scd2", "scd1", "insert_only")
DELIVERIES = ("full", "incremental")

# dlt logical types a json_columns entry may take. The scalar types convert
# the value's text (an object or array is JSON text, so only ``text`` keeps
# it); ``json`` keeps the value as a JSON document in the destination's JSON
# type.
JSON_COLUMN_TYPES = ("text", "bigint", "double", "bool", "timestamp", "date", "json")
_JSON_COLUMN_KEYS = {"column", "path", "data_type", "array", "when"}
_DELETION_KEY_KEYS = {"pipeline", "scope", "max_deleted_fraction"}
_DELETION_SCOPE_KEYS = {"column"}


@dataclass(frozen=True)
class JsonColumn:
    """One ``historize.json_columns`` entry, with its defaults resolved."""

    name: str
    column: str
    path: JsonPath
    data_type: str = "text"
    # The path leads to a JSON array, and the column is an array holding each
    # of its elements as ``data_type``.
    array: bool = False
    # Conditions on the source row, all of which must hold for the value to
    # be read; the column is NULL (an empty array, for ``array``) on any other
    # row.
    when: Tuple[FilterSpec, ...] = ()

    @property
    def is_document(self) -> bool:
        """Whether the entry keeps each value as a JSON document (``json``)."""
        return self.data_type == "json"

    @property
    def is_value_only(self) -> bool:
        """Whether the column can only be carried, never compared.

        A JSON document or an array can't be compared, ordered or grouped on
        every destination.
        """
        return self.is_document or self.array

    def definition(self) -> List[Any]:
        """What the entry reads and converts, with defaults spelled out.

        The config fingerprint stores it per output name, so redefining an
        entry is told apart from adding or removing one. ``array`` and
        ``when`` show only when set, so an entry without them is stored as it
        was before the keys existed.
        """
        data_type = f"array<{self.data_type}>" if self.array else self.data_type
        definition = [self.column, json_path_definition(self.path), data_type]
        if self.when:
            definition.append([condition.definition() for condition in self.when])
        return definition


def parse_json_columns(
    raw: Any, reserved: Optional[set] = None
) -> Tuple[JsonColumn, ...]:
    """Parse and validate the ``historize.json_columns`` mapping.

    Args:
        raw: The mapping from YAML (output name →
            ``{column, path, data_type, array, when}``).
        reserved: Lower-cased names an output column may not take, beyond the
            framework's system columns.

    Raises:
        ValueError: Malformed entry, unknown key or type, a duplicate or
            reserved output name, or a ``when`` reading another entry.
    """
    if raw is None:
        return ()
    if not isinstance(raw, dict):
        raise ValueError(
            "historize.json_columns must be a mapping of output column name to "
            f"{{column, path, data_type, array, when}}, got {type(raw).__name__}"
        )
    taken = {c.lower() for c in HISTORIZE_SYSTEM_COLUMNS | {SNAPSHOT_ALIAS}}
    taken |= reserved or set()
    seen: Dict[str, str] = {}
    specs = []
    for name, entry in raw.items():
        label = f"historize.json_columns.{name}"
        if not isinstance(name, str) or not _SQL_IDENT.match(name):
            raise ValueError(f"{label}: output name must be a valid SQL identifier")
        if name.lower() in seen:
            raise ValueError(
                f"{label}: duplicates '{seen[name.lower()]}' (column names are "
                f"case-insensitive)"
            )
        if name.lower() in taken:
            raise ValueError(
                f"{label}: '{name}' is reserved for historize's own columns; choose "
                f"another output name"
            )
        seen[name.lower()] = name
        specs.append(_parse_json_column(name, entry, label))
    for spec in specs:
        for condition in spec.when:
            if condition.column.lower() in seen:
                raise ValueError(
                    f"historize.json_columns.{spec.name}: 'when' reads "
                    f"'{condition.column}', which is a json_columns entry. A "
                    f"condition reads a column of the source; give it a 'path' "
                    f"to read a value inside a JSON column"
                )
    return tuple(specs)


def _parse_json_column(name: str, entry: Any, label: str) -> JsonColumn:
    if not isinstance(entry, dict):
        raise ValueError(
            f"{label}: must be a mapping with 'column', 'path' (and optionally "
            f"'data_type', 'array', 'when'), got {type(entry).__name__}"
        )
    unknown = sorted(set(entry) - _JSON_COLUMN_KEYS)
    if unknown:
        raise ValueError(
            f"{label}: unknown key(s) {unknown}. Valid: {sorted(_JSON_COLUMN_KEYS)}"
        )
    column = entry.get("column")
    if not isinstance(column, str) or not _SQL_IDENT.match(column):
        raise ValueError(
            f"{label}: 'column' is required and must be a valid SQL identifier "
            f"naming the source's JSON column"
        )
    if entry.get("path") is None:
        raise ValueError(
            f"{label}: 'path' is required — the dotted path (or list of keys "
            f"and selectors) to the value inside '{column}'"
        )
    path = parse_json_path(entry["path"], label)
    data_type = entry.get("data_type", "text")
    if data_type not in JSON_COLUMN_TYPES:
        raise ValueError(
            f"{label}: data_type must be one of {', '.join(JSON_COLUMN_TYPES)}, "
            f"got '{data_type}'"
        )
    array = entry.get("array", False)
    if not isinstance(array, bool):
        raise ValueError(f"{label}: 'array' must be true or false, got {array!r}")
    return JsonColumn(
        name=name,
        column=column,
        path=path,
        data_type=data_type,
        array=array,
        when=_parse_when(entry.get("when"), label),
    )


def _parse_when(raw: Any, label: str) -> Tuple[FilterSpec, ...]:
    """Parse an entry's ``when``: one filter mapping, or a list of them."""
    if raw is None:
        return ()
    conditions = parse_filters(
        [raw] if isinstance(raw, dict) else raw, context=f"{label}.when"
    )
    if not conditions:
        raise ValueError(
            f"{label}: 'when' must hold at least one condition "
            f"({{column, path, op, value}}, as in filters)"
        )
    return tuple(conditions)


@dataclass(frozen=True)
class DeletionKeySource:
    """One ``historize.deletion_keys`` entry: a pipeline whose loads are key sweeps."""

    pipeline: str
    scope_column: Optional[str] = None
    max_deleted_fraction: Optional[float] = None


def parse_deletion_keys(raw: Any) -> Tuple[DeletionKeySource, ...]:
    """Parse and validate the ``historize.deletion_keys`` list.

    Raises:
        ValueError: Malformed entry, unknown key, or a pipeline listed twice.
    """
    if raw is None:
        return ()
    if not isinstance(raw, list) or not raw:
        raise ValueError(
            "historize.deletion_keys must be a non-empty list of "
            "{pipeline, scope, max_deleted_fraction} entries, got "
            f"{type(raw).__name__ if not isinstance(raw, list) else 'an empty list'}"
        )
    sources: List[DeletionKeySource] = []
    seen: set = set()
    for index, entry in enumerate(raw):
        source = _parse_deletion_key_source(entry, f"historize.deletion_keys[{index}]")
        if source.pipeline in seen:
            raise ValueError(
                f"historize.deletion_keys lists pipeline '{source.pipeline}' more "
                f"than once"
            )
        seen.add(source.pipeline)
        sources.append(source)
    return tuple(sources)


def _parse_deletion_key_source(entry: Any, label: str) -> DeletionKeySource:
    if not isinstance(entry, dict):
        raise ValueError(
            f"{label}: must be a mapping with 'pipeline' (and optionally 'scope', "
            f"'max_deleted_fraction'), got {type(entry).__name__}"
        )
    unknown = sorted(set(entry) - _DELETION_KEY_KEYS)
    if unknown:
        raise ValueError(
            f"{label}: unknown key(s) {unknown}. Valid: {sorted(_DELETION_KEY_KEYS)}"
        )
    pipeline = entry.get("pipeline")
    if not isinstance(pipeline, str) or not pipeline.strip():
        raise ValueError(
            f"{label}: 'pipeline' is required — the name of the pipeline whose "
            f"loads each hold the complete list of keys"
        )
    scope_column = None
    scope = entry.get("scope")
    if scope is not None:
        if not isinstance(scope, dict) or set(scope) != _DELETION_SCOPE_KEYS:
            raise ValueError(
                f"{label}: 'scope' must be a mapping with exactly the key "
                f"'column', got {scope!r}"
            )
        scope_column = scope["column"]
        if not isinstance(scope_column, str) or not _SQL_IDENT.match(scope_column):
            raise ValueError(
                f"{label}: scope.column must be a valid SQL identifier, got "
                f"{scope_column!r}"
            )
    fraction = entry.get("max_deleted_fraction")
    if fraction is not None:
        is_number = isinstance(fraction, (int, float)) and not isinstance(
            fraction, bool
        )
        if not is_number or not 0 < fraction < 1:
            raise ValueError(
                f"{label}: max_deleted_fraction must be a number above 0 and "
                f"below 1, got {fraction!r}"
            )
        fraction = float(fraction)
    return DeletionKeySource(
        pipeline=pipeline.strip(),
        scope_column=scope_column,
        max_deleted_fraction=fraction,
    )


@dataclass
class HistorizeConfig:
    """Configuration for historizing a pipeline's raw snapshot data.

    This config is nested under the `historize:` key in pipeline YAML files.
    For pipelines that also run ingest, primary_key is inherited from the
    top-level config if not specified here.

    For external-delivery pipelines (write_disposition: "historize"), source
    location is specified via top-level source_database, source_schema,
    source_table fields (shared with ingest config).
    """

    strategy: str = field(
        default="scd2",
        metadata={
            "description": (
                "How changes are kept. 'scd2' (default): every version of a key "
                "is kept, with _dlt_valid_from/_dlt_valid_to validity periods. "
                "'scd1': only the latest version per key is kept — a newer "
                "version overwrites the stored row, so superseded values do not "
                "survive in the historized table. 'insert_only': each key is "
                "inserted once, as first delivered, and never updated — for "
                "sources whose records don't change, such as events delivered "
                "with occasional duplicates. Changing it requires a full "
                "refresh, and moving from scd1 to scd2 can't recover the "
                "versions scd1 already overwrote."
            ),
            "enum": list(STRATEGIES),
        },
    )

    delivery: str = field(
        default="full",
        metadata={
            "description": (
                "What each snapshot_column value holds. 'full' (default): every "
                "record that exists at that time, so a record missing from a "
                "snapshot has been deleted and one returning after missing "
                "snapshots has reappeared. 'incremental': only the records sent "
                "in that delivery (new, changed or re-sent), so a missing record "
                "means nothing — deletion detection, gap-driven reappearance and "
                "merge_key don't apply, and scd2 opens a version only when a "
                "record's values change. Set it from what each snapshot holds, "
                "not from incremental ingest: rows fetched past a cursor are "
                "'incremental', new files that are each a complete export are "
                "'full'. Changing it requires a full refresh."
            ),
            "enum": list(DELIVERIES),
        },
    )

    order_by: Optional[List[str]] = field(
        default=None,
        metadata={
            "description": (
                "strategy: scd1 only. Columns that rank the versions of a key, "
                "highest wins (NULL ranks lowest). Defaults to [snapshot_column]; "
                "when snapshot_column isn't listed, it is appended as the final "
                "tiebreaker. "
                "Each column must be carried into the historized table (a value "
                "column, or snapshot_column itself), since later runs compare "
                "against the stored version. A version tying with the stored "
                "one on every column replaces it, so re-processing a corrected "
                "source row takes effect."
            )
        },
    )

    watermark_lookback_hours: Optional[int] = field(
        default=None,
        metadata={
            "description": (
                "strategy: scd1 only. How far behind the watermark (the highest "
                "snapshot_column value already processed) an incremental run "
                "starts reading. Unset (default): only rows above the "
                "watermark are read, so a row that becomes visible in the "
                "source with a snapshot_column value at or below it is never "
                "merged. Set to N: every incremental run also re-reads the "
                "rows from N hours before the watermark, and such a row is "
                "merged if it outranks the stored version of its key. Rows "
                "already merged write nothing. For a source whose rows can "
                "appear out of snapshot_column order and that has no "
                "arrival_column for late-arrival detection, such as a table "
                "fed by a stream. Every incremental run then reads that "
                "stretch of the source again, also when nothing is new. Size "
                "it from how far behind the newest row a late one can appear. "
                "Changing it needs no rebuild."
            ),
            "minimum": 1,
        },
    )

    dedup_window_days: Optional[int] = field(
        default=None,
        metadata={
            "description": (
                "strategy: insert_only only. Bounds the check for whether a key "
                "is already stored. Unset (default): every key is checked "
                "against the whole historized table, so a key is never stored "
                "twice. Set to N: only rows whose dedup_window_column (a date "
                "or timestamp) falls on a day the processed rows touch, "
                "widened by N days each way, are checked — the read no longer "
                "grows with the table, and a duplicate whose stored copy lies "
                "further away is stored again. 0 is exact when duplicates "
                "always share the column's value; otherwise size it from how "
                "far apart duplicates occur in that column."
            ),
            "minimum": 0,
        },
    )

    dedup_window_column: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "strategy: insert_only only. The date or timestamp column "
                "dedup_window_days / dedup_window_hours bound the stored-key "
                "check on. Defaults to partition_column. Must be a column "
                "carried into the historized table (not snapshot_column). The "
                "window only reduces the read where the historized table "
                "prunes by this column: partition or cluster on it."
            )
        },
    )

    dedup_window_hours: Optional[int] = field(
        default=None,
        metadata={
            "description": (
                "strategy: insert_only only; instead of dedup_window_days. "
                "Bounds the check for whether a key is already stored by the "
                "values of dedup_window_column (a timestamp) the processed "
                "rows hold: only stored rows from N hours before their lowest "
                "value to N hours after their highest are checked, per hour "
                "of the column the rows fall in. A run "
                "processing a short stretch of the column then checks that "
                "stretch plus the window, not whole days, where the "
                "historized table is laid out to prune by the column within "
                "a day (clustered on it). A duplicate whose stored copy lies "
                "further away is stored again. 0 is exact when duplicates "
                "always share the column's value."
            ),
            "minimum": 0,
        },
    )

    batch_max_rows: Optional[int] = field(
        default=None,
        metadata={
            "description": (
                "strategy: insert_only only. Upper bound on the source rows "
                "processed per statement. Unset (default): a run processes "
                "all its snapshots in one statement. Set: a run with more to "
                "process (a first run, a full refresh, a backlog) splits its "
                "snapshots into consecutive batches of at most this many "
                "rows, each recorded when it completes, so an interrupted run "
                "resumes after the last finished batch. A single snapshot "
                "larger than this is one batch. Size it from what one "
                "statement handles on the destination for rows of this width."
            ),
            "minimum": 1,
        },
    )

    snapshot_column: str = field(
        default="_dlt_ingested_at",
        metadata={
            "description": (
                "Column that identifies each delivery in the source table: rows "
                "sharing a value form one delivery, and the value becomes "
                "valid_from. Under delivery: full each delivery is a complete "
                "snapshot of the source; under incremental it holds only the "
                "records sent in it. "
                "Defaults to '_dlt_ingested_at', which is injected automatically for append and replace pipelines."
            )
        },
    )

    primary_key: Optional[List[str]] = field(
        default=None,
        metadata={
            "description": (
                "Column(s) that uniquely identify a business entity across snapshots. "
                "Inherited from the top-level pipeline primary_key if not set here."
            )
        },
    )

    nullable_key_columns: Optional[List[str]] = field(
        default=None,
        metadata={
            "description": (
                "primary_key column(s) that may be NULL. NULL counts as a key value "
                "for them: key joins compare null-safe and the NULL-key guard skips "
                "them. Must be a subset of primary_key. Inherited from the top-level "
                "nullable_key_columns if not set here."
            )
        },
    )

    track_columns: Optional[List[str]] = field(
        default=None,
        metadata={
            "description": (
                "Columns to include in change detection. When set, only these columns are hashed; "
                "all other non-PK columns are ignored for change detection but still appear in the output. "
                "Applied before ignore_columns. Dropping a column from this list applies from the "
                "next run; adding one requires a full refresh."
            )
        },
    )

    ignore_columns: List[str] = field(
        default_factory=list,
        metadata={
            "description": (
                "Columns to exclude from change detection. These columns are still present in the "
                "output table but do not trigger a new SCD2 record when their value changes "
                "(to leave a column out of the output table, use exclude_columns). "
                "Applied after track_columns when both are set. Adding a column here applies from "
                "the next run; removing one requires a full refresh."
            )
        },
    )

    exclude_columns: List[str] = field(
        default_factory=list,
        metadata={
            "description": (
                "Source columns left out of the historized table, and so out of change "
                "detection (ignore_columns keeps a column in the output and only stops it "
                "from opening versions). Works under both strategies. Cannot name a key, "
                "snapshot, order_by, partition or cluster column, a column also listed in "
                "track_columns or ignore_columns, or a json_columns output name. Adding a "
                "column here applies from the next run: a column already on the historized "
                "table keeps its history and new versions carry NULL in it. Removing one "
                "requires a full refresh."
            )
        },
    )

    table_suffix: str = field(
        default="_historized",
        metadata={
            "description": (
                "Suffix appended to the source table name to derive the historized table name. "
                "Defaults to '_historized'. (Legacy alias: output_table_suffix.)"
            )
        },
    )

    schema_name: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Schema to write the historized table to. Used directly in prod; "
                "in dev it is composed with the developer sandbox "
                "(<sandbox>_<schema_name>) so a shared config stays isolated per "
                "developer. Defaults to the same schema as the source. "
                "(Legacy alias: output_schema.)"
            )
        },
    )

    table_name: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Explicit name for the historized output table. Overrides "
                "table_suffix when set; group-prefixed in dev like the ingest "
                "table. (Legacy alias: output_table.)"
            )
        },
    )

    valid_from_column: str = field(
        default="_dlt_valid_from",
        metadata={
            "description": (
                "Name of the SCD2 valid-from column in the historized table. "
                "Defaults to '_dlt_valid_from'."
            )
        },
    )

    valid_to_column: str = field(
        default="_dlt_valid_to",
        metadata={
            "description": (
                "Name of the SCD2 valid-to column in the historized table. "
                "Defaults to '_dlt_valid_to'."
            )
        },
    )

    is_deleted_column: str = field(
        default="_dlt_is_deleted",
        metadata={
            "description": (
                "Name of the soft-delete marker column in the historized table. "
                "Defaults to '_dlt_is_deleted'."
            )
        },
    )

    partition_column: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Column to partition the historized table by. Unset by default: "
                "the SCD2 validity columns don't make good partition keys "
                "(current-state reads touch every partition), so the layout "
                "default is clustering instead. Partitioning can't be changed "
                "in place; a mismatch against an existing table is reported "
                "and requires a full refresh."
            )
        },
    )

    cluster_columns: Optional[List[str]] = field(
        default=None,
        metadata={
            "description": (
                "Columns to cluster the historized table by (max 4). Unset "
                "(the default) clusters a newly created table by "
                "[valid_to_column, valid_from_column] and leaves an existing "
                "table's clustering alone. Set explicitly to enforce clustering "
                "on every run — an empty list removes clustering."
            )
        },
    )

    track_deletions: Optional[bool] = field(
        default=None,
        metadata={
            "description": (
                "When True, rows that disappear from the source produce a deletion marker row "
                "(_dlt_is_deleted=True) in the historized table. "
                "When False, no deletion markers are written, but under scd2 with "
                "delivery: full a record returning unchanged after missing snapshots still "
                "opens a version; use delivery: incremental when snapshots hold "
                "only the records sent. Defaults to True for "
                "strategy: scd2 with delivery: full. Opt-in for strategy: scd1, "
                "where a deleted key keeps its row with _dlt_is_deleted=True "
                "(order_by must then start with snapshot_column). Not "
                "supported with delivery: incremental."
            )
        },
    )

    merge_key: Optional[List[str]] = field(
        default=None,
        metadata={
            "description": (
                "Columns that scope deletion detection and gap-driven reappearance "
                "logic — the historize analogue of dlt's SCD2 merge_key. Must be a "
                "subset of primary_key. When set, a key is considered deleted only "
                "if it disappears from a snapshot containing other rows that share "
                "the same merge_key value; snapshots from sibling groups don't "
                "drive deletions or reappearances for this group. Use when the "
                "source unions independently-delivered partitions sharing one "
                "snapshot column (per-instance / per-tenant feeds). Defaults to "
                "None (global scope, current behavior)."
            )
        },
    )

    deletion_keys: Optional[List[Dict[str, Any]]] = field(
        default=None,
        metadata={
            "description": (
                "delivery: incremental only. Deletion tracking for a source that "
                "doesn't say what it deleted: a list of pipelines whose loads "
                "are key sweeps, each load holding every key that exists in the "
                "source (or, with scope, every key in a window). A stored key "
                "missing from a sweep gets a deletion marker dated at the sweep "
                "(strategy: scd1 flags its row); one that is back in a later "
                "sweep is reopened with its last-seen values. Each entry: "
                "'pipeline' (required; its table carries this table's "
                "primary_key columns, loaded with write_disposition append or "
                "replace, one load per sweep), 'scope: {column}' for a sweep "
                "covering only recent records (the key table carries the column "
                "too, and a stored version is judged only when its own value is "
                "at or above the oldest one in the sweep; use a column that "
                "never decreases per record, such as a created or modified "
                "timestamp), and 'max_deleted_fraction' (above 0, below 1; off "
                "by default) to fail the run before writing when a sweep would "
                "delete more than that share of the keys it judges. A sweep is "
                "applied once the key pipeline's load of it has completed. "
                "Requires snapshot_column to be the load time (arrival_column)."
            )
        },
    )

    detect_failed_casts: bool = field(
        default=False,
        metadata={
            "description": (
                "Whether to look for json_columns values that are present but "
                "don't convert to their data_type (they are written as NULL "
                "either way) and warn naming the column. Off by default: the "
                "check reads the JSON columns of every row a run processes a "
                "second time, which on a large source costs about as much as "
                "the run itself. Turn it on while settling a config's types, "
                "or on a small source."
            )
        },
    )

    detect_late_arrivals: Optional[bool] = field(
        default=None,
        metadata={
            "description": (
                "Handling of snapshots that land in the source after later "
                "snapshots have already been historized (below the incremental "
                "watermark). Unset (default): detect and warn, suggesting this "
                "key — nothing is replayed. true: automatically rewind and "
                "replay history from the earliest late snapshot (refused with a "
                "warning if raw no longer contains every historized snapshot in "
                "the rewind window, e.g. after partition expiration). false: "
                "skip detection entirely (silences the warning). Under "
                "strategy: insert_only nothing is rewound, so unset and true "
                "both process the late rows themselves (only those rows, not "
                "the snapshots since) and false skips detection. Detection "
                "compares arrival_column against the previous run's start time, "
                "so it only engages when snapshot_column differs from "
                "arrival_column and the source retains snapshot history (append "
                "or historize write dispositions)."
            )
        },
    )

    late_arrival_window_days: Optional[int] = field(
        default=None,
        metadata={
            "description": (
                "How late a snapshot may arrive and still be replayed "
                "automatically, in days behind the incremental watermark. Late "
                "snapshots older than this are ignored with a warning (handle "
                "them manually with --historize-from). Bounds the worst-case "
                "rewind: without it, a stray very old file triggers a "
                "correspondingly large replay. Only meaningful with "
                "detect_late_arrivals: true; omit for no bound. Under "
                "strategy: insert_only it bounds the detection read itself: "
                "late rows are looked for only this many days behind the "
                "watermark, and older ones are neither inserted nor reported."
            )
        },
    )

    arrival_column: str = field(
        default="_dlt_ingested_at",
        metadata={
            "description": (
                "Column holding each row's warehouse arrival time, used to detect "
                "late-arriving snapshots. Defaults to '_dlt_ingested_at' (injected "
                "automatically by saga ingest); external deliveries can point it at "
                "their own load-time column. Detection is skipped when the column "
                "is absent from the source or equal to snapshot_column. A custom "
                "arrival column is still a normal value column — add it to "
                "ignore_columns so a redelivery of unchanged data doesn't register "
                "as a change."
            )
        },
    )

    table_format: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Table format for the historized table. Overrides the profile-level "
                "table_format for this pipeline specifically. "
                "Supported values depend on the destination: 'native', 'iceberg' (BigQuery, Databricks), "
                "'delta', 'delta_uniform' (Databricks only). "
                "When omitted, the resolution chain is: pipeline.historize.table_format → "
                "pipeline.table_format → profile.historize.table_format → profile.table_format → 'native'."
            )
        },
    )

    filters: Optional[List[Dict[str, Any]]] = field(
        default=None,
        metadata=_filter_field_metadata(
            "Declarative row filters applied during historize (AND-joined). "
            "Same schema as the top-level filters: block but applied only to "
            "the source read in the historize SQL — independent of any ingest "
            "filter. Useful for partitioning one source table into multiple "
            "tenant-scoped histories (combine with historize.table_name). "
            "Operators: eq (default), ne, in, not_in, is_null, is_not_null, "
            "matches. Path-based filters drill into JSON columns and compare "
            "as strings."
        ),
    )

    json_columns: Optional[Dict[str, Dict[str, Any]]] = field(
        default=None,
        metadata={
            "description": (
                "Typed columns extracted from a JSON column of the source, keyed "
                "by output column name: {column, path, data_type, array, when}. "
                "'column' and 'path' (dotted string or list, as in filters) are "
                "required; 'data_type' defaults to text. A path in list form may hold a "
                "selector ({path, op, value}) in place of a key: it picks the "
                "first element of the array at that position whose value at the "
                "selector's path satisfies the comparison, and the rest of the "
                "path is read from that element. text holds the value as text — a "
                "scalar unquoted, an object or array as its JSON text; bigint, "
                "double, bool, timestamp and date convert that text; json keeps "
                "the value as a JSON document in the destination's JSON type "
                "(JSON on BigQuery and DuckDB, STRING on Databricks). 'array: "
                "true' reads the JSON array at the path into an array column "
                "whose elements are converted to data_type, in the array's "
                "order: elements that are JSON null or don't convert are left "
                "out, and anything but an array at the path gives an empty "
                "array, never NULL. They are "
                "added to the source's columns — the JSON column itself is "
                "still carried — and can be used like any source column "
                "(primary_key, order_by, partition_column, cluster_columns, "
                "filters, columns), except that a json or array entry is a "
                "value column only: it can't be a key, snapshot, order_by, "
                "partition or cluster column, a json entry can't be compared "
                "by a filter without a path, and an array entry can't be "
                "filtered on. A "
                "missing path, JSON null, or a value that doesn't convert "
                "yields NULL; values that fail to convert are warned about. "
                "'when' (optional) is one filter mapping or a list of them "
                "({column, path, op, value}, as in filters, AND-joined) read "
                "from the source's own columns: the value is extracted only on "
                "rows where every condition holds, and is NULL (an empty array "
                "under array) on the rest. "
                "Adding or removing an entry is a schema change on the "
                "historized table; redefining an existing entry (column, path, "
                "data_type, array or when) requires a full refresh."
            ),
            "$ref": "dlt_common.json#/$defs/json_column",
        },
    )

    description: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Table-level description for the historized table. Overrides the "
                "top-level 'description' for the historized table only; inherits "
                "it when omitted. Honored when persist_docs.table is true."
            )
        },
    )

    classification: Optional[List[str]] = field(
        default=None,
        metadata={
            "description": (
                "Table-level classification for the historized table (e.g. "
                "['pii']). Overrides the top-level 'classification' for the "
                "historized table only; inherits it when omitted."
            )
        },
    )

    columns: Optional[Dict[str, Dict[str, Any]]] = field(
        default=None,
        metadata={
            "description": (
                "Per-column description/classification overrides for the "
                "historized table, merged over the top-level 'columns' (override "
                "only the keys you specify; inherit the rest). Use to document or "
                "classify a column differently on the historized table."
            ),
            "$ref": "dlt_common.json#/$defs/column_hint",
        },
    )

    persist_docs: Optional[Dict[str, bool]] = field(
        default=None,
        metadata={
            "description": (
                "Overrides the top-level persist_docs for the historized table "
                "only ({table, columns} — whether to write the table/column "
                "descriptions). Inherits the top-level value when omitted."
            )
        },
    )

    def __post_init__(self):
        for attr in (
            "primary_key",
            "classification",
            "track_columns",
            "ignore_columns",
            "exclude_columns",
            "cluster_columns",
            "merge_key",
            "order_by",
        ):
            if isinstance(getattr(self, attr), str):
                setattr(self, attr, [getattr(self, attr)])
        self._validate_choices()
        self._deletion_key_specs = parse_deletion_keys(self.deletion_keys)
        # Delivery first: an option it rules out shouldn't get a strategy
        # error suggesting a fix that delivery then rejects.
        self._validate_delivery_options()
        self._validate_strategy_options()
        if self.track_deletions is None:
            self.track_deletions = self.strategy == "scd2" and self.is_full_delivery
        if (
            self.late_arrival_window_days is not None
            and self.late_arrival_window_days < 1
        ):
            raise ValueError(
                f"late_arrival_window_days must be a positive number of days, "
                f"got {self.late_arrival_window_days}"
            )
        self._validate_column_identifiers()
        self._json_column_specs = parse_json_columns(
            self.json_columns,
            reserved={
                c.lower()
                for c in (
                    self.valid_from_column,
                    self.valid_to_column,
                    self.is_deleted_column,
                )
            },
        )
        self._validate_exclude_columns()
        self._validate_value_only_json_columns()
        self._validate_deletion_keys()

    @property
    def json_column_specs(self) -> Tuple[JsonColumn, ...]:
        """The parsed ``json_columns`` entries, in config order."""
        return self._json_column_specs

    @property
    def deletion_key_specs(self) -> Tuple[DeletionKeySource, ...]:
        """The parsed ``deletion_keys`` entries, in config order."""
        return self._deletion_key_specs

    @property
    def emits_is_deleted(self) -> bool:
        """Whether the historized table carries the deleted flag."""
        return (
            self.has_validity_end
            or bool(self.track_deletions)
            or bool(self._deletion_key_specs)
        )

    @property
    def is_full_delivery(self) -> bool:
        """Whether each snapshot holds every record that exists at that time."""
        return self.delivery == "full"

    @property
    def is_scd1(self) -> bool:
        """Whether only the latest version per key is kept."""
        return self.strategy == "scd1"

    @property
    def is_insert_only(self) -> bool:
        """Whether each key is inserted once and never updated."""
        return self.strategy == "insert_only"

    @property
    def dedup_window_key(self) -> Optional[str]:
        """The key bounding the insert_only stored-key check; None when unbounded."""
        if self.dedup_window_hours is not None:
            return "dedup_window_hours"
        if self.dedup_window_days is not None:
            return "dedup_window_days"
        return None

    @property
    def dedup_column(self) -> Optional[str]:
        """The column a dedup window bounds the stored-key check on."""
        return self.dedup_window_column or self.partition_column

    def dedup_window_layout_warning(
        self, partition_column: Optional[str], cluster_columns: Optional[List[str]]
    ) -> Optional[str]:
        """Why a table laid out this way can't prune by the dedup window; None when it can.

        A window on a column the historized table isn't laid out by reads as
        much as no window and still misses the duplicates outside it. A day
        window is pruned by partitioning or clustering on the column, an hour
        window only by clustering.
        """
        key, column = self.dedup_window_key, self.dedup_column
        if not key or not column:
            return None
        clustered = column.lower() in {c.lower() for c in cluster_columns or []}
        partitioned = column.lower() == (partition_column or "").lower()
        if clustered or (partitioned and self.dedup_window_days is not None):
            return None
        if self.dedup_window_hours is not None:
            needed = "clustered"
            reads = "whole days" if partitioned else "the whole table"
            fix = f"Put '{column}' first in cluster_columns"
            if partitioned:
                fix += ", or use dedup_window_days"
        else:
            needed = "partitioned or clustered"
            reads = "the whole table"
            fix = f"Set partition_column to '{column}' or put it in cluster_columns"
        return (
            f"historize.{key} bounds the stored-key check on '{column}', which "
            f"the historized table is not {needed} by: the check still reads "
            f"{reads} and misses the duplicates outside the window. {fix}."
        )

    @property
    def has_validity_end(self) -> bool:
        """Whether a key has several versions, each closed by ``valid_to``."""
        return self.strategy == "scd2"

    @property
    def effective_order_by(self) -> List[str]:
        """Version ranking for scd1: ``order_by`` plus the snapshot tiebreaker.

        Empty for scd2, which orders versions by ``snapshot_column`` alone.
        """
        if not self.is_scd1:
            return []
        columns = list(self.order_by or [])
        # Case-insensitive, like column resolution on every destination.
        if self.snapshot_column.lower() not in {c.lower() for c in columns}:
            columns.append(self.snapshot_column)
        return columns

    def _validate_choices(self) -> None:
        """Reject values outside a closed set of choices."""
        for key, allowed in (("strategy", STRATEGIES), ("delivery", DELIVERIES)):
            value = getattr(self, key)
            if value not in allowed:
                raise ValueError(
                    f"historize.{key} must be one of {', '.join(allowed)}, "
                    f"got '{value}'"
                )

    def _validate_delivery_options(self) -> None:
        """Reject options that need full snapshots under ``delivery: incremental``.

        Both read a record's absence from a snapshot, which only means something
        when the snapshot holds every record.
        """
        if self.is_full_delivery:
            return
        unsupported = {
            "track_deletions": self.track_deletions is True,
            "merge_key": bool(self.merge_key),
        }
        for key, is_set in unsupported.items():
            if is_set:
                raise ValueError(
                    f"historize.{key} is not supported with delivery: incremental "
                    f"— each snapshot holds only the records sent in it, so a "
                    f"record's absence says nothing. Remove it, or use delivery: "
                    f"full if every snapshot is a complete copy of the source. To "
                    f"track deletions on an incremental source, list a pipeline "
                    f"that loads its keys under historize.deletion_keys."
                )

    def _validate_deletion_keys(self) -> None:
        """Reject ``deletion_keys`` where a key sweep can't be applied."""
        if not self._deletion_key_specs:
            return
        if self.is_insert_only:
            raise ValueError(
                "historize.deletion_keys is not supported with strategy: "
                "insert_only — a stored key is never compared or updated. Remove "
                "it, or use another strategy."
            )
        if self.is_full_delivery:
            raise ValueError(
                "historize.deletion_keys only applies to delivery: incremental — "
                "under delivery: full every snapshot is already a complete copy "
                "of the source, and track_deletions reads deletions from it. "
                "Remove deletion_keys, or set delivery: incremental."
            )
        if self.snapshot_column.lower() != self.arrival_column.lower():
            raise ValueError(
                "historize.deletion_keys requires snapshot_column to be the load "
                f"time (arrival_column, '{self.arrival_column}'): a sweep is dated "
                "by when it was loaded, and versions dated by another clock "
                f"('{self.snapshot_column}') can't be ordered against it."
            )
        carried_out = {c.lower() for c in self.exclude_columns}
        for source in self._deletion_key_specs:
            column = source.scope_column
            if column is None:
                continue
            if column.lower() == self.snapshot_column.lower():
                raise ValueError(
                    f"historize.deletion_keys: scope.column '{column}' is "
                    "snapshot_column, which says when a row was loaded, not "
                    "which records a sweep covers. Use a column of the record "
                    "itself, such as its created or modified timestamp."
                )
            if column.lower() in carried_out:
                raise ValueError(
                    f"historize.deletion_keys: scope.column '{column}' is listed "
                    "in exclude_columns, and a sweep is compared with the stored "
                    "version's value. Remove it from exclude_columns."
                )

    def _validate_strategy_options(self) -> None:
        """Reject options that have no meaning under the chosen strategy.

        Refused rather than ignored, so a config never reads as doing something
        it doesn't.
        """
        self._validate_watermark_lookback()
        if self.is_insert_only:
            self._validate_insert_only_options()
            return
        self._reject_insert_only_options()
        if not self.is_scd1:
            if self.order_by:
                raise ValueError(
                    "historize.order_by only applies to strategy: scd1 — scd2 "
                    "orders versions by snapshot_column. Remove order_by, or "
                    "set strategy: scd1."
                )
            return

        if self.order_by is not None and len(self.order_by) == 0:
            raise ValueError(
                "historize.order_by must be either omitted (rank versions by "
                "snapshot_column) or a non-empty list."
            )
        tracks_deletions = self.track_deletions is True
        flags_deletions = tracks_deletions or bool(self._deletion_key_specs)
        if flags_deletions and self.order_by:
            snapshot = self.snapshot_column.lower()
            if self.order_by[0].lower() != snapshot:
                suggested = [self.snapshot_column] + [
                    col for col in self.order_by if col.lower() != snapshot
                ]
                switch = (
                    "set track_deletions: false"
                    if tracks_deletions
                    else "remove deletion_keys"
                )
                raise ValueError(
                    "historize.order_by must start with snapshot_column when "
                    "strategy: scd1 tracks deletions — a deletion happens at a "
                    "snapshot and has no values for other ranking columns, so "
                    "they can only break ties within one snapshot. Use "
                    f"order_by: [{', '.join(suggested)}], or {switch}."
                )
        unsupported = {
            "merge_key": (
                bool(self.merge_key) and not tracks_deletions,
                "it only scopes deletion detection. Set track_deletions: true, "
                "or remove it.",
            ),
            "track_columns": (
                self.track_columns is not None,
                "every newer version replaces the stored one, so no column is "
                "excluded from change detection. Remove it, or use strategy: scd2.",
            ),
            "ignore_columns": (
                bool(self.ignore_columns),
                "every newer version replaces the stored one, so no column is "
                "excluded from change detection. Remove it, or use strategy: scd2.",
            ),
            "valid_to_column": (
                self.valid_to_column
                != self.__dataclass_fields__["valid_to_column"].default,
                "an scd1 table has no such column. Remove it, or use strategy: scd2.",
            ),
            "is_deleted_column": (
                self.is_deleted_column
                != self.__dataclass_fields__["is_deleted_column"].default
                and not flags_deletions,
                "an scd1 table only has it with track_deletions: true or "
                "deletion_keys. Set one of them, or remove it.",
            ),
        }
        for key, (is_set, reason) in unsupported.items():
            if is_set:
                raise ValueError(
                    f"historize.{key} is not supported with strategy: scd1 — {reason}"
                )

    def _validate_watermark_lookback(self) -> None:
        """Reject ``watermark_lookback_hours`` outside scd1, or below one hour.

        Re-reading rows is only free of side effects where a run ranks them
        against the stored row; scd2 would have to rewind and replay.
        """
        hours = self.watermark_lookback_hours
        if hours is None:
            return
        if not self.is_scd1:
            raise ValueError(
                "historize.watermark_lookback_hours only applies to strategy: "
                "scd1. Remove it, or set strategy: scd1."
            )
        if isinstance(hours, bool) or not isinstance(hours, int) or hours < 1:
            raise ValueError(
                f"historize.watermark_lookback_hours must be an integer of at "
                f"least 1, got {hours!r}"
            )

    def _reject_insert_only_options(self) -> None:
        """Reject the keys that only tune an insert_only run."""
        for key in (
            "dedup_window_days",
            "dedup_window_hours",
            "dedup_window_column",
            "batch_max_rows",
        ):
            if getattr(self, key) is not None:
                raise ValueError(
                    f"historize.{key} only applies to strategy: insert_only. "
                    f"Remove it, or set strategy: insert_only."
                )

    def _validate_insert_only_options(self) -> None:
        """Reject options that have no meaning when keys are never updated."""
        defaults = self.__dataclass_fields__
        reason = "a stored key is never compared or updated"
        unsupported = {
            "order_by": self.order_by is not None,
            "track_columns": self.track_columns is not None,
            "ignore_columns": bool(self.ignore_columns),
            "track_deletions": self.track_deletions is True,
            "merge_key": bool(self.merge_key),
            "valid_to_column": self.valid_to_column
            != defaults["valid_to_column"].default,
            "is_deleted_column": self.is_deleted_column
            != defaults["is_deleted_column"].default,
        }
        for key, is_set in unsupported.items():
            if is_set:
                raise ValueError(
                    f"historize.{key} is not supported with strategy: "
                    f"insert_only — {reason}. Remove it, or use another strategy."
                )
        for key, minimum in (
            ("dedup_window_days", 0),
            ("dedup_window_hours", 0),
            ("batch_max_rows", 1),
        ):
            value = getattr(self, key)
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
                raise ValueError(
                    f"historize.{key} must be an integer of at least {minimum}, "
                    f"got {value!r}"
                )
        if self.dedup_window_days is not None and self.dedup_window_hours is not None:
            raise ValueError(
                "historize.dedup_window_days and historize.dedup_window_hours "
                "both bound the stored-key check. Set one of them."
            )
        if self.dedup_window_key and not self.dedup_column:
            raise ValueError(
                f"historize.{self.dedup_window_key} bounds the stored-key check "
                f"on a column, and none is named. Set dedup_window_column (it "
                f"defaults to partition_column), or remove "
                f"{self.dedup_window_key} to check the whole table."
            )
        if self.dedup_window_column and not self.dedup_window_key:
            raise ValueError(
                "historize.dedup_window_column names the column a dedup window "
                "bounds on, and no window is set. Set dedup_window_days or "
                "dedup_window_hours, or remove it."
            )

    def _validate_column_identifiers(self):
        """Validate SQL identifier format for column name fields.

        Covers every config-supplied column name interpolated into historize
        SQL. ``primary_key`` is validated separately in ``validate()`` because
        it may still be inherited from the top-level config after construction.
        """
        for attr in (
            "snapshot_column",
            "arrival_column",
            "valid_from_column",
            "valid_to_column",
            "is_deleted_column",
            "partition_column",
            "dedup_window_column",
        ):
            value = getattr(self, attr)
            if value is not None and not _SQL_IDENT.match(value):
                raise ValueError(
                    f"{attr} must be a valid SQL identifier, got '{value}'"
                )
        for attr in (
            "cluster_columns",
            "merge_key",
            "track_columns",
            "ignore_columns",
            "exclude_columns",
            "order_by",
        ):
            for col in getattr(self, attr) or []:
                if not _SQL_IDENT.match(col):
                    raise ValueError(f"{attr} contains invalid SQL identifier: '{col}'")

    def _validate_exclude_columns(self) -> None:
        """Refuse ``exclude_columns`` entries the historized table has to carry.

        An excluded column isn't on the target, so nothing that reads the
        target can name it: the SQL's own columns, the table's layout, or a
        detection list (which would then say two things about one column).
        Keys are checked in ``validate()``, once ``primary_key`` may have been
        inherited.
        """
        if not self.exclude_columns:
            return
        excluded = {c.lower() for c in self.exclude_columns}
        conflicts = []
        for attr in (
            "snapshot_column",
            "order_by",
            "partition_column",
            "cluster_columns",
            "track_columns",
            "ignore_columns",
        ):
            value = getattr(self, attr)
            columns = [value] if isinstance(value, str) else value or []
            conflicts += [(attr, c) for c in columns if c.lower() in excluded]
        conflicts += [
            ("json_columns", spec.name)
            for spec in self._json_column_specs
            if spec.name.lower() in excluded
        ]
        if conflicts:
            listed = ", ".join(f"'{col}' ({attr})" for attr, col in conflicts)
            raise ValueError(
                f"historize.exclude_columns leaves column(s) out of the historized "
                f"table that other settings read from it: {listed}. Remove them "
                f"from exclude_columns or from the other setting."
            )

    def _value_only_json_columns(self) -> Dict[str, JsonColumn]:
        """The ``data_type: json`` and ``array`` entries, by lower-cased output name."""
        return {
            spec.name.lower(): spec
            for spec in self._json_column_specs
            if spec.is_value_only
        }

    def _validate_value_only_json_columns(self) -> None:
        """Refuse settings that compare, order or group on a ``json`` or ``array`` entry.

        Neither can be compared on every destination (BigQuery's ``JSON`` and
        ``ARRAY`` have no equality, ordering or clustering), so such an entry
        is a value column only. Keys are checked in ``validate()``, once
        ``primary_key`` may have been inherited.
        """
        value_only = self._value_only_json_columns()
        if not value_only:
            return
        conflicts = []
        for attr in (
            "snapshot_column",
            "arrival_column",
            "order_by",
            "partition_column",
            "cluster_columns",
        ):
            value = getattr(self, attr)
            columns = [value] if isinstance(value, str) else value or []
            conflicts += [(attr, c) for c in columns if c.lower() in value_only]
        for spec in parse_filters(self.filters, context="historize.filters"):
            entry = value_only.get(spec.column.lower())
            if entry is None:
                continue
            # An array is never NULL and has no path to read inside it; a
            # document can be null-checked, or read at a path.
            readable = spec.path or spec.op in ("is_null", "is_not_null")
            if entry.array or not readable:
                conflicts.append(("filters", spec.column))
        if conflicts:
            listed = ", ".join(f"'{col}' ({attr})" for attr, col in conflicts)
            raise ValueError(
                f"historize.json_columns entries with data_type: json or array: "
                f"true hold a JSON document or an array, which can't be compared, "
                f"ordered or clustered on: {listed}. Extract the scalar you need "
                f"as its own entry (a filter can also read a path inside a json "
                f"entry or the source column)."
            )

    def is_nullable_key(self, column: str) -> bool:
        """Whether ``column`` is a key column declared in ``nullable_key_columns``."""
        return column.lower() in {c.lower() for c in self.nullable_key_columns or []}

    @classmethod
    def from_dict(
        cls,
        historize_dict: Optional[Dict[str, Any]],
        top_level_primary_key: Optional[List[str]] = None,
        top_level_nullable_key_columns: Optional[List[str]] = None,
    ) -> "HistorizeConfig":
        """Create HistorizeConfig from a config dictionary.

        Args:
            historize_dict: The `historize:` section from pipeline YAML. May be
                ``None`` when the key is present with an empty/null value
                (an empty ``historize:`` block in YAML parses to ``None``).
            top_level_primary_key: Primary key from top-level config, used as fallback
            top_level_nullable_key_columns: Top-level ``nullable_key_columns``,
                used as fallback the same way

        Returns:
            HistorizeConfig instance

        Raises:
            ValueError: If primary_key is not set and cannot be inherited
        """
        # An empty ``historize:`` block parses to None; treat it as no overrides.
        historize_dict = historize_dict or {}
        # Filter to only known fields to avoid passing unexpected keys
        known_fields = {f.name for f in cls.__dataclass_fields__.values()}
        filtered = {k: v for k, v in historize_dict.items() if k in known_fields}

        config = cls(**filtered)

        # Inherit primary_key from top-level if not set in historize section
        if config.primary_key is None and top_level_primary_key is not None:
            pk = top_level_primary_key
            if isinstance(pk, str):
                pk = [pk]
            config.primary_key = pk

        if (
            config.nullable_key_columns is None
            and top_level_nullable_key_columns is not None
        ):
            nullable = top_level_nullable_key_columns
            if isinstance(nullable, str):
                nullable = [nullable]
            config.nullable_key_columns = nullable
        elif isinstance(config.nullable_key_columns, str):
            config.nullable_key_columns = [config.nullable_key_columns]

        return config

    def validate(self) -> None:
        """Validate the configuration.

        Raises:
            ValueError: If configuration is invalid
        """
        if not self.primary_key:
            raise ValueError(
                "historize requires a primary_key. Set it in the historize section "
                "or as a top-level primary_key in the pipeline config."
            )

        for pk in self.primary_key:
            if not _SQL_IDENT.match(pk):
                raise ValueError(f"primary_key contains invalid SQL identifier: '{pk}'")

        if self.track_columns is not None and len(self.track_columns) == 0:
            raise ValueError(
                "track_columns must be either omitted (track all columns) or a "
                "non-empty list. To track specific columns, list them explicitly."
            )

        self._validate_key_columns()
        self._validate_nullable_key_columns()

        if self.merge_key:
            pk_set = set(self.primary_key or [])
            extras = [c for c in self.merge_key if c not in pk_set]
            if extras:
                raise ValueError(
                    f"merge_key columns {extras!r} must be a subset of "
                    f"primary_key {list(self.primary_key or [])!r}. "
                    "Scoping deletion detection by a non-PK column would let two "
                    "distinct keys collide on the scope group and produce "
                    "inconsistent deletion timing."
                )

    def _validate_nullable_key_columns(self) -> None:
        """``nullable_key_columns`` must name primary_key columns.

        Checked here rather than in ``__post_init__`` because both lists may
        have been inherited from the top-level config.
        """
        if not self.nullable_key_columns:
            return
        pk = {c.lower() for c in self.primary_key or []}
        extras = [c for c in self.nullable_key_columns if c.lower() not in pk]
        if extras:
            raise ValueError(
                f"nullable_key_columns {extras!r} must be a subset of "
                f"primary_key {list(self.primary_key or [])!r}."
            )

    def _validate_key_columns(self) -> None:
        """Refuse key columns the historized table can't identify a version by.

        Checked here rather than in ``__post_init__`` because ``primary_key``
        may still be inherited from the top-level config after construction.
        """
        excluded = {c.lower() for c in self.exclude_columns}
        excluded_keys = [pk for pk in self.primary_key or [] if pk.lower() in excluded]
        if excluded_keys:
            raise ValueError(
                f"historize.exclude_columns cannot name primary_key column(s) "
                f"{excluded_keys}: every version is identified by its key."
            )

        value_only = self._value_only_json_columns()
        value_only_keys = [
            pk for pk in self.primary_key or [] if pk.lower() in value_only
        ]
        if value_only_keys:
            raise ValueError(
                f"primary_key column(s) {value_only_keys} are json_columns entries "
                f"with data_type: json or array: true. A JSON document or an "
                f"array can't be compared, so it can't identify a key; extract "
                f"the scalar you need as its own entry."
            )
