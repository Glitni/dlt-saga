"""SQL generation for historization.

Generates destination-agnostic SQL for both incremental and full-reprocess
historization modes. Uses destination dialect methods for quoting, hashing,
and DDL constructs.

Adapts patterns from:
- temp/scd2_backfill.py (full reprocess with hash-based change detection)
- temp/adf_snapshot_historization.sql (incremental with deletion detection)
"""

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from dlt_saga.destinations.base import MaterializationHints
from dlt_saga.historize.config import HistorizeConfig, JsonColumn
from dlt_saga.utility.filters import (
    ElementSelector,
    JsonPath,
    and_filter,
    filter_where_clause,
)
from dlt_saga.utility.system_columns import HISTORIZE_SYSTEM_COLUMNS, SNAPSHOT_ALIAS

logger = logging.getLogger(__name__)

# Stamp for "present before this batch" in scd1 deletion detection: earlier than
# any real snapshot, never written to the target.
SCD1_BASELINE_SNAPSHOT = "0001-01-01 00:00:00"
SCD1_FINAL_DELETION_RANK = "9999-12-31 23:59:59"

# Most date ranges one insert_only stored-key check is bounded by.
STORED_SCOPE_MAX_RANGES = 50

# The column of a key table whose distinct values each identify one sweep.
KEY_SWEEP_STAMP_COLUMN = "_dlt_ingested_at"
KEY_SWEEP_STAGING_TABLE = "_historize_key_sweep"


@dataclass(frozen=True)
class KeySweepBatch:
    """The sweeps of one ``deletion_keys`` entry that a run applies.

    Attributes:
        key_table_id: Full id of the table holding the sweeps.
        sweeps: Chronologically ordered sweep stamps; non-empty.
        scope_column: Column bounding which stored versions a sweep judges.
        previous_sweep: The newest sweep before ``sweeps``, when there is one.
    """

    key_table_id: str
    sweeps: Tuple[str, ...]
    scope_column: Optional[str] = None
    previous_sweep: Optional[str] = None


def snapshot_range_filter(destination: Any, column: str, snapshots: List[str]) -> str:
    """Render a ``column >= first AND column <= last`` bound for a snapshot batch.

    Every site that scopes work to a discovered batch bounds it by range rather
    than by an inlined list of each value. The two select the same rows:
    discovery reads *all* distinct snapshot values its filter admits between the
    batch's bounds, so a value inside the range but absent from the list is
    absent from the data too. The range is a fixed handful of characters where
    the list grows with the batch — a snapshot column stamped per row (rather
    than per run) accumulates tens of thousands of distinct values in a backlog,
    which pushes the statement past the destination's query-length limit.

    The upper bound also pins the batch against rows landing mid-run: a snapshot
    arriving above ``last`` stays for the next run, matching the explicit
    ``snapshot_upper_bound`` the full-reprocess path takes.

    Args:
        destination: Destination supplying literal escaping.
        column: Already-quoted column reference to bound.
        snapshots: Chronologically ordered snapshot values; must be non-empty.
    """
    if not snapshots:
        raise ValueError(
            "Cannot bound an empty snapshot batch — callers skip the run when "
            "discovery finds no snapshots"
        )
    lower = destination.escape_string_literal(snapshots[0])
    upper = destination.escape_string_literal(snapshots[-1])
    return f"{column} >= TIMESTAMP '{lower}' AND {column} <= TIMESTAMP '{upper}'"


def coalesce_day_ranges(
    days: Sequence[date], window_days: int, max_ranges: int = STORED_SCOPE_MAX_RANGES
) -> List[Tuple[date, date]]:
    """Merge days, each widened by ``window_days``, into half-open date ranges.

    Returns ``[(first_day, day_after_last), ...]``, merged as
    :func:`coalesce_ranges` describes.
    """
    return coalesce_ranges(
        [
            (day - timedelta(days=window_days), day + timedelta(days=window_days + 1))
            for day in set(days)
        ],
        max_ranges,
    )


def coalesce_ranges(
    ranges: Sequence[Tuple[Any, Any]], max_ranges: int = STORED_SCOPE_MAX_RANGES
) -> List[Tuple[Any, Any]]:
    """Merge ``(start, end)`` ranges of dates or datetimes into as few as cover them.

    Returned in order. Ranges that touch or overlap are merged; when more than
    ``max_ranges`` remain, the ones separated by the smallest gaps are merged
    too, so a statement built from them stays bounded however scattered the
    ranges are. Merging only ever widens what is covered.
    """
    merged: List[Tuple[Any, Any]] = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    while len(merged) > max_ranges:
        gaps = [merged[i + 1][0] - merged[i][1] for i in range(len(merged) - 1)]
        i = gaps.index(min(gaps))
        merged[i : i + 2] = [(merged[i][0], merged[i + 1][1])]
    return merged


def null_pk_alias(index: int) -> str:
    """Result alias for the NULL-check flag of primary-key column ``index``.

    Positional and indexed (like the ``_rk_`` correlated-subquery aliases below)
    so no config-supplied identifier has to survive a round-trip through
    result-set metadata, where destinations may normalize case or reject a name
    that is legal as a column but not as an alias.

    One definition on purpose: both the full-refresh probe (:mod:`sql`) and the
    incremental discovery query (:mod:`state`) emit these flags, and readers map
    them back with ``getattr(row, alias, 0)`` — a divergence would silently read
    as "no NULL keys found" rather than failing.
    """
    return f"_null_pk_{index}"


def failed_cast_alias(index: int) -> str:
    """Result alias for flag ``index`` of ``HistorizeSqlBuilder.failed_cast_checks``.

    Positional for the same reason as :func:`null_pk_alias`, which it is
    emitted beside.
    """
    return f"_cast_fail_{index}"


SelectedElements = Mapping[Tuple[str, JsonPath], str]


def _split_at_first_selector(path: JsonPath) -> Optional[Tuple[JsonPath, JsonPath]]:
    """``(path through its first selector, the rest)``; None for a path of keys."""
    for position, segment in enumerate(path):
        if isinstance(segment, ElementSelector):
            return path[: position + 1], path[position + 1 :]
    return None


def selected_elements(
    json_columns: Sequence[JsonColumn],
) -> Dict[Tuple[str, JsonPath], str]:
    """Name a column for each distinct array element the entries select.

    Keyed by source column and path through the first selector, in order of
    first use. Entries reading several fields of one element share its
    column, so the array is searched once per row rather than once per entry.
    """
    elements: Dict[Tuple[str, JsonPath], str] = {}
    for spec in json_columns:
        split = _split_at_first_selector(spec.path)
        if split is not None:
            elements.setdefault((spec.column, split[0]), f"_saga_sel{len(elements)}")
    return elements


def _json_column_source(
    destination: Any, spec: JsonColumn, elements: Optional[SelectedElements]
) -> Tuple[str, JsonPath]:
    """``(SQL holding the JSON, path to read in it)`` for one entry.

    The source column and the whole path, or with ``elements`` the column of
    the element the entry selects and the path inside it.
    """
    split = _split_at_first_selector(spec.path) if elements else None
    if split is None or elements is None:
        return destination.quote_identifier(spec.column), spec.path
    return destination.quote_identifier(elements[(spec.column, split[0])]), split[1]


def json_column_text(
    destination: Any,
    spec: JsonColumn,
    column_type: str,
    elements: Optional[SelectedElements] = None,
) -> str:
    """SQL for the value a ``json_columns`` entry reads, as text.

    What a scalar entry converts (:meth:`Destination.json_extract_text`);
    ``column_type`` is the source column's catalog type, which decides how
    the destination reads it. ``elements`` names the selected-element columns
    available where the expression is used (see :func:`selected_elements`).
    """
    column_sql, path = _json_column_source(destination, spec, elements)
    return _where_condition_holds(
        destination,
        spec,
        destination.json_path_expression(
            column_sql,
            path,
            lambda value_sql, keys: destination.json_extract_text(
                value_sql, keys, column_type
            ),
        ),
    )


def _where_condition_holds(destination: Any, spec: JsonColumn, value_sql: str) -> str:
    """``value_sql`` on the rows the entry's ``when`` admits, NULL on the rest."""
    if not spec.when:
        return value_sql
    condition = destination.render_filter(list(spec.when))
    return f"CASE WHEN {condition} THEN {value_sql} END"


def json_column_expression(
    destination: Any,
    spec: JsonColumn,
    column_type: str,
    elements: Optional[SelectedElements] = None,
) -> str:
    """SQL for one ``json_columns`` entry, in its declared type.

    A ``json`` entry is the value kept as a JSON document; any other entry
    is the value's text converted to the declared type.
    """
    if spec.array:
        return json_column_array(destination, spec, column_type, elements)
    if spec.is_document:
        column_sql, path = _json_column_source(destination, spec, elements)
        return _where_condition_holds(
            destination,
            spec,
            destination.json_path_expression(
                column_sql,
                path,
                lambda value_sql, keys: destination.json_extract_document(
                    value_sql, keys, column_type
                ),
            ),
        )
    return destination.safe_cast(
        json_column_text(destination, spec, column_type, elements), spec.data_type
    )


# What each element of the array an ``array`` entry reads is bound to.
ARRAY_ELEMENT = "_saga_item"


def json_column_array(
    destination: Any,
    spec: JsonColumn,
    column_type: str,
    elements: Optional[SelectedElements] = None,
    as_text: bool = False,
) -> str:
    """SQL for an ``array`` entry of ``json_columns``: its elements, never NULL.

    Each element is read like the value of a single entry of the same
    ``data_type``, and left out when that is NULL. A row with no array to
    read holds an empty one: a destination may store a NULL array as empty,
    and the stored value must hash like the one read. ``as_text`` keeps the
    elements unconverted, for counting those that are present.
    """
    data_type = "text" if as_text else spec.data_type
    if data_type == "json":
        item = destination.json_extract_document(ARRAY_ELEMENT, (), column_type)
    else:
        item = destination.json_extract_text(ARRAY_ELEMENT, (), column_type)
        if data_type != "text":
            item = destination.safe_cast(item, data_type)
    column_sql, path = _json_column_source(destination, spec, elements)
    values = _where_condition_holds(
        destination,
        spec,
        destination.json_path_expression(
            column_sql,
            path,
            lambda value_sql, keys: destination.json_array_values(
                value_sql, keys, ARRAY_ELEMENT, item
            ),
        ),
    )
    empty = destination.empty_array(destination.dlt_type_to_native(data_type))
    return f"COALESCE({values}, {empty})"


def json_column_native_type(destination: Any, spec: JsonColumn) -> str:
    """The destination type of the column a ``json_columns`` entry produces."""
    native_type = destination.dlt_type_to_native(spec.data_type)
    return destination.array_type(native_type) if spec.array else native_type


def build_source_relation(
    destination: Any,
    source_table_id: str,
    json_columns: Sequence[JsonColumn],
    column_types: Optional[Mapping[str, str]] = None,
) -> str:
    """What historize reads the source through: the table, or a derived relation.

    With ``json_columns``, a subquery adding each derived column to the
    table's own. Every source read uses it in place of the table, so derived
    columns are visible to filters, keys, ranking and value columns alike.
    Without, the table id itself — the generated SQL is unchanged.

    ``column_types`` maps each source column name (lower-cased) to its catalog
    type; an entry's expression depends on whether the column it reads is
    JSON-typed or a string, so it is required with ``json_columns``.

    An array element several entries select is picked once, in an inner
    subquery, and the entries read their fields from it; its column is left
    out of the relation's own.

    Unaliased: every supported destination accepts a derived table without
    one, and read sites append their own WHERE.
    """
    if not json_columns:
        return source_table_id
    elements = selected_elements(json_columns)
    derived = ",\n    ".join(
        json_column_expression(
            destination, spec, _column_type(column_types, spec), elements
        )
        + f" AS {destination.quote_identifier(spec.name)}"
        for spec in json_columns
    )
    if not elements:
        return f"(\n  SELECT *,\n    {derived}\n  FROM {source_table_id}\n)"
    selections = ",\n      ".join(
        destination.json_path_expression(
            destination.quote_identifier(column),
            path,
            lambda value_sql, keys: value_sql,
        )
        + f" AS {destination.quote_identifier(name)}"
        for (column, path), name in elements.items()
    )
    star = destination.select_all_except(list(elements.values()))
    return (
        f"(\n  SELECT {star},\n    {derived}\n  FROM (\n    SELECT *,\n"
        f"      {selections}\n    FROM {source_table_id}\n  )\n)"
    )


def _column_type(column_types: Optional[Mapping[str, str]], spec: JsonColumn) -> str:
    """The catalog type of the column ``spec`` reads.

    The runner checks every entry reads a column of the table before the
    relation is built, so a missing type is a programming error, not a
    config error.
    """
    column_type = (column_types or {}).get(spec.column.lower())
    if column_type is None:
        raise RuntimeError(
            f"json_columns.{spec.name}: no catalog type for column "
            f"'{spec.column}'; the source relation needs the source's column "
            f"types"
        )
    return column_type


class HistorizeSqlBuilder:
    """Generates SQL for historizing snapshot data into SCD2 format.

    Supports two modes:
    - Full reprocess: Processes ALL raw data, INSERT into historized table
    - Incremental: Processes only new snapshots since last run, MERGE + INSERT
    """

    def __init__(
        self,
        config: HistorizeConfig,
        destination: Any,
        source_table_id: str,
        target_table_id: str,
        primary_key: List[str],
        source_database: str = "",
        source_schema: str = "",
        source_table: str = "",
        target_table_name: str = "",
        target_schema: str = "",
        filter_sql: Optional[str] = None,
        source_relation: Optional[str] = None,
        source_column_types: Optional[Mapping[str, str]] = None,
        scan_relation: Optional[str] = None,
    ):
        self.config = config
        self.destination = destination
        self.source_table_id = source_table_id
        # What every source read selects from: the table itself, or the derived
        # relation adding json_columns (see build_source_relation), and the
        # source's catalog types the relation was built with. Reads of only
        # the snapshot, key, dedup and filter columns select from
        # scan_relation, which derives no more than those.
        self.source_relation = source_relation or source_table_id
        self.scan_relation = scan_relation or self.source_relation
        self.source_column_types: Dict[str, str] = dict(source_column_types or {})
        self.target_table_id = target_table_id
        self.primary_key = primary_key
        self.source_database = source_database
        self.source_schema = source_schema
        self.source_table = source_table
        self.target_table_name = target_table_name
        self.target_schema = target_schema
        # SCD2 output column names (configurable; validated as SQL identifiers in HistorizeConfig).
        self.valid_from = config.valid_from_column
        self.valid_to = config.valid_to_column
        self.is_deleted = config.is_deleted_column
        # Exclude both the default _dlt_* system columns AND the configured SCD2 names
        # from value-column discovery, so a source that happens to contain a literal
        # valid_from/valid_to/is_deleted column doesn't get propagated into the output.
        self._output_exclude = HISTORIZE_SYSTEM_COLUMNS | {
            config.snapshot_column,
            self.valid_from,
            self.valid_to,
            self.is_deleted,
        }
        # A snapshot column may be a destination pseudo-column: on an
        # ingestion-time partitioned BigQuery table, _PARTITIONTIME is often the
        # only timestamp the source has. Pseudo-columns resolve on a direct scan
        # of their own table but survive neither SELECT * nor a projection, so
        # the generated CTEs carry the value under an alias instead: _snap_src
        # names it where the source itself is read, _snap everywhere downstream.
        # For an ordinary column the two are identical and the SQL is unchanged.
        self._snapshot_is_pseudo = bool(
            destination.is_pseudo_column(config.snapshot_column)
        )
        self._snap_src = self._q(config.snapshot_column)
        self._snap = (
            self._q(SNAPSHOT_ALIAS) if self._snapshot_is_pseudo else self._snap_src
        )

        # Pre-rendered source-side WHERE body shared with the runner; ``None`` when
        # no historize.filters: block is configured.  Spliced at each source-read
        # site via the module-level ``filter_where_clause`` / ``and_filter`` helpers.
        self.filter_sql: Optional[str] = filter_sql or None
        # Value columns the historized table carries but the source no longer
        # has (name → the target's type); see ``set_absent_source_columns``.
        self._absent_source_columns: Dict[str, str] = {}
        # Value columns whose source value is reshaped to the target's nested
        # type on every read (name → SQL); see ``set_reshaped_source_columns``.
        self._reshaped_source_columns: Dict[str, str] = {}

    def set_source_relation(
        self,
        source_relation: str,
        source_column_types: Mapping[str, str],
        scan_relation: Optional[str] = None,
    ) -> None:
        """Bind the relation every source read selects from.

        The runner builds it once the source's catalog types are known, since
        a ``json_columns`` expression depends on the type of the column it
        reads; ``source_column_types`` is kept for the conversion checks.
        ``scan_relation`` is what reads of only the snapshot, key, dedup and
        filter columns select from; the same relation when not given.
        """
        self.source_relation = source_relation
        self.scan_relation = scan_relation or source_relation
        self.source_column_types = dict(source_column_types)

    def set_absent_source_columns(self, columns: Dict[str, str]) -> None:
        """Declare value columns the target holds that the source has dropped.

        Each source read projects them as a typed NULL
        (:meth:`Destination.stored_null`) under the
        column's name, so downstream SQL sees the source with the target's full
        column set: the hash sees the NULL, a key whose value was dropped gets a
        version carrying NULL, and no statement has to special-case drift.
        ``columns`` maps the column name (as listed in the value columns) to the
        type the target stores it as.
        """
        self._absent_source_columns = dict(columns)

    @property
    def absent_source_columns(self) -> Dict[str, str]:
        """The declared absent columns, for a builder reading the same source."""
        return dict(self._absent_source_columns)

    def set_reshaped_source_columns(self, expressions: Dict[str, str]) -> None:
        """Declare value columns read through an expression instead of by name.

        A struct column whose source type differs from the target's only in
        its fields — some added, some removed, or in another order — is read
        as the destination's reshape of it (``Destination.reshape_expression``
        over the quoted column), so every source read, and the hash with it,
        sees the value in the target's shape. ``expressions`` maps the column
        name to that SQL.
        """
        self._reshaped_source_columns = dict(expressions)

    @property
    def reshaped_source_columns(self) -> Dict[str, str]:
        """The declared reshaped columns, for a builder reading the same source."""
        return dict(self._reshaped_source_columns)

    def _source_cols_sql(self, cols: List[str]) -> str:
        """Column list for a read of the source table itself.

        Like ``_qcols``, except that a column the source no longer has is
        projected as a typed NULL (see ``set_absent_source_columns``) and a
        nested column whose shape drifted is projected through its reshape
        (see ``set_reshaped_source_columns``).
        """
        parts = []
        for col in cols:
            null_type = self._absent_source_columns.get(col)
            reshaped = self._reshaped_source_columns.get(col)
            if null_type is not None:
                absent = self.destination.stored_null(null_type)
                parts.append(f"{absent} AS {self._q(col)}")
            elif reshaped is not None:
                parts.append(f"{reshaped} AS {self._q(col)}")
            else:
                parts.append(self._q(col))
        return ", ".join(parts)

    def _get_hash_columns(self, value_columns: List[str]) -> List[str]:
        """Return the subset of value_columns used for change-detection hashing.

        If track_columns is set, only those columns are considered (applied first).
        ignore_columns are then subtracted from the result, as are
        exclude_columns: an excluded column still on an existing target is
        read as NULL (see ``set_absent_source_columns``), and hashing it would
        open one version per key the moment it was excluded.
        """
        unhashed = set(self.config.ignore_columns) | set(self.config.exclude_columns)
        if self.config.track_columns:
            candidate_set = set(self.config.track_columns) - unhashed
            return [c for c in value_columns if c in candidate_set]
        return [c for c in value_columns if c not in unhashed]

    def _snapshot_projection(self) -> str:
        """Snapshot value as projected by a CTE that reads the source directly."""
        if self._snapshot_is_pseudo:
            return f"{self._snap_src} AS {self._snap}"
        return self._snap_src

    def _snapshot_star_projection(self) -> str:
        """Extra projection carrying the snapshot value through a ``SELECT *``.

        ``SELECT *`` doesn't return pseudo-columns, so a source read that relies
        on it has to name the value explicitly. Empty for an ordinary column,
        which ``*`` already carries.
        """
        if self._snapshot_is_pseudo:
            return f",\n    {self._snap_src} AS {self._snap}"
        return ""

    def _q(self, name: str) -> str:
        """Quote a column or table identifier using the destination's quoting style."""
        return self.destination.quote_identifier(name)

    def _qcols(self, cols: List[str]) -> str:
        """Comma-separated, destination-quoted column list."""
        return ", ".join(self._q(c) for c in cols)

    def _pk_cols_sql(self) -> str:
        """Comma-separated primary key column list, destination-quoted."""
        return self._qcols(self.primary_key)

    def _all_columns_sql(self, value_columns: List[str]) -> str:
        """Explicit, name-aligned column list for the historized-target INSERTs:
        primary key + value columns + the SCD2 system columns, destination-quoted.

        Order matches the ``_historize_result`` / ``_historize_incremental`` temp
        tables. Listing columns by name (rather than a positional ``SELECT *``)
        keeps the insert correct when a later run rediscovers value columns in a
        different order than the target table was created with.
        """
        cols = list(self.primary_key) + list(value_columns)
        return (
            f"{self._qcols(cols)}, "
            f"{self._q(self.valid_from)}, {self._q(self.valid_to)}, "
            f"{self._q(self.is_deleted)}"
        )

    def _key_equals(self, pk: str, left_expr: str, right_expr: str) -> str:
        """Equality predicate on one key column: null-safe for a nullable key column.

        Plain ``=`` never matches a NULL, so a NULL-keyed row would never close
        its previous version. A column in ``nullable_key_columns`` is compared
        through the destination's null-safe form, which treats NULL as one more
        key value — the reading ``PARTITION BY`` already gives it.
        """
        if self.config.is_nullable_key(pk):
            return self.destination.null_safe_equals(left_expr, right_expr)
        return f"{left_expr} = {right_expr}"

    def _pk_join(self, left: str, right: str) -> str:
        """JOIN condition for primary keys between two aliases, destination-quoted."""
        return " AND ".join(
            self._key_equals(pk, f"{left}.{self._q(pk)}", f"{right}.{self._q(pk)}")
            for pk in self.primary_key
        )

    @property
    def _merge_key(self) -> List[str]:
        """Merge key columns (empty when not configured)."""
        return list(self.config.merge_key or [])

    def _merge_key_cols_raw_with_comma(self) -> str:
        """Quoted merge_key columns + trailing comma (or ``''``).

        Used in the ``all_snapshots`` projection to keep original column names
        — so that downstream ``snapshot_sequence`` can both reference them in
        ``PARTITION BY`` and alias them on the way out.
        """
        if not self._merge_key:
            return ""
        return self._qcols(self._merge_key) + ", "

    def _merge_key_cols_aliased_with_comma(self) -> str:
        """``<col> AS seq_<col>, ...`` projection prefix for snapshot_sequence, or ``''``.

        Aliasing with a ``seq_`` prefix keeps merge_key columns distinct from the
        same-named columns in downstream JOINs (otherwise unqualified references
        in ``WINDOW`` clauses become ambiguous when ``merge_key ⊆ primary_key``).
        """
        if not self._merge_key:
            return ""
        return (
            ", ".join(f"{self._q(c)} AS {self._q(f'seq_{c}')}" for c in self._merge_key)
            + ", "
        )

    def _merge_key_partition_clause(self) -> str:
        """``PARTITION BY <merge_key>`` clause (uses original column names — used
        inside ``snapshot_sequence`` where the source is ``all_snapshots``)."""
        if not self._merge_key:
            return ""
        return f"PARTITION BY {self._qcols(self._merge_key)} "

    def _merge_key_join_extra(self, ss_alias: str, other_alias: str) -> str:
        """Extra ``AND`` predicates joining ``snapshot_sequence`` (left) to another
        alias on the seq-prefixed merge_key columns."""
        if not self._merge_key:
            return ""
        preds = " AND ".join(
            f"{ss_alias}.{self._q(f'seq_{c}')} = {other_alias}.{self._q(c)}"
            for c in self._merge_key
        )
        return f" AND {preds}"

    def _snapshot_sequence_ctes(self, snapshot_expr: str, from_clause: str) -> str:
        """The ``all_snapshots`` + ``snapshot_sequence`` CTEs, or ``''``.

        They give each snapshot its previous/next snapshot overall, which gap
        detection and deletion detection compare a key's own appearances
        against. Both read a key's absence from a snapshot, so they exist only
        under ``delivery: full`` — with incremental deliveries absence means
        nothing, and the distinct-snapshot scan is skipped.

        Precomputed so downstream CTEs can JOIN instead of using a correlated
        scalar subquery in the same clause as a window function (unsupported
        on Spark/Databricks). When merge_key is set, the window is partitioned
        by it so a missed delivery in one group doesn't introduce a "next
        overall snapshot" for sibling groups.

        Args:
            snapshot_expr: Expression yielding each row's snapshot value.
            from_clause: What to read it from (table or CTE, plus any WHERE).
        """
        if not self.config.is_full_delivery:
            return ""
        return f"""-- All unique snapshot dates (per merge_key group when configured).
all_snapshots AS (
  SELECT DISTINCT {self._merge_key_cols_raw_with_comma()}{snapshot_expr} AS snapshot_date
  FROM {from_clause}
),

-- Previous/next snapshot per distinct snapshot.
snapshot_sequence AS (
  SELECT {self._merge_key_cols_aliased_with_comma()}snapshot_date AS seq_snapshot_date,
    LAG(snapshot_date) OVER ({self._merge_key_partition_clause()}ORDER BY snapshot_date) AS prev_snapshot_date,
    LEAD(snapshot_date) OVER ({self._merge_key_partition_clause()}ORDER BY snapshot_date) AS next_snapshot_date
  FROM all_snapshots
),

"""

    def _gap_detection_sql(self) -> tuple:
        """``(projection, join, condition)`` for gap-driven reappearance, or blanks.

        Under ``delivery: full``, a key whose previous appearance is older than
        the previous snapshot overall was absent in between, so it opens a new
        version on its return even with unchanged values. Under ``delivery:
        incremental`` that absence means nothing and only a value change opens
        a version.
        """
        if not self.config.is_full_delivery:
            return "", "", ""
        q_snapshot = self._snap
        projection = (
            f",\n    LAG({q_snapshot}) OVER (pk_order) AS _prev_snapshot,\n"
            f"    ss.prev_snapshot_date AS _expected_prev_snapshot"
        )
        join = (
            f"\n  LEFT JOIN snapshot_sequence ss ON ss.seq_snapshot_date = "
            f"d.{q_snapshot}{self._merge_key_join_extra('ss', 'd')}"
        )
        condition = "\n     OR _prev_snapshot < _expected_prev_snapshot"
        return projection, join, condition

    def build_rollback_sql(
        self, effective_from_date: str, run_id: str, dataset: str
    ) -> List[str]:
        """SQL statements to roll back SCD2 records >= effective_from_date.

        Returns statements in order:
          [0] CREATE TABLE affected_keys (DDL — execute outside transaction)
          [1] DELETE SCD2 rows with _dlt_valid_from in the window
          [2] UPDATE reopen boundary records whose _dlt_valid_to falls in the window

        The caller wraps [1] and [2] in BEGIN/COMMIT if the destination supports
        transactions. The caller drops the affected-keys table in a finally block.

        Args:
            effective_from_date: ISO timestamp string for the rollback boundary (inclusive).
            run_id: Short unique identifier used in the affected-keys table name.
            dataset: Dataset/schema where the affected-keys table will be created.
        """
        tgt = self.target_table_id
        src = self.scan_relation
        q_snapshot = self._snap_src
        safe_date = self.destination.escape_string_literal(effective_from_date)

        keys_table = self.destination.get_full_table_id(
            dataset, f"_rehistorize_keys_{run_id}"
        )

        # PK membership check against the affected-keys table.
        if len(self.primary_key) == 1:
            # Single column: portable IN (subquery) on every dialect.
            q_pk = self._q(self.primary_key[0])
            keys_select = f"SELECT DISTINCT {q_pk}"
            pk_in_keys = f"{q_pk} IN (SELECT {q_pk} FROM {keys_table})"
        else:
            # Multi-column ``(a, b) IN (subquery)`` is rejected by BigQuery, so
            # use a correlated EXISTS instead. The keys columns are aliased with
            # a ``_rk_`` prefix so the unqualified PK references in the correlated
            # predicate bind to the outer (DELETE/UPDATE target) table — avoiding
            # a target alias, which isn't portable across destination dialects.
            key_aliases = [f"_rk_{i}" for i in range(len(self.primary_key))]
            keys_select = "SELECT DISTINCT " + ", ".join(
                f"{self._q(pk)} AS {self._q(alias)}"
                for pk, alias in zip(self.primary_key, key_aliases)
            )
            correlated = " AND ".join(
                self._key_equals(pk, f"k.{self._q(alias)}", self._q(pk))
                for pk, alias in zip(self.primary_key, key_aliases)
            )
            pk_in_keys = f"EXISTS (SELECT 1 FROM {keys_table} AS k WHERE {correlated})"

        create_keys = f"""
            CREATE TABLE {keys_table} AS
            {keys_select}
            FROM {src}
            WHERE {and_filter(self.filter_sql, f"{q_snapshot} >= TIMESTAMP '{safe_date}'")}
        """

        delete_sql = f"""
            DELETE FROM {tgt}
            WHERE {self.valid_from} >= TIMESTAMP '{safe_date}'
              AND {pk_in_keys}
        """

        update_sql = f"""
            UPDATE {tgt}
            SET {self.valid_to} = NULL
            WHERE {self.valid_from} < TIMESTAMP '{safe_date}'
              AND {self.valid_to} >= TIMESTAMP '{safe_date}'
              AND {pk_in_keys}
        """

        return [create_keys, delete_sql, update_sql]

    def select_value_columns(self, source_columns: List[str]) -> List[str]:
        """Return the source columns carried into the historized target.

        Drops the primary key (emitted separately, ahead of the value columns),
        the framework's system columns and the config's ``exclude_columns``.
        Source order is preserved.

        Takes the column list rather than querying for it: the runner reads the
        source's columns once per run and every consumer filters that one
        result, so a column can't be visible to one check and not another.
        """
        exclude = (
            self._output_exclude
            | set(self.primary_key)
            | set(self.config.exclude_columns)
        )
        return [col for col in source_columns if col not in exclude]

    @property
    def _has_deleted_column(self) -> bool:
        """Whether the target carries the deleted flag (always for scd2)."""
        return self.config.emits_is_deleted

    def build_drop_target_table_sql(self) -> str:
        """DROP TABLE IF EXISTS for the historized target table."""
        return f"DROP TABLE IF EXISTS {self.target_table_id}"

    def build_create_target_table_sql(
        self,
        value_columns: List[str],
        replace: bool = False,
        cluster_columns: Optional[List[str]] = None,
    ) -> str:
        """SQL to create the historized target table.

        Delegates to destination.build_historize_create_table_sql so each
        destination can emit format-specific DDL (Iceberg OPTIONS, USING DELTA, etc.).

        Args:
            value_columns: Non-key source columns carried into the target.
            replace: Emit ``CREATE OR REPLACE`` instead of ``IF NOT EXISTS``.
            cluster_columns: Clustering for the new table, already resolved by
                the runner (explicit config or the layout default); ``None``
                or empty creates an unclustered table.
        """
        all_data_cols = list(self.primary_key) + list(value_columns)
        create_stmt = (
            "CREATE OR REPLACE TABLE" if replace else "CREATE TABLE IF NOT EXISTS"
        )
        src = self.source_relation
        tgt = self.target_table_id
        ts_type = self.destination.type_name("timestamp")
        bool_type = self.destination.type_name("bool")

        # A strategy keeping one row per key has no validity end — only when
        # the row's values took effect, plus a deleted flag when deletions
        # are tracked.
        system_cols = [f"CAST(NULL AS {ts_type}) AS {self.valid_from}"]
        if self.config.has_validity_end:
            system_cols.append(f"CAST(NULL AS {ts_type}) AS {self.valid_to}")
        if self._has_deleted_column:
            system_cols.append(f"CAST(NULL AS {bool_type}) AS {self.is_deleted}")
        select_list = ",\n".join(
            f"    {col}" for col in [self._qcols(all_data_cols), *system_cols]
        )
        select_body = f"SELECT\n{select_list}\nFROM {src}\nWHERE FALSE"

        hints = MaterializationHints(
            partition_column=self.config.partition_column,
            cluster_columns=list(cluster_columns) if cluster_columns else None,
            table_format=self.config.table_format or "native",
            table_name=self.target_table_name,
            schema=self.target_schema,
            source_database=self.source_database,
            source_schema=self.source_schema,
            source_table=self.source_table,
            derived_columns=[
                (spec.name, json_column_native_type(self.destination, spec))
                for spec in self.config.json_column_specs
            ],
            valid_from_column=self.valid_from,
            valid_to_column=self.valid_to if self.config.has_validity_end else None,
            is_deleted_column=self.is_deleted if self._has_deleted_column else None,
        )

        return self.destination.build_historize_create_table_sql(
            create_clause=create_stmt,
            target_table_id=tgt,
            select_body=select_body,
            hints=hints,
        )

    def _source_filter_with_bound(
        self, q_snapshot: str, snapshot_upper_bound: Optional[str]
    ) -> Optional[str]:
        """Combine the historize.filters WHERE body with an optional upper bound.

        Returns a WHERE body (no leading ``WHERE``) that ANDs
        ``snapshot_column <= bound`` onto the configured filter, or just the
        filter when no bound is given.
        """
        if snapshot_upper_bound is None:
            return self.filter_sql
        bound = self.destination.escape_string_literal(snapshot_upper_bound)
        return and_filter(self.filter_sql, f"{q_snapshot} <= TIMESTAMP '{bound}'")

    def snapshot_scope(self, lower: str, upper: str) -> str:
        """WHERE body selecting the source rows between two snapshot values, inclusive."""
        return snapshot_range_filter(self.destination, self._snap_src, [lower, upper])

    def null_pk_probe_aliases(self) -> List[str]:
        """Column aliases returned by :meth:`build_null_pk_probe_sql`, in PK order.

        One per *guarded* key column: a ``nullable_key_columns`` entry is not
        probed, so it has no alias.
        """
        return [null_pk_alias(i) for i in range(len(self.guarded_key_columns))]

    @property
    def guarded_key_columns(self) -> List[str]:
        """The key columns the NULL-key guard checks: all but ``nullable_key_columns``."""
        return [pk for pk in self.primary_key if not self.config.is_nullable_key(pk)]

    def build_null_pk_probe_sql(self, scope_sql: Optional[str] = None) -> Optional[str]:
        """Build a one-row probe for NULL primary-key values across the source.

        ``scope_sql`` (a WHERE body) narrows the probe to the rows a run reads
        when that isn't the whole filtered source.

        SCD2 identity is the primary key, and SQL equality is never true for NULL:
        the change-detection window functions treat ``NULL = NULL`` as one group
        (so a NULL-keyed entity does produce change rows), but the MERGE that
        closes the previous open row, and the deletion-marker joins, never match
        it. Each run therefore adds another permanently-open row for the same
        NULL key. There is no NULL-safe reading of "which entity is this" to fall
        back on, so the run must refuse to start instead.

        Only the full-reprocess and partial-refresh paths need this: they read the
        whole filtered source and have no earlier scan of it to piggyback on. An
        incremental run gets the same answer for free out of
        ``discover_unprocessed_snapshots``.

        Returns ``None`` when there is no key column to check — no primary key,
        or every column of it is in ``nullable_key_columns``. Otherwise a
        ``LIMIT 1`` existence probe reading only the guarded key columns.
        """
        guarded = self.guarded_key_columns
        if not guarded:
            return None
        flags = ", ".join(
            f"CASE WHEN {self._q(pk)} IS NULL THEN 1 ELSE 0 END AS {alias}"
            for pk, alias in zip(guarded, self.null_pk_probe_aliases())
        )
        any_null = " OR ".join(f"{self._q(pk)} IS NULL" for pk in guarded)
        where = and_filter(self.filter_sql, f"({any_null})")
        if scope_sql:
            where = f"{where} AND ({scope_sql})"
        return f"SELECT {flags} FROM {self.scan_relation} WHERE {where} LIMIT 1"

    def failed_cast_checks(self) -> List[Tuple[str, str]]:
        """``(json column name, condition)`` per converted ``json_columns`` entry.

        The condition holds on a row of the source relation where the path held
        a value that didn't convert to the declared type; for an ``array``
        entry, where the column holds fewer elements than the array has. ``text`` and ``json``
        keep the value as it is, so they never fail and get no check; empty
        when nothing is converted, and unless ``detect_failed_casts`` is on,
        since evaluating them reads the JSON columns of every row checked.
        """
        if not self.config.detect_failed_casts:
            return []
        checks = []
        for spec in self.config.json_column_specs:
            if spec.data_type == "text" or spec.is_document:
                continue
            column_type = _column_type(self.source_column_types, spec)
            if spec.array:
                present = json_column_array(
                    self.destination, spec, column_type, as_text=True
                )
                length = self.destination.array_length
                condition = f"({length(present)} > {length(self._q(spec.name))})"
            else:
                extracted = json_column_text(self.destination, spec, column_type)
                condition = (
                    f"({extracted} IS NOT NULL AND {self._q(spec.name)} IS NULL)"
                )
            checks.append((spec.name, condition))
        return checks

    def build_failed_cast_probe_sql(
        self, snapshot_from: Optional[str] = None, scope_sql: Optional[str] = None
    ) -> Optional[str]:
        """One-row aggregate flagging ``json_columns`` whose values didn't convert.

        For the full- and partial-refresh paths, which have no discovery scan
        to fold the check into (an incremental run gets it from
        ``discover_unprocessed_snapshots``). Reads the filtered source, from
        ``snapshot_from`` on when given, so a ``--historize-from`` run probes
        only the window it rewrites; ``scope_sql`` (a WHERE body) narrows it
        to the rows a run reads otherwise. Flags are aliased by position
        (:func:`failed_cast_alias`), in :meth:`failed_cast_checks` order.
        ``None`` when nothing is converted.
        """
        checks = self.failed_cast_checks()
        if not checks:
            return None
        flags = ", ".join(
            f"MAX(CASE WHEN {condition} THEN 1 ELSE 0 END) AS {failed_cast_alias(i)}"
            for i, (_, condition) in enumerate(checks)
        )
        where = self.filter_sql
        if snapshot_from is not None:
            safe_from = self.destination.escape_string_literal(snapshot_from)
            where = and_filter(where, f"{self._snap_src} >= TIMESTAMP '{safe_from}'")
        if scope_sql:
            where = and_filter(where, scope_sql)
        return f"SELECT {flags} FROM {self.source_relation}{filter_where_clause(where)}"

    def build_full_reprocess_sql(
        self, value_columns: List[str], snapshot_upper_bound: Optional[str] = None
    ) -> str:
        """Build SQL for full reprocess mode.

        Processes ALL raw data:
        1. Hash + dedup all snapshots
        2. Detect all changes across full history
        3. Detect all gaps and deletions
        4. INSERT into historized table (table recreated beforehand)

        One statement: the result has a single consumer, so staging it first
        would write and read the whole history a second time. Columns are
        inserted by name, since the target may have been created with its
        value columns in another order.

        Args:
            value_columns: Non-PK columns to carry into the historized table.
            snapshot_upper_bound: When set, every source read is bounded to
                ``snapshot_column <= this value``. The runner resolves the max
                snapshot once and passes it here so the recorded baseline
                exactly matches what was processed — a snapshot arriving after
                the max read isn't silently skipped (it's ``> bound``, picked
                up on the next run).
        """
        pk_cols = self._pk_cols_sql()
        snapshot_col = self.config.snapshot_column
        # Downstream CTEs read the projected value; the source-side filter is
        # applied where the source itself is scanned.
        q_snapshot = self._snap
        source_filter = self._source_filter_with_bound(
            self._snap_src, snapshot_upper_bound
        )
        hash_columns = self._get_hash_columns(value_columns)
        hash_expr = self.destination.hash_expression(hash_columns)
        all_output_cols = list(self.primary_key) + list(value_columns)
        output_cols_from_c = ", ".join(f"c.{self._q(col)}" for col in all_output_cols)
        all_columns_sql = self._all_columns_sql(value_columns)
        src = self.source_relation
        tgt = self.target_table_id

        track_deletions_sql = ""
        deletion_union = ""
        if self.config.track_deletions:
            # source_filter carries any snapshot upper bound, so the deletion
            # read stays in lockstep with the change-detection reads.
            track_deletions_sql = self._disappearance_ctes(
                self._snap_src, f"{src}{filter_where_clause(source_filter)}"
            )
            # Separate deletion marker rows: one row per disappearance,
            # carrying data from the last-seen snapshot.
            # _dlt_valid_to is set to the reappearance date (from changes CTE)
            # or NULL if the key never returns.
            output_cols_from_del = ", ".join(
                f"del_src.{self._q(col)}" for col in all_output_cols
            )
            pk_join_del = self._pk_join("d", "del_src")
            pk_join_del_c = self._pk_join("d", "reappear")
            deletion_union = f"""UNION ALL
SELECT
  {output_cols_from_del},
  d.disappeared_at AS {self.valid_from},
  (SELECT MIN(reappear.{q_snapshot}) FROM changes reappear
   WHERE {pk_join_del_c}
     AND reappear.{q_snapshot} >= d.disappeared_at
  ) AS {self.valid_to},
  TRUE AS {self.is_deleted}
FROM disappearances d
INNER JOIN deduped del_src ON {pk_join_del}
  AND del_src.{q_snapshot} = d.last_seen"""

        gap_projection, gap_join, gap_condition = self._gap_detection_sql()

        return f"""
-- Full Reprocess Historization
-- Transforms all raw snapshot data into SCD2 format

INSERT INTO {tgt} ({all_columns_sql})
WITH
{self._snapshot_sequence_ctes(self._snap_src, f"{src}{filter_where_clause(source_filter)}")}-- Hash value columns for change detection
hashed AS (
  SELECT *,
    {hash_expr} AS _row_hash{self._snapshot_star_projection()}
  FROM {src}{filter_where_clause(source_filter)}
),

-- Deduplicate within each snapshot (one row per PK per snapshot)
deduped AS (
  SELECT * FROM (
    SELECT h.*,
      ROW_NUMBER() OVER (
        PARTITION BY {pk_cols}, {q_snapshot}
        ORDER BY _row_hash
      ) AS _dedup_rn
    FROM hashed h
  )
  WHERE _dedup_rn = 1
),

-- Compare to previous snapshot (+ detect gaps under full delivery)
with_context AS (
  SELECT d.*,
    LAG(_row_hash) OVER (pk_order) AS _prev_hash{gap_projection}
  FROM deduped d{gap_join}
  WINDOW pk_order AS (PARTITION BY {pk_cols} ORDER BY {q_snapshot})
),

-- Keep rows where: first appearance, value changed, OR reappeared after gap
changes AS (
  SELECT * FROM with_context
  WHERE _prev_hash IS NULL
     OR _row_hash != _prev_hash{gap_condition}
),

{track_deletions_sql}

-- Pre-compute next change snapshot per PK
changes_with_next AS (
  SELECT c.*,
    LEAD(c.{q_snapshot}) OVER (
      PARTITION BY {pk_cols} ORDER BY c.{q_snapshot}
    ) AS _next_change_snapshot
  FROM changes c
),

-- Build SCD2 with valid_to (deletion flag always FALSE for change rows)
scd2 AS (
  SELECT
    {output_cols_from_c},
    c.{q_snapshot} AS {self.valid_from},
    {self._build_scd2_columns_sql(pk_cols, snapshot_col)}
  FROM changes_with_next c
),

-- Change rows and deletion markers, under the change rows' column names.
historized AS (
  SELECT * FROM scd2
  {deletion_union}
)
SELECT {all_columns_sql} FROM historized
"""

    def _disappearance_ctes(self, snapshot_expr: str, from_clause: str) -> str:
        """``key_presence`` / ``with_next_presence`` / ``disappearances`` CTEs.

        The one definition of "this key disappeared": a key whose next
        appearance skips the next snapshot of its group (overall, or per
        merge_key) disappeared at that snapshot. ``disappearances`` yields the
        primary key, ``last_seen``, ``disappeared_at`` and ``reappeared_at``
        (NULL when the key doesn't come back). Needs the
        ``snapshot_sequence`` CTE, which only exists under ``delivery: full``.

        Args:
            snapshot_expr: Expression yielding each row's snapshot value.
            from_clause: What to read key appearances from (table or CTE,
                plus any WHERE), already scoped to the rows being processed.
        """
        pk_cols = self._pk_cols_sql()
        return f"""-- Key presence across snapshots, for deletion detection
key_presence AS (
  SELECT DISTINCT {pk_cols}, {snapshot_expr} AS snapshot_date
  FROM {from_clause}
),
with_next_presence AS (
  SELECT kp.*,
    LEAD(snapshot_date) OVER (PARTITION BY {pk_cols} ORDER BY snapshot_date)
      AS next_key_snapshot,
    ss.next_snapshot_date AS next_overall_snapshot
  FROM key_presence kp
  LEFT JOIN snapshot_sequence ss ON ss.seq_snapshot_date = kp.snapshot_date{self._merge_key_join_extra("ss", "kp")}
),
disappearances AS (
  SELECT {pk_cols}, snapshot_date AS last_seen,
    next_overall_snapshot AS disappeared_at, next_key_snapshot AS reappeared_at
  FROM with_next_presence
  WHERE next_overall_snapshot IS NOT NULL
    AND (next_key_snapshot IS NULL OR next_key_snapshot > next_overall_snapshot)
),
"""

    def _build_scd2_columns_sql(self, pk_cols: str, snapshot_col: str) -> str:
        """Build the valid-to and is-deleted expressions.

        Closed rows always have is_deleted=FALSE. Deletions are tracked
        via separate deletion marker rows (added in the outer query).
        """
        q_snapshot = self._snap
        if self.config.track_deletions:
            pk_join_d_c = self._pk_join("d", "c")
            return f"""COALESCE(
      (SELECT MIN(d.disappeared_at) FROM disappearances d
       WHERE {pk_join_d_c}
         AND d.last_seen >= c.{q_snapshot}
         AND d.disappeared_at <= COALESCE(c._next_change_snapshot, TIMESTAMP '9999-12-31')
      ),
      c._next_change_snapshot
    ) AS {self.valid_to},
    FALSE AS {self.is_deleted}"""
        else:
            return f"""c._next_change_snapshot AS {self.valid_to},
    FALSE AS {self.is_deleted}"""

    def build_incremental_sql(
        self,
        value_columns: List[str],
        new_snapshots: List[str],
        last_historized_snapshot: Optional[str] = None,
        rollback_prefix: bool = False,
    ) -> str:
        """Build SQL for incremental historization.

        Processes only new snapshots:
        1. Select new snapshot data + reference snapshot (last historized)
        2. Hash and dedup
        3. Detect changes via LAG() comparison (reference provides baseline)
        4. Detect deletions
        5. MERGE existing active records, INSERT new changes
        6. Select the number of rows written, and of those, deletion markers

        The new records are staged because two statements read them (the MERGE
        and the INSERT). The counts come from the staged rows too, which are
        exactly what was inserted; counting them in the target would read it
        once more per run.

        Args:
            rollback_prefix: When True, prepend a re-entrancy rollback (DELETE +
                reopen scoped to the batch's snapshot boundary) so a crashed-then-
                retried run converges to a single clean run rather than duplicating
                history. Only the in-place incremental path passes True; the
                partial-refresh staging path leaves it False because it already
                rolls back via ``build_rollback_sql`` against a clone (adding the
                prefix there would run an unscoped rollback over unaffected keys).
        """
        pk_cols = self._pk_cols_sql()
        # source_rows projects the snapshot value once; everything downstream
        # (including the target-derived baseline union) reads that projection.
        q_snapshot = self._snap
        hash_columns = self._get_hash_columns(value_columns)
        hash_expr = self.destination.hash_expression(hash_columns)
        all_output_cols = list(self.primary_key) + list(value_columns)
        output_cols_from_c = ", ".join(f"c.{self._q(col)}" for col in all_output_cols)
        src = self.source_relation
        tgt = self.target_table_id

        # New-snapshot rows are read from the source; the change-detection
        # baseline (the "reference" snapshot) is drawn from the historized
        # target's currently-open rows rather than from the source. This is what
        # makes replace-mode sources correct: a `replace` staging table only ever
        # holds the latest snapshot, so the reference snapshot is absent from it
        # and every key would otherwise appear new (re-versioning unchanged rows
        # on every run). For append sources the target's open rows carry the same
        # values as the reference snapshot, so the result is unchanged. Values are
        # cast to TIMESTAMP (not the column) to preserve source-side pruning.
        new_snapshot_filter = snapshot_range_filter(
            self.destination, self._snap_src, new_snapshots
        )
        if last_historized_snapshot:
            reference_filter = (
                f"AND c.{q_snapshot} != TIMESTAMP '{last_historized_snapshot}'"
            )
            baseline_union = (
                "\n  UNION ALL\n"
                f"  SELECT {self._qcols(all_output_cols)}, "
                f"TIMESTAMP '{last_historized_snapshot}' AS {q_snapshot}\n"
                f"  FROM {tgt}\n"
                f"  WHERE {self.valid_to} IS NULL AND NOT {self.is_deleted}"
            )
        else:
            reference_filter = ""
            baseline_union = ""

        track_deletions_sql = ""
        deletion_union = ""
        if self.config.track_deletions:
            # source_rows = new snapshots + the target-derived baseline, so a
            # key present in the baseline but missing from the new snapshots
            # is detected; it is already filtered and scoped.
            track_deletions_sql = self._disappearance_ctes(q_snapshot, "source_rows")
            deletion_union = f"""UNION ALL
  SELECT
    {", ".join(f"del_src.{self._q(col)}" for col in (list(self.primary_key) + list(value_columns)))},
    del.disappeared_at AS {self.valid_from},
    TRUE AS {self.is_deleted}
  FROM disappearances del
  INNER JOIN deduped del_src ON {self._pk_join("del", "del_src")}
    AND del_src.{q_snapshot} = del.last_seen"""

        output_cols_bare = self._qcols(all_output_cols)
        all_columns_sql = self._all_columns_sql(value_columns)
        pk_join_t_n = self._pk_join("t", "n")

        # Re-entrancy rollback prefix. The incremental write (CREATE TEMP TABLE →
        # MERGE → INSERT) and the subsequent log write are not one atomic unit, so a
        # crash in between (or mid-script — BigQuery scripts aren't atomic across
        # statements) leaves the watermark un-advanced; the next run re-discovers the
        # same snapshots and re-runs this SQL in place, duplicating every inserted row
        # (the MERGE's `n.valid_from > t.valid_from` is equal, not greater, for the
        # already-inserted rows, so it won't re-close them). Undoing anything a prior
        # attempt at this exact batch wrote makes the whole operation idempotent.
        #
        # The batch's snapshot boundary alone scopes this correctly, with no
        # affected-keys table (unlike build_rollback_sql). In the normal case new
        # snapshots are strictly after the last historized snapshot, which bounds
        # every legit target valid_from/valid_to, so nothing legitimate is >=
        # min_new and both statements are no-ops on a clean run. A late-arrival
        # replay deliberately starts the batch at or below the watermark: there
        # the same two statements act as the rewind — rows from the replayed
        # window are deleted and pre-boundary rows reopened, leaving the target's
        # open rows exactly at the pre-boundary state the replay rebuilds from.
        # The DELETE and UPDATE target disjoint row sets, so they're
        # order-independent and each is itself re-entrant.
        rollback_prefix_sql = ""
        if rollback_prefix:
            min_new = self.destination.escape_string_literal(new_snapshots[0])
            rollback_prefix_sql = f"""-- Re-entrancy rollback: undo a prior crashed attempt at this snapshot batch.
DELETE FROM {tgt}
WHERE {self.valid_from} >= TIMESTAMP '{min_new}';

UPDATE {tgt}
SET {self.valid_to} = NULL
WHERE {self.valid_to} >= TIMESTAMP '{min_new}';

"""

        gap_projection, gap_join, gap_condition = self._gap_detection_sql()

        return f"""
-- Incremental Historization
-- Processes new snapshots and merges into historized table

{rollback_prefix_sql}CREATE OR REPLACE TEMP TABLE _historize_incremental AS
WITH
-- New-snapshot rows from the source unioned with the change-detection baseline
-- (the reference snapshot) taken from the historized target's open rows. The
-- baseline is projected to the same columns and stamped at the reference
-- snapshot value, so downstream CTEs treat it as just another snapshot. Reading
-- the baseline from the target (not the source) is what keeps replace-mode
-- sources from re-versioning every unchanged row.
source_rows AS (
  SELECT {self._source_cols_sql(all_output_cols)}, {self._snapshot_projection()}
  FROM {src}
  WHERE {and_filter(self.filter_sql, new_snapshot_filter)}{baseline_union}
),

{self._snapshot_sequence_ctes(q_snapshot, "source_rows")}-- Hash value columns
hashed AS (
  SELECT *,
    {hash_expr} AS _row_hash
  FROM source_rows
),

-- Dedup within each snapshot
deduped AS (
  SELECT * FROM (
    SELECT h.*,
      ROW_NUMBER() OVER (
        PARTITION BY {pk_cols}, {q_snapshot}
        ORDER BY _row_hash
      ) AS _dedup_rn
    FROM hashed h
  )
  WHERE _dedup_rn = 1
),

-- Compare to previous via LAG (+ detect gaps under full delivery)
with_context AS (
  SELECT d.*,
    LAG(_row_hash) OVER (pk_order) AS _prev_hash{gap_projection}
  FROM deduped d{gap_join}
  WINDOW pk_order AS (PARTITION BY {pk_cols} ORDER BY {q_snapshot})
),

-- Keep changed/new rows, exclude reference snapshot from output
changes AS (
  SELECT * FROM with_context c
  WHERE (_prev_hash IS NULL
     OR _row_hash != _prev_hash{gap_condition})
    {reference_filter}
),

{track_deletions_sql}

-- Collect new change rows + deletion markers (without valid_to yet)
new_records_raw AS (
  SELECT
    {output_cols_from_c},
    c.{q_snapshot} AS {self.valid_from},
    FALSE AS {self.is_deleted}
  FROM changes c
  {deletion_union}
),

-- Sequence within the batch: LEAD computes valid_to from the next row
-- per PK. Handles multi-snapshot batches where a key can disappear
-- and reappear, or change multiple times.
new_records AS (
  SELECT
    {output_cols_bare},
    {self.valid_from},
    LEAD({self.valid_from}) OVER (
      PARTITION BY {pk_cols} ORDER BY {self.valid_from}
    ) AS {self.valid_to},
    {self.is_deleted}
  FROM new_records_raw
)
SELECT * FROM new_records;

-- Merge: close existing open records using the earliest new event per PK.
-- MIN ensures at most one USING row per PK, avoiding duplicate-match errors
-- when a batch contains both a deletion and a reappearance for the same key.
MERGE INTO {tgt} t
USING (
  SELECT {pk_cols}, MIN({self.valid_from}) AS {self.valid_from}
  FROM _historize_incremental
  GROUP BY {pk_cols}
) n
ON {pk_join_t_n} AND t.{self.valid_to} IS NULL
  AND n.{self.valid_from} > t.{self.valid_from}
WHEN MATCHED THEN
  UPDATE SET {self.valid_to} = n.{self.valid_from};

-- Insert all new records (changes + deletion markers). Explicit column list so
-- the insert aligns by name against a target created in an earlier run.
INSERT INTO {tgt} ({all_columns_sql})
SELECT {all_columns_sql} FROM _historize_incremental;

-- What the run wrote, counted from the staged rows rather than the target.
SELECT
  SUM(CASE WHEN {self.is_deleted} THEN 0 ELSE 1 END) AS new_or_changed_rows,
  SUM(CASE WHEN {self.is_deleted} THEN 1 ELSE 0 END) AS deleted_rows
FROM _historize_incremental;

"""

    def insert_only_source_filter(
        self,
        snapshots: Optional[List[str]] = None,
        scope_sql: Optional[str] = None,
    ) -> str:
        """WHERE body selecting the source rows of one insert_only batch.

        A batch is a snapshot range, or the rows ``scope_sql`` names (late
        rows, which aren't a whole snapshot range); the configured filter is
        applied to either.
        """
        scope = scope_sql or snapshot_range_filter(
            self.destination, self._snap_src, list(snapshots or [])
        )
        return and_filter(self.filter_sql, scope)

    def build_batch_days_sql(self, source_filter: str) -> str:
        """SQL listing the distinct days of the dedup window column in a batch.

        One row per day (NULL when the column is NULL), as text. What the
        stored-key check of a windowed insert_only batch is bounded by.
        """
        day = f"CAST({self._q(self.config.dedup_column)} AS DATE)"
        return (
            f"SELECT DISTINCT {self.destination.cast_to_string(day)} AS batch_day "
            f"FROM {self.scan_relation} WHERE {source_filter}"
        )

    def build_stored_scope_sql(
        self, batch_days: Sequence[Optional[str]], column_type: str
    ) -> Optional[str]:
        """Predicate limiting the stored-key check to where a batch's keys can be.

        ``batch_days`` are the days of the dedup window column
        (``HistorizeConfig.dedup_column``) the batch holds (see
        :meth:`build_batch_days_sql`); the predicate covers them widened by
        ``dedup_window_days``, as constant ranges on the column of target
        alias ``t`` so the destination can prune by them. A NULL day adds the
        stored rows where the column is NULL. ``column_type`` is the column's
        catalog type, which decides the literal the ranges are written in
        (``Destination.temporal_literal_keyword``). ``None`` when the batch
        holds no rows.

        Raises:
            ValueError: the column is neither a date nor a timestamp.
        """
        column = f"t.{self._q(self.config.dedup_column)}"
        literal = self.stored_scope_literal_keyword(column_type)
        days = [date.fromisoformat(d[:10]) for d in batch_days if d is not None]
        parts = [
            f"({column} >= {literal} '{start.isoformat()}' "
            f"AND {column} < {literal} '{end.isoformat()}')"
            for start, end in coalesce_day_ranges(
                days, self.config.dedup_window_days or 0
            )
        ]
        if any(d is None for d in batch_days):
            parts.append(f"{column} IS NULL")
        return " OR ".join(parts) or None

    def build_batch_spans_sql(self, source_filter: str) -> str:
        """SQL giving the spans of dedup window column values a batch holds.

        One row per hour of the column: its lowest and highest value, widened
        by ``dedup_window_hours`` and as text (both NULL where the column is
        NULL). Per hour, so a batch holding a few rows far from the rest
        doesn't cover the stretch between them. The widening is done here, on
        the column's own type, so an hour is an elapsed hour on a zone-aware
        column.
        """
        col = self._q(self.config.dedup_column)
        hours = int(self.config.dedup_window_hours or 0)
        start = self.destination.cast_to_string(f"MIN({col}) - INTERVAL {hours} HOUR")
        end = self.destination.cast_to_string(f"MAX({col}) + INTERVAL {hours} HOUR")
        return (
            f"SELECT {start} AS span_start, {end} AS span_end "
            f"FROM {self.scan_relation} WHERE {source_filter} "
            f"GROUP BY CAST({col} AS DATE), EXTRACT(HOUR FROM {col})"
        )

    def build_stored_span_scope_sql(
        self,
        batch_spans: Sequence[Tuple[Optional[str], Optional[str]]],
        column_type: str,
    ) -> Optional[str]:
        """Predicate limiting the stored-key check to a batch's widened value spans.

        The ``dedup_window_hours`` counterpart of :meth:`build_stored_scope_sql`:
        ``batch_spans`` are the ``(span_start, span_end)`` rows of
        :meth:`build_batch_spans_sql`, written as inclusive constant ranges on
        the column of target alias ``t``. A NULL span adds the stored rows
        where the column is NULL. ``None`` when the batch holds no rows.

        Raises:
            ValueError: the column is not a timestamp, or a span isn't a
                timestamp the destination rendered as ISO text.
        """
        column = f"t.{self._q(self.config.dedup_column)}"
        literal = self.stored_scope_literal_keyword(column_type)
        spans = [
            (datetime.fromisoformat(start), datetime.fromisoformat(end))
            for start, end in batch_spans
            if start is not None and end is not None
        ]
        parts = [
            f"({column} >= {literal} '{start.isoformat(sep=' ')}' "
            f"AND {column} <= {literal} '{end.isoformat(sep=' ')}')"
            for start, end in coalesce_ranges(spans)
        ]
        if any(start is None for start, _ in batch_spans):
            parts.append(f"{column} IS NULL")
        return " OR ".join(parts) or None

    def stored_scope_literal_keyword(self, column_type: str) -> str:
        """The literal keyword a bound on the dedup window column is written with.

        Raises:
            ValueError: the column's type can't carry the configured window.
        """
        key = self.config.dedup_window_key
        hourly = self.config.dedup_window_hours is not None
        keyword = self.destination.temporal_literal_keyword(column_type or "")
        if keyword and not (hourly and keyword == "DATE"):
            return keyword
        needed = "timestamp" if hourly else "date or timestamp"
        alternative = (
            "use dedup_window_days for a date column"
            if hourly
            else f"remove {key} to check the whole table"
        )
        raise ValueError(
            f"historize.{key} needs a {needed} column to bound on, but "
            f"'{self.config.dedup_column}' is "
            f"{column_type or 'of unknown type'}. Use such a column, or "
            f"{alternative}."
        )

    def build_insert_only_sql(
        self,
        value_columns: List[str],
        source_filter: str,
        stored_scope_sql: Optional[str] = None,
    ) -> str:
        """Build SQL inserting each new key once (``strategy: insert_only``).

        One row per key in the batch is kept: the one from the earliest
        snapshot, then by value hash so the choice doesn't depend on scan
        order. It is inserted unless the key is already stored; a stored row
        always wins and is never read beyond its key columns. Because of
        that, a batch run twice inserts nothing the second time, and
        splitting the source into batches doesn't change which row a key
        gets.

        One statement, so the batch's rows are read once: the runner takes
        the number written from the statement's own result
        (``Destination.execute_dml``) rather than staging the rows to count
        them, which would bill the batch a second time.

        Args:
            value_columns: Non-PK columns carried into the target.
            source_filter: WHERE body selecting the batch's source rows (see
                :meth:`insert_only_source_filter`).
            stored_scope_sql: Predicate over target alias ``t`` limiting which
                stored rows the key check reads; ``None`` checks every row.
        """
        pk_cols = self._pk_cols_sql()
        data_cols = list(self.primary_key) + list(value_columns)
        all_cols_sql = self._qcols(data_cols + [self.valid_from])
        q_vf = self._q(self.valid_from)
        hash_expr = self.destination.hash_expression(list(value_columns))
        stored_scope = f"\n      AND ({stored_scope_sql})" if stored_scope_sql else ""

        return f"""
-- Insert-only Historization
-- Inserts each key not yet stored, as first delivered

INSERT INTO {self.target_table_id} ({all_cols_sql})
WITH
-- Source rows in scope; the snapshot value becomes the row's valid_from.
batch AS (
  SELECT {self._source_cols_sql(data_cols)}, {self._snap_src} AS {q_vf}
  FROM {self.source_relation}
  WHERE {source_filter}
),

hashed AS (
  SELECT b.*, {hash_expr} AS _saga_hash
  FROM batch b
),

-- A key delivered more than once in the batch: the earliest delivery is kept.
ranked AS (
  SELECT h.*,
    ROW_NUMBER() OVER (
      PARTITION BY {pk_cols} ORDER BY {q_vf}, _saga_hash
    ) AS _saga_rn
  FROM hashed h
)
SELECT {all_cols_sql}
FROM ranked r
WHERE _saga_rn = 1
  AND NOT EXISTS (
    SELECT 1 FROM {self.target_table_id} t
    WHERE {self._pk_join("t", "r")}{stored_scope}
  )
"""

    def build_delete_from_sql(self, boundary: str) -> str:
        """SQL deleting stored rows first delivered at or after ``boundary``.

        What a partial refresh of an insert_only table removes before
        re-inserting the window from the source.
        """
        safe = self.destination.escape_string_literal(boundary)
        return (
            f"DELETE FROM {self.target_table_id} "
            f"WHERE {self._q(self.valid_from)} >= TIMESTAMP '{safe}'"
        )

    def _scd1_rank_sql(self, descending: bool, snapshot_ref: str) -> str:
        """``ORDER BY`` terms ranking a key's versions (scd1).

        ``descending`` lists the highest-ranked version first; ascending is its
        exact reverse, so the winner is the last row of an ascending window.
        ``snapshot_column`` isn't carried into the target under its own name —
        it becomes ``valid_from`` — so it is ranked through ``snapshot_ref``:
        ``valid_from``, or with deletions a rank column that lets a deletion
        lasting to the end of the batch outrank the stored row. After
        ``order_by``, a source
        row outranks the stored one on an exact tie, and the value hash makes
        the order total.
        """
        snapshot = self.config.snapshot_column.lower()
        refs = [
            snapshot_ref if col.lower() == snapshot else self._q(col)
            for col in self.config.effective_order_by
        ]
        nulls, direction = (
            ("NULLS LAST", "DESC") if descending else ("NULLS FIRST", "ASC")
        )
        terms = [f"{ref} {direction} {nulls}" for ref in refs]
        terms += [f"_saga_from_batch {direction}", f"_saga_hash {direction}"]
        return ", ".join(terms)

    def _scd1_deletion_ctes(self, data_cols: List[str], has_stored: bool) -> str:
        """CTEs turning a key's absence from a snapshot into a deletion candidate.

        Only for scd1 with ``track_deletions`` (which requires ``delivery:
        full``). A key's appearances are the batch rows plus, when the target
        has rows, every stored key that isn't deleted — stamped at a sentinel
        before any real snapshot, meaning "present before this batch". A key
        whose next appearance skips the next snapshot of its group (per
        merge_key) disappeared at that snapshot: the candidate carries the
        values it was last seen with, flagged deleted. Ranking then decides
        between it and any later appearance, exactly as between versions.

        A disappearance the key doesn't come back from within the batch ranks
        above everything else: absent through the batch's last snapshot, the
        key is deleted there. Ranked at its own snapshot instead, it would lose
        to a stored row dated later — which a partial refresh or late-arrival
        replay over a window the key has left can hold.

        With stored rows, ``touched_keys`` limits the stored side of the
        ranking to keys a winner can come from: every other stored key keeps
        its row unchanged, so ranking it would only cost.
        """
        q_vf = self._q(self.valid_from)
        q_del = self._q(self.is_deleted)
        pk_cols = self._pk_cols_sql()
        touched_keys = f"""

-- Keys a winner can come from: those in the batch, and those that disappeared.
touched_keys AS (
  SELECT DISTINCT {pk_cols} FROM (
    SELECT {pk_cols} FROM batch
    UNION ALL
    SELECT {pk_cols} FROM disappearances
  ) AS k
),"""
        baseline = ""
        if has_stored:
            baseline = f"""
  UNION ALL
  SELECT {self._qcols(data_cols)}, TIMESTAMP '{SCD1_BASELINE_SNAPSHOT}'
  FROM stored
  WHERE NOT {q_del}"""
        seen_cols = ", ".join(f"s.{self._q(c)}" for c in data_cols)
        return f"""-- Every appearance of a key, with the values it had (stored keys: before the batch).
seen_rows AS (
  SELECT {self._qcols(data_cols)}, {q_vf} AS _saga_seen_at
  FROM batch{baseline}
),

{self._snapshot_sequence_ctes("_saga_seen_at", "seen_rows")}{self._disappearance_ctes("_saga_seen_at", "seen_rows")}
-- A deletion is a version: the last-seen values, flagged, from the disappearance on.
-- One lasting to the end of the batch is the key's state there, so it outranks
-- every other version, including a stored one dated after the disappearance.
deletion_rows AS (
  SELECT {seen_cols}, d.disappeared_at AS {q_vf}, TRUE AS {q_del},
    1 AS _saga_from_batch,
    CASE WHEN d.reappeared_at IS NULL THEN TIMESTAMP '{SCD1_FINAL_DELETION_RANK}'
      ELSE d.disappeared_at END AS _saga_rank_at
  FROM disappearances d
  INNER JOIN seen_rows s ON {self._pk_join("d", "s")}
    AND s._saga_seen_at = d.last_seen
),{touched_keys if has_stored else ""}

"""

    @property
    def scd1_reports_own_counts(self) -> bool:
        """Whether :meth:`build_scd1_sql` returns a script ending in a counts row.

        Otherwise it is a single DML statement whose affected-row count is the
        number of versions written.
        """
        return bool(self.config.track_deletions)

    def build_scd1_sql(
        self,
        value_columns: List[str],
        snapshots: Optional[List[str]] = None,
        snapshot_upper_bound: Optional[str] = None,
        target_is_empty: bool = False,
    ) -> str:
        """Build SQL that keeps the latest version per key (``strategy: scd1``).

        Candidate versions are the source rows in scope plus the stored row of
        every key they touch, ranked per key by ``order_by``. Ranking against
        the stored row instead of overwriting it makes the outcome independent
        of the order batches arrive in: a version ranked below the stored one
        loses, however late it lands. On an exact tie the source row wins, so
        re-processing a corrected source row takes effect.

        The winner's ``valid_from`` is where its values took effect: the
        earliest version in the unbroken stretch of identical values that ends
        at the winner. When that stretch includes the stored row, the stored
        row already says so and nothing is written — an unchanged key is
        never rewritten, however often the source re-delivers it.

        With ``track_deletions``, a key's disappearance is one more candidate
        version (see :meth:`_scd1_deletion_ctes`), flagged ``is_deleted`` and
        carrying its last-seen values; the deleted flag counts as part of the
        values for change detection. Every stored key that isn't deleted then
        counts as present before the batch, since a key missing from the batch
        is exactly what a deletion looks like; only keys in the batch or
        disappearing from it are ranked.

        Serves every mode: a full reprocess runs it against the freshly
        recreated target (``target_is_empty``: no stored rows to rank against,
        plain INSERT); incremental runs and partial refreshes run it against
        the existing target with a snapshot range. Nothing is written outside
        the final statement that applies the winners, so a crashed-then-retried
        run converges without the rollback scd2 needs.

        Without ``track_deletions`` it is one INSERT or MERGE reading the
        winners inline, and the runner takes the number written from the
        statement's own result (``Destination.execute_dml``). With it, a run
        reports two numbers (versions written, and how many of them are
        deletions), which one statement's affected-row count can't tell apart:
        the winners are staged, applied, and counted from the staged rows by a
        final SELECT (see :attr:`scd1_reports_own_counts`).

        Args:
            value_columns: Non-PK columns carried into the target.
            snapshots: Chronologically ordered batch to process; bounds the
                source read by range. ``None`` reads the whole source.
            snapshot_upper_bound: Upper bound for a whole-source read, so the
                recorded baseline matches what was processed.
            target_is_empty: The target holds no rows (full reprocess).
        """
        # ``deletions``: a key's absence from a snapshot is read as a deletion.
        # ``flagged``: the target carries the deleted flag, which key sweeps
        # also set (see build_key_sweep_sql) without reading absence here.
        deletions = bool(self.config.track_deletions)
        flagged = self._has_deleted_column
        pk_cols = self._pk_cols_sql()
        data_cols = list(self.primary_key) + list(value_columns)
        system_cols = [self.valid_from] + ([self.is_deleted] if flagged else [])
        all_cols = data_cols + system_cols
        all_cols_sql = self._qcols(all_cols)
        q_vf = self._q(self.valid_from)
        q_del = self._q(self.is_deleted)
        src = self.source_relation
        tgt = self.target_table_id

        if snapshots is not None:
            source_filter: Optional[str] = and_filter(
                self.filter_sql,
                snapshot_range_filter(self.destination, self._snap_src, snapshots),
            )
        else:
            source_filter = self._source_filter_with_bound(
                self._snap_src, snapshot_upper_bound
            )

        batch_deleted = f", FALSE AS {q_del}" if flagged else ""
        # With deletions every candidate carries the snapshot it ranks at
        # (see _scd1_deletion_ctes); otherwise that is valid_from itself.
        rank_at = f", {self._snap_src} AS _saga_rank_at" if deletions else ""
        snapshot_ref = "_saga_rank_at" if deletions else q_vf
        deletion_union = (
            "\n  UNION ALL\n  SELECT * FROM deletion_rows" if deletions else ""
        )

        # What the winners are applied from: the staged result when the script
        # also counts it, else the query itself.
        insert_head = f"INSERT INTO {tgt} ({all_cols_sql})"
        if target_is_empty:
            stored_ctes = ""
            stored_union = ""
            merge_head = merge_tail = ""
        else:
            target_cols = ", ".join(f"t.{self._q(c)}" for c in all_cols)
            if deletions:
                stored_ctes = f"""-- Every stored row: a stored key missing from the batch may have been deleted.
stored AS (
  SELECT {target_cols}, 0 AS _saga_from_batch, t.{q_vf} AS _saga_rank_at
  FROM {tgt} t
),

"""
                stored_union = f"""
  UNION ALL
  SELECT st.* FROM stored st
  INNER JOIN touched_keys k ON {self._pk_join("st", "k")}"""
            else:
                stored_ctes = f"""batch_keys AS (
  SELECT DISTINCT {pk_cols} FROM batch
),

-- The stored version of every key in the batch competes with the batch's own.
stored AS (
  SELECT {target_cols}, 0 AS _saga_from_batch
  FROM {tgt} t
  INNER JOIN batch_keys k ON {self._pk_join("t", "k")}
),

"""
                stored_union = "\n  UNION ALL\n  SELECT * FROM stored"
            update_set = ",\n    ".join(
                f"{self._q(c)} = n.{self._q(c)}"
                for c in list(value_columns) + system_cols
            )
            insert_values = ", ".join(f"n.{self._q(c)}" for c in all_cols)
            merge_head = f"MERGE INTO {tgt} t\nUSING "
            merge_tail = f""" n
ON {self._pk_join("t", "n")}
WHEN MATCHED THEN
  UPDATE SET
    {update_set}
WHEN NOT MATCHED THEN
  INSERT ({all_cols_sql})
  VALUES ({insert_values})"""

        deletion_ctes = (
            self._scd1_deletion_ctes(data_cols, has_stored=not target_is_empty)
            if deletions
            else ""
        )
        output_deleted = f", {q_del}" if flagged else ""
        counts = (
            f"SUM(CASE WHEN {q_del} THEN 0 ELSE 1 END) AS new_or_changed_rows,\n"
            f"  SUM(CASE WHEN {q_del} THEN 1 ELSE 0 END) AS deleted_rows"
            if deletions
            else "COUNT(*) AS new_or_changed_rows"
        )
        # The deleted flag is part of a version's values: deleting a key, or
        # bringing it back unchanged, is a change.
        hash_expr = self.destination.hash_expression(
            list(value_columns) + ([self.is_deleted] if flagged else [])
        )
        rank_asc = self._scd1_rank_sql(descending=False, snapshot_ref=snapshot_ref)
        rank_desc = self._scd1_rank_sql(descending=True, snapshot_ref=snapshot_ref)

        winners_sql = f"""WITH
-- Source rows in scope; the snapshot value becomes the version's valid_from.
batch AS (
  SELECT {self._source_cols_sql(data_cols)}, {self._snap_src} AS {q_vf}{batch_deleted},
    1 AS _saga_from_batch{rank_at}
  FROM {src}{filter_where_clause(source_filter)}
),

{stored_ctes}{deletion_ctes}candidates AS (
  SELECT * FROM batch{deletion_union}{stored_union}
),

hashed AS (
  SELECT c.*, {hash_expr} AS _saga_hash
  FROM candidates c
),

-- A key's rows within one snapshot: only the top-ranked can win, and the others
-- would split its stretch of identical values from the stored row's.
snapshot_best AS (
  SELECT h.*,
    ROW_NUMBER() OVER (
      PARTITION BY {pk_cols}, {q_vf}, _saga_from_batch
      ORDER BY {rank_desc}
    ) AS _saga_snapshot_rn
  FROM hashed h
),

-- Rank each key's versions; flag where the values differ from the next-lower one.
sequenced AS (
  SELECT b.*,
    ROW_NUMBER() OVER (
      PARTITION BY {pk_cols} ORDER BY {rank_desc}
    ) AS _saga_rn,
    CASE WHEN _saga_hash = LAG(_saga_hash) OVER (
      PARTITION BY {pk_cols} ORDER BY {rank_asc}
    ) THEN 0 ELSE 1 END AS _saga_changed
  FROM snapshot_best b
  WHERE _saga_snapshot_rn = 1
),

-- Number the stretches of identical values, in rank order.
stretched AS (
  SELECT s.*,
    SUM(_saga_changed) OVER (
      PARTITION BY {pk_cols} ORDER BY {rank_asc}
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS _saga_stretch
  FROM sequenced s
),

-- Where each stretch began, and whether the stored row is part of it.
with_since AS (
  SELECT st.*,
    MIN({q_vf}) OVER (PARTITION BY {pk_cols}, _saga_stretch) AS _saga_since,
    MIN(_saga_from_batch) OVER (PARTITION BY {pk_cols}, _saga_stretch)
      AS _saga_stretch_from_batch
  FROM stretched st
)
-- The winner, unless the stored row already holds its values.
SELECT {self._qcols(data_cols)}, _saga_since AS {q_vf}{output_deleted}
FROM with_since
WHERE _saga_rn = 1 AND _saga_stretch_from_batch = 1"""

        header = "-- SCD1 Historization\n-- Keeps the latest version per key\n"
        if not self.scd1_reports_own_counts:
            if target_is_empty:
                return f"\n{header}\n{insert_head}\n{winners_sql}\n"
            return f"\n{header}\n{merge_head}(\n{winners_sql}\n){merge_tail}\n"

        staged = "_historize_scd1"
        apply_sql = (
            f"{insert_head}\nSELECT {all_cols_sql} FROM {staged}"
            if target_is_empty
            else f"{merge_head}{staged}{merge_tail}"
        )
        return f"""
{header}
CREATE OR REPLACE TEMP TABLE {staged} AS
{winners_sql};

{apply_sql};

SELECT {counts}
FROM {staged};
"""

    def _key_sweep_ctes(
        self, batches: Sequence[KeySweepBatch], delivered_until: Optional[str] = None
    ) -> str:
        """CTEs judging stored rows against key sweeps, ending in ``flips``.

        ``sweep_evidence`` holds one row per stored row and sweep stamped
        inside the row's validity (after its start under scd1, which keeps one
        row per key): ``_saga_present`` says whether the sweep holds the key.
        A missing key only counts where the sweep judges the row
        (``_saga_judged``): its scope value is at or above the oldest one in
        the sweep, and it is not the newest version start before the sweep
        while that start is also after the previous sweep. The last rule
        leaves the rows of a load that may still have been reading the source
        when the sweep did to the next sweep. With ``delivered_until`` (the
        source's historized watermark), the source's own deliveries of a
        missed key count as presences too (:meth:`_delivery_evidence_ctes`).

        ``flips`` keeps the moments at which a row's state changes, in order,
        starting from the stored row's own state: live to deleted on a judged
        absence, deleted to live on a presence.
        """
        tgt = self.target_table_id
        q_vf = self._q(self.valid_from)
        q_vt = self._q(self.valid_to)
        q_del = self._q(self.is_deleted)
        stamp = self._q(KEY_SWEEP_STAMP_COLUMN)
        pk_cols = self._pk_cols_sql()
        t_pk = ", ".join(f"t.{self._q(pk)}" for pk in self.primary_key)
        versioned = self.config.has_validity_end
        row_end = f", t.{q_vt}" if versioned else ""
        within = (
            f"\n    AND (t.{q_vt} IS NULL OR s._saga_sweep_at < t.{q_vt})"
            if versioned
            else ""
        )
        null_timestamp = f"CAST(NULL AS {self.destination.type_name('timestamp')})"

        ctes = [
            f"""-- Where each stored version began.
version_starts AS (
  SELECT DISTINCT {q_vf} AS _saga_started_at
  FROM {tgt}
  WHERE NOT {q_del}
)"""
        ]
        for index, batch in enumerate(batches):
            in_range = snapshot_range_filter(
                self.destination, stamp, list(batch.sweeps)
            )
            scope_min = scoped = ""
            if batch.scope_column:
                q_scope = self._q(batch.scope_column)
                scope_min = f", MIN({q_scope}) AS _saga_scope_min"
                scoped = f"\n      AND t.{q_scope} >= s._saga_scope_min"
            previous = (
                "TIMESTAMP "
                f"'{self.destination.escape_string_literal(batch.previous_sweep)}'"
                if batch.previous_sweep
                else null_timestamp
            )
            ctes.append(
                f"""keys_{index} AS (
  SELECT DISTINCT {pk_cols}, {stamp} AS _saga_sweep_at
  FROM {batch.key_table_id}
  WHERE {in_range}
),
sweeps_{index} AS (
  SELECT {stamp} AS _saga_sweep_at{scope_min}
  FROM {batch.key_table_id}
  WHERE {in_range}
  GROUP BY {stamp}
),
sweep_order_{index} AS (
  SELECT s.*,
    COALESCE(
      LAG(_saga_sweep_at) OVER (ORDER BY _saga_sweep_at), {previous}
    ) AS _saga_previous_sweep_at
  FROM sweeps_{index} s
),
newest_start_{index} AS (
  SELECT s._saga_sweep_at, MAX(v._saga_started_at) AS _saga_newest_start
  FROM sweeps_{index} s
  INNER JOIN version_starts v ON v._saga_started_at < s._saga_sweep_at
  GROUP BY s._saga_sweep_at
),
sweep_info_{index} AS (
  SELECT o.*, n._saga_newest_start
  FROM sweep_order_{index} o
  LEFT JOIN newest_start_{index} n ON n._saga_sweep_at = o._saga_sweep_at
),
evidence_{index} AS (
  SELECT * FROM (
    SELECT {t_pk}, t.{q_vf}{row_end}, t.{q_del},
      {index} AS _saga_source, s._saga_sweep_at,
      k._saga_sweep_at IS NOT NULL AS _saga_present,
      COALESCE(
        NOT (
          t.{q_vf} = s._saga_newest_start
          AND (
            s._saga_previous_sweep_at IS NULL
            OR t.{q_vf} > s._saga_previous_sweep_at
          )
        ){scoped},
        FALSE
      ) AS _saga_judged
    FROM {tgt} t
    INNER JOIN sweep_info_{index} s
      ON s._saga_sweep_at > t.{q_vf}{within}
    LEFT JOIN keys_{index} k
      ON {self._pk_join("t", "k")} AND k._saga_sweep_at = s._saga_sweep_at
  ) AS judged
  WHERE _saga_present OR _saga_judged
)"""
            )
        union = "\n  UNION ALL\n  ".join(
            f"SELECT * FROM evidence_{index}" for index in range(len(batches))
        )
        row_cols = f"{pk_cols}, {q_vf}{', ' + q_vt if versioned else ''}, {q_del}"
        observed = "SELECT * FROM sweep_evidence"
        ctes.append(f"sweep_evidence AS (\n  {union}\n)")
        if delivered_until:
            ctes.append(self._delivery_evidence_ctes(batches, delivered_until))
            observed += "\n    UNION ALL\n    SELECT * FROM delivery_evidence"
        ctes.append(
            f"""-- One observation per stored row and moment; a presence outweighs an absence.
evidence AS (
  SELECT {row_cols}, _saga_sweep_at,
    MAX(CASE WHEN _saga_present THEN 1 ELSE 0 END) = 1 AS _saga_present,
    MAX(CASE WHEN _saga_judged THEN 1 ELSE 0 END) = 1 AS _saga_judged
  FROM (
    {observed}
  ) AS observed
  GROUP BY {row_cols}, _saga_sweep_at
),
-- Each observation with the state the row was in just before it.
sequenced AS (
  SELECT e.*,
    COALESCE(
      LAG(_saga_present) OVER (
        PARTITION BY {pk_cols}, {q_vf} ORDER BY _saga_sweep_at
      ),
      NOT {q_del}
    ) AS _saga_was_present
  FROM evidence e
),
flips AS (
  SELECT * FROM sequenced
  WHERE _saga_present <> _saga_was_present
)"""
        )
        return ",\n".join(ctes)

    def _delivery_evidence_ctes(
        self, batches: Sequence[KeySweepBatch], delivered_until: str
    ) -> str:
        """CTEs adding the source's own deliveries of a key as presences.

        A key the source sent after a sweep missed it exists again from that
        delivery on. When the delivery carried new values, the run that
        historized it already opened a version there; when it carried the
        stored ones, nothing was written, and without this the key would stay
        deleted until a later sweep held it. Read only for stored rows a sweep
        misses, from the first such sweep on.
        """
        q_vf = self._q(self.valid_from)
        q_vt = self._q(self.valid_to)
        q_del = self._q(self.is_deleted)
        pk_cols = self._pk_cols_sql()
        versioned = self.config.has_validity_end
        row_cols = f"{pk_cols}, {q_vf}{', ' + q_vt if versioned else ''}, {q_del}"
        a_row_cols = ", ".join(
            f"a.{self._q(col)}"
            for col in [
                *self.primary_key,
                self.valid_from,
                *([self.valid_to] if versioned else []),
                self.is_deleted,
            ]
        )
        within = (
            f"\n    AND (a.{q_vt} IS NULL OR d._saga_delivered_at < a.{q_vt})"
            if versioned
            else ""
        )
        first = self.destination.escape_string_literal(
            min(batch.sweeps[0] for batch in batches)
        )
        until = self.destination.escape_string_literal(delivered_until)
        delivered = and_filter(
            self.filter_sql,
            f"{self._snap_src} > TIMESTAMP '{first}' "
            f"AND {self._snap_src} <= TIMESTAMP '{until}'",
        )
        return f"""absent_rows AS (
  SELECT {row_cols}, MIN(_saga_sweep_at) AS _saga_first_absent
  FROM sweep_evidence
  WHERE NOT _saga_present
  GROUP BY {row_cols}
),
deliveries AS (
  SELECT DISTINCT {pk_cols}, {self._snap_src} AS _saga_delivered_at
  FROM {self.scan_relation}
  WHERE {delivered}
),
delivery_evidence AS (
  SELECT {a_row_cols}, -1 AS _saga_source,
    d._saga_delivered_at AS _saga_sweep_at,
    TRUE AS _saga_present, FALSE AS _saga_judged
  FROM absent_rows a
  INNER JOIN deliveries d
    ON {self._pk_join("a", "d")}
    AND d._saga_delivered_at > a._saga_first_absent{within}
)"""

    def build_key_sweep_guard_sql(
        self, batches: Sequence[KeySweepBatch], delivered_until: Optional[str] = None
    ) -> str:
        """Per sweep: how many live rows it judges and how many of them it deletes.

        Both are counted as of that sweep, after the sweeps before it in
        ``batches``: a key an earlier one deleted is neither judged nor
        counted again, so a sweep gets the same numbers whether it is applied
        alone or with others.

        Returns rows of ``(sweep, judged_rows, missing_rows)``.
        """
        sweep = self.destination.cast_to_string("_saga_sweep_at")
        return f"""
WITH
{self._key_sweep_ctes(batches, delivered_until)}
SELECT {sweep} AS sweep,
  COUNT(*) AS judged_rows,
  SUM(CASE WHEN _saga_present THEN 0 ELSE 1 END) AS missing_rows
FROM sequenced
WHERE _saga_was_present AND _saga_judged
GROUP BY _saga_sweep_at
"""

    def build_key_sweep_sql(
        self,
        value_columns: List[str],
        batches: Sequence[KeySweepBatch],
        delivered_until: Optional[str] = None,
    ) -> str:
        """Build the script applying key sweeps to the historized target.

        A stored key missing from a sweep that judges it is deleted at that
        sweep; a deleted key a later sweep holds again is live from that
        sweep, with the values it was last seen with. Under scd2 each change
        of state is a new row dated at the sweep (a deletion marker, or the
        reopened version) and the stored row is closed at the first one;
        under scd1 the key's row takes the state it ends in.

        The outcome depends only on the target's rows and the sweeps, so
        applying the same sweeps again writes nothing: a closed row no longer
        spans the sweep that closed it, and the rows written agree with every
        sweep after their start. The changes are staged because the statement
        applying them and the final count both read them; one MERGE applies
        them, so a stored row is never left open beside the rows replacing it.

        Ends by selecting the number of rows written as live and as deleted.

        Args:
            value_columns: Non-PK columns carried into the target.
            batches: The sweeps to apply, per ``deletion_keys`` entry.
        """
        tgt = self.target_table_id
        staged = KEY_SWEEP_STAGING_TABLE
        q_vf = self._q(self.valid_from)
        q_vt = self._q(self.valid_to)
        q_del = self._q(self.is_deleted)
        pk_cols = self._pk_cols_sql()
        counts = f"""SELECT
  SUM(CASE WHEN _saga_flip_deleted THEN 0 ELSE 1 END) AS new_or_changed_rows,
  SUM(CASE WHEN _saga_flip_deleted THEN 1 ELSE 0 END) AS deleted_rows
FROM {staged};"""
        header = "-- Key sweeps: deletions and reappearances read from deletion_keys\n"

        if not self.config.has_validity_end:
            return f"""
{header}
CREATE OR REPLACE TEMP TABLE {staged} AS
WITH
{self._key_sweep_ctes(batches, delivered_until)}
SELECT {pk_cols}, _saga_sweep_at AS _saga_flip_at,
  NOT _saga_present AS _saga_flip_deleted
FROM (
  SELECT f.*,
    ROW_NUMBER() OVER (
      PARTITION BY {pk_cols} ORDER BY _saga_sweep_at DESC
    ) AS _saga_flip_rn
  FROM flips f
) AS ranked
WHERE _saga_flip_rn = 1;

MERGE INTO {tgt} t
USING {staged} n
ON {self._pk_join("t", "n")}
WHEN MATCHED THEN
  UPDATE SET {q_vf} = n._saga_flip_at, {q_del} = n._saga_flip_deleted;

{counts}
"""

        data_cols = list(self.primary_key) + list(value_columns)
        carried = ", ".join(f"r.{self._q(col)}" for col in data_cols)
        all_cols = self._all_columns_sql(value_columns)
        inserted = ", ".join(
            f"n.{self._q(col)}"
            for col in [*data_cols, self.valid_from, self.valid_to, self.is_deleted]
        )
        return f"""
{header}
CREATE OR REPLACE TEMP TABLE {staged} AS
WITH
{self._key_sweep_ctes(batches, delivered_until)}
SELECT {pk_cols}, {q_vf} AS _saga_row_from, _saga_sweep_at AS _saga_flip_at,
  COALESCE(
    LEAD(_saga_sweep_at) OVER (
      PARTITION BY {pk_cols}, {q_vf} ORDER BY _saga_sweep_at
    ),
    {q_vt}
  ) AS _saga_flip_to,
  NOT _saga_present AS _saga_flip_deleted
FROM flips;

-- One statement writes each change of state as its own row, carrying the
-- stored row's values, and closes the stored row at its first one. A change
-- two stored rows of a key both stage is written once, and one the target
-- already holds is not written again.
MERGE INTO {tgt} t
USING (
  SELECT {carried}, n._saga_flip_at AS {q_vf}, n._saga_flip_to AS {q_vt},
    n._saga_flip_deleted AS {q_del},
    n._saga_flip_at AS _saga_match_from, FALSE AS _saga_closes
  FROM (
    SELECT s.*,
      ROW_NUMBER() OVER (
        PARTITION BY {pk_cols}, _saga_flip_at ORDER BY _saga_row_from
      ) AS _saga_flip_rn
    FROM {staged} s
  ) n
  INNER JOIN {tgt} r
    ON {self._pk_join("r", "n")} AND r.{q_vf} = n._saga_row_from
  WHERE n._saga_flip_rn = 1 AND NOT EXISTS (
    SELECT 1 FROM {tgt} x
    WHERE {self._pk_join("x", "n")} AND x.{q_vf} = n._saga_flip_at
  )
  UNION ALL
  SELECT {carried}, r.{q_vf}, c._saga_closed_at AS {q_vt}, r.{q_del},
    r.{q_vf} AS _saga_match_from, TRUE AS _saga_closes
  FROM (
    SELECT {pk_cols}, _saga_row_from, MIN(_saga_flip_at) AS _saga_closed_at
    FROM {staged}
    GROUP BY {pk_cols}, _saga_row_from
  ) c
  INNER JOIN {tgt} r
    ON {self._pk_join("r", "c")} AND r.{q_vf} = c._saga_row_from
) n
ON {self._pk_join("t", "n")} AND t.{q_vf} = n._saga_match_from
WHEN MATCHED AND n._saga_closes THEN
  UPDATE SET {q_vt} = n.{q_vt}
WHEN NOT MATCHED AND NOT n._saga_closes THEN
  INSERT ({all_cols})
  VALUES ({inserted});

{counts}
"""
