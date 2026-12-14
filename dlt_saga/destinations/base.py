"""Base classes for destination implementations.

This module defines the abstract interfaces that all destination implementations
must follow, enabling support for multiple data warehouses (BigQuery, Snowflake, etc.).
"""

import logging
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Tuple,
)

logger = logging.getLogger(__name__)

# A JSON object key every destination's path syntax takes bare; any other key
# is quoted in the destination's own form.
_PLAIN_JSON_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _json_path_key(key: str) -> str:
    """One JSONPath step for object key ``key``: ``.key``, or ``."key"`` quoted."""
    if _PLAIN_JSON_KEY.match(key):
        return "." + key
    escaped = key.replace("\\", "\\\\").replace('"', '\\"')
    return f'."{escaped}"'


if TYPE_CHECKING:
    from dlt_saga.destinations.config import DestinationConfig
    from dlt_saga.historize.column_types import ColumnType


# ---------------------------------------------------------------------------
# Native-load contract types
# ---------------------------------------------------------------------------


@dataclass
class DerivedColumn:
    """A framework-managed column injected by NativeLoadPipeline."""

    name: str
    sql_expr: str
    sql_type: str


@dataclass
class NativeLoadSpec:
    """Inputs for a single native-load chunk passed to destination.native_load_chunk."""

    target_schema: str
    target_table: str
    source_uris: list
    file_type: str
    autodetect_schema: bool
    derived_columns: list
    target_exists: bool
    partition_column: Optional[str]
    cluster_columns: Optional[list]
    format_options: dict
    staging_dataset: str
    chunk_label: str
    write_disposition: str = "append"
    # File-level dedup across runs (opt-in). When False (or on a `replace`),
    # a re-run must reload the current file set — Databricks COPY INTO defaults
    # to skipping already-loaded files, so those cases need force=true.
    incremental: bool = False
    column_hints: Dict[str, str] = field(default_factory=dict)
    # Databricks-specific: external table LOCATION URI (None = managed table)
    target_location: Optional[str] = None
    # Databricks-specific: table format ("delta", "iceberg", "delta_uniform")
    table_format: str = "delta"
    # Declarative row filters pushed down into the load SELECT.
    filters: list = field(default_factory=list)
    # Cross-cloud (BigQuery Omni) only: the Omni region (e.g. "aws-eu-west-1")
    # that S3-reading statements run in, and the connection used to read S3.
    # None for same-cloud (gs://) loads.
    omni_location: Optional[str] = None
    source_connection: Optional[str] = None
    # Explicit, ordered external-table schema for headerless CSV/TSV (list of
    # (name, type)). When set, the external table is created with this schema
    # instead of autodetect — required for headerless files where autodetect
    # mis-types columns. Types are typically all STRING; SAFE_CAST in the load
    # SELECT (driven by column_hints) converts to the target types.
    external_schema: Optional[list] = None
    # The configured source_uri root (always ends with "/"). Databricks COPY
    # INTO uses it as the FROM prefix when a chunk's files span multiple
    # directories, so the basenames in the FILES list resolve correctly.
    source_uri_root: Optional[str] = None


# Cluster columns for the load-info table, shared by the create-time DDL of the
# destinations that create it themselves and by ``saga maintenance``'s
# clustering reconcile. Its reads ask for one pipeline's latest load.
LOAD_INFO_CLUSTER_COLUMNS = ["pipeline_name", "table_name"]


@dataclass
class NativeLoadResult:
    """Result returned from destination.native_load_chunk."""

    rows_loaded: int
    job_id: str


# ---------------------------------------------------------------------------
# Table layout
# ---------------------------------------------------------------------------


@dataclass
class TableLayout:
    """A table's current physical layout, as read from the destination.

    ``partition_column`` is the single column the table is partitioned by
    (``None`` when unpartitioned). ``cluster_columns`` is the ordered
    clustering key, empty when unclustered.
    """

    partition_column: Optional[str] = None
    cluster_columns: List[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Historize materialization contract
# ---------------------------------------------------------------------------


@dataclass
class MaterializationHints:
    """Hints passed to ``Destination.build_historize_create_table_sql``.

    Bundles the partition/cluster/format/source-table/column-name fields the
    historize SQL builder hands to each destination.  Keeps the
    ``build_historize_create_table_sql`` signature stable as new fields are
    added (storage-URI overrides, KMS keys, table properties, retention
    classes, …): one struct to extend, one shape for every destination to
    consume.

    Not every field is read by every destination — the BigQuery Iceberg path
    uses the SCD2 column-name fields and the source-table fields to emit
    explicit column DDL; CTAS-based paths (BigQuery native, Databricks)
    take the column names straight from ``select_body``.  Destinations
    should ignore fields they don't need.
    """

    # Partition / cluster
    partition_column: Optional[str] = None
    cluster_columns: Optional[list] = None

    # Resolved table format ("native", "iceberg", "delta", "delta_uniform").
    table_format: str = "native"

    # Target table identity (used for storage-URI construction).
    table_name: str = ""
    schema: str = ""

    # Source table identity (used by destinations that emit explicit column
    # DDL — they query INFORMATION_SCHEMA to project source columns onto
    # the historize target).
    source_database: str = ""
    source_schema: str = ""
    source_table: str = ""

    # Columns the historize source relation derives on top of the source
    # table's own (``historize.json_columns``), as ``(name, native_type)``.
    # The source table's catalog doesn't list them, so destinations emitting
    # explicit column DDL append them after the source columns.
    derived_columns: List[Tuple[str, str]] = field(default_factory=list)

    # Historize system column names.  Only destinations that emit explicit
    # column DDL (BigQuery Iceberg today) consult these; CTAS paths read the
    # names straight from ``select_body``.  ``None`` means the table has no
    # such column (an scd1 target carries only valid_from).
    valid_from_column: str = "_dlt_valid_from"
    valid_to_column: Optional[str] = "_dlt_valid_to"
    is_deleted_column: Optional[str] = "_dlt_is_deleted"


class Destination(ABC):
    """Abstract base class for all destination implementations.

    Each destination (BigQuery, Snowflake, etc.) implements this interface
    to provide destination-specific functionality while maintaining a consistent API.
    """

    def __init__(self, config: "DestinationConfig"):
        """Initialize destination with configuration.

        Args:
            config: Destination-specific configuration object
        """
        self.config = config

    @abstractmethod
    def create_dlt_destination(self) -> Any:
        """Create the dlt destination instance for this destination type.

        This wraps the dlt library's destination creation (e.g., dlt.destinations.bigquery()).

        Returns:
            dlt destination instance
        """
        pass

    def connect(self) -> None:
        """Pre-establish a connection and verify credentials.

        Called before any query work to ensure authentication happens on the
        main thread (important for interactive OAuth flows such as Databricks
        U2M).  No-op by default; override in destinations with explicit
        connection management.
        """

    def close(self) -> None:
        """Close any open connections held by this destination.

        Called after report/query operations to release resources before
        impersonation contexts are torn down.  No-op by default; destinations
        with explicit connection management (Databricks, DuckDB) override this.
        """

    def create_dlt_staging(self) -> Optional[Any]:
        """Create a dlt staging destination, if required by this destination type.

        Most destinations return None (no external staging needed).  Destinations
        that require a staging area (e.g., Databricks with Azure Blob Storage)
        override this to return a configured dlt filesystem destination.

        Returns:
            dlt staging destination instance, or None.
        """
        return None

    @abstractmethod
    def apply_hints(self, resource: Any, **hints) -> Any:
        """Apply destination-specific hints to a dlt resource.

        Hints can include partitioning, clustering, table descriptions, etc.
        Each destination handles its own supported hint types and should
        silently ignore unknown hints.

        Common hints across destinations:
        - table_description: Description of the table
        - partition_column: Column to partition by (BigQuery, Snowflake)
        - cluster_columns: Columns to cluster by (BigQuery, Snowflake)

        Args:
            resource: dlt resource to apply hints to
            **hints: Destination hints dictionary (destination-agnostic format)

        Returns:
            Resource with applied hints (may be wrapped in destination adapter)
        """
        pass

    @abstractmethod
    def get_access_manager(self) -> Optional["AccessManager"]:
        """Get the access manager for this destination.

        Returns:
            AccessManager instance if destination supports access management, None otherwise
        """
        pass

    @abstractmethod
    def supports_access_management(self) -> bool:
        """Check if this destination supports access management.

        Returns:
            True if destination can manage access permissions
        """
        pass

    @abstractmethod
    def supports_partitioning(self) -> bool:
        """Check if this destination supports table partitioning.

        Returns:
            True if destination supports partitioning
        """
        pass

    @abstractmethod
    def supports_clustering(self) -> bool:
        """Check if this destination supports table clustering.

        Returns:
            True if destination supports clustering
        """
        pass

    def get_client_pool(self) -> Optional[Any]:
        """Get client pool for this destination (if applicable).

        Override this method if the destination uses a client pool.

        Returns:
            Client pool instance or None
        """
        return None

    @classmethod
    def prepare_for_execution(cls, pipeline_configs: list[Any]) -> None:
        """Prepare destination for running multiple pipelines.

        This is called once before executing multiple pipelines, allowing
        destinations to perform upfront setup (e.g., pre-creating schemas/datasets
        to avoid race conditions in parallel execution).

        Base implementation does nothing. Destinations override this for optimization.

        Args:
            pipeline_configs: List of PipelineConfig objects that will be executed
        """
        pass

    def run_pipeline(self, pipeline: Any, data: Any, guard: Any = None) -> Any:
        """Run pipeline with destination-specific preparation.

        Base implementation just runs the pipeline.
        Destinations can override this to handle pre-execution setup
        (e.g., ensuring datasets exist to prevent race conditions); overrides
        should delegate the run itself to :meth:`execute_dlt_run` so the
        row-count guard keeps working on every destination.

        Args:
            pipeline: dlt Pipeline instance
            data: Data to load
            guard: Optional :class:`~dlt_saga.pipelines.row_guard.RowGuard`
                enforcing a minimum row count before the load step.

        Returns:
            LoadInfo from the run
        """
        return self.execute_dlt_run(pipeline, data, guard)

    def execute_dlt_run(self, pipeline: Any, data: Any, guard: Any = None) -> Any:
        """Execute the dlt run itself, honoring an optional row-count guard.

        Without a guard this is plain ``pipeline.run()``. With one, the run is
        split into its extract → normalize → load phases so the row count can
        be checked while the load package is still local — see
        :mod:`dlt_saga.pipelines.row_guard`.

        Args:
            pipeline: dlt Pipeline instance
            data: Data to load
            guard: Optional row-count guard.

        Returns:
            LoadInfo from the run

        A terminal failure while the load is being set up aborts the pending
        package — see :mod:`dlt_saga.pipelines.load_abort`. A load refused by
        the table's schema contract is discarded — see
        :mod:`dlt_saga.pipelines.schema_contract`. A data type the destination
        refuses in the load's file format is reported with the config key that
        changes the format — see :mod:`dlt_saga.pipelines.loader_file_format`.

        Raises:
            MinRowsNotMetError: If *guard* is set and the load is too small.
            SchemaContractError: If the load violates the schema contract.
            UnsupportedColumnTypeError: If the destination cannot load a
                column's data type from the load's file format.
        """
        from dlt_saga.pipelines import loader_file_format, schema_contract
        from dlt_saga.pipelines.load_abort import abort_after_terminal_load_failure

        schema = schema_contract.prepare_run(pipeline, data)
        extract_args = {} if schema is None else {"schema": schema}
        try:
            if guard is None:
                return pipeline.run(data, **extract_args)
            return guard.run(pipeline, data, **extract_args)
        except Exception as exc:
            abort_after_terminal_load_failure(pipeline, exc)
            schema_contract.raise_on_violation(pipeline, exc)
            loader_file_format.raise_on_unsupported_type(exc)
            raise

    def sync_table_options(self, dataset: str, table: str) -> None:
        """Reconcile declared table-level options against the destination.

        Called after each successful load to bring an existing table's options
        in line with the declared config. Idempotent — destinations should
        compare current state and only emit ALTER statements when something
        changed.

        Base implementation is a no-op. Destinations override this to honor
        options that aren't applied on ALTER by the underlying engine — most
        notably BigQuery's ``partition_expiration_days``, which dlt's own
        bigquery_adapter only applies at table-creation time.

        Args:
            dataset: Target dataset / schema name.
            table: Target table name.
        """
        return None

    def save_load_info(
        self, schema_name: str, records: list[dict], pipeline: Any = None
    ) -> None:
        """Save load info tracking records to the destination.

        Default implementation uses a full dlt pipeline.run() cycle.
        Destinations should override this with a direct insert for performance.

        Args:
            schema_name: Target schema name
            records: List of flat dicts to insert into _saga_load_info
            pipeline: dlt Pipeline instance (used by default implementation)
        """
        if pipeline is None:
            return

        import dlt

        from dlt_saga.project_config import get_load_info_table_name

        load_info_resource = dlt.resource(
            records,
            name=get_load_info_table_name(),
            write_disposition="append",
            columns={
                "pipeline_name": {"data_type": "text"},
                "dataset_name": {"data_type": "text"},
                "destination_name": {"data_type": "text"},
                "destination_type": {"data_type": "text"},
                "started_at": {"data_type": "timestamp"},
                "finished_at": {"data_type": "timestamp"},
                "first_run": {"data_type": "bool"},
                "saved_at": {"data_type": "text"},
                "table_name": {"data_type": "text"},
                "row_count": {"data_type": "bigint"},
            },
        )
        self.run_pipeline(pipeline, load_info_resource)

    def get_last_load_timestamp(
        self, schema_name: str, pipeline_name: str, table_name: str
    ) -> Optional[datetime]:
        """Get the timestamp of the last successful load that had data.

        Queries _saga_load_info for the most recent load that wrote rows.

        Args:
            schema_name: Schema containing _saga_load_info
            pipeline_name: Pipeline identifier
            table_name: Table name to filter for

        Returns:
            datetime of last load with data, or None if no previous loads
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support get_last_load_timestamp"
        )

    def get_ingested_targets(self, schema_name: str, pipeline_name: str) -> list:
        """Return the distinct tables this pipeline's ingest layer actually wrote.

        Read from ``_saga_load_info`` (saga's own record of what it loaded),
        keyed by ``pipeline_name`` — the ownership proof used by ``saga
        destroy``. Reading the recorded ``table_name`` rather than re-deriving
        it from the config's naming means destroy drops only a table this
        pipeline genuinely created (never a coincidental name match on another
        pipeline's / a pre-existing table) and stays correct across table
        renames. Mirrors ``HistorizeStateManager.get_historized_targets`` for
        the historize layer.

        Returns an empty list when the load-info table is absent (nothing was
        ever ingested) or the pipeline has no records.
        """
        from dlt_saga.project_config import get_load_info_table_name
        from dlt_saga.utility.sql import looks_like_missing_table

        table_id = self.get_full_table_id(schema_name, get_load_info_table_name())
        safe_name = self.escape_string_literal(pipeline_name)
        sql = f"""
            SELECT DISTINCT table_name
            FROM {table_id}
            WHERE pipeline_name = '{safe_name}'
              AND table_name IS NOT NULL
        """
        try:
            rows = list(self.execute_sql(sql, schema_name))
        except Exception as exc:
            if not looks_like_missing_table(exc):
                raise
            return []
        return [r.table_name for r in rows if getattr(r, "table_name", None)]

    def get_max_column_value(self, table_id: str, column: str) -> Any:
        """Get the maximum value of a column in a table.

        Used for incremental loading to determine the cursor position.

        Args:
            table_id: Fully qualified table identifier
            column: Column name to get max value for

        Returns:
            Max value, or None if table doesn't exist or is empty
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support get_max_column_value"
        )

    def execute_sql(self, sql: str, schema_name: Optional[str] = None) -> Any:
        """Execute a SQL statement against the destination.

        Used by the historize command for running historization queries
        (DDL, DML, and SELECT statements).

        Args:
            sql: SQL statement to execute
            schema_name: Optional schema context for the query

        Returns:
            Query result (implementation-specific)

        Raises:
            NotImplementedError: If destination doesn't support direct SQL execution
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support direct SQL execution"
        )

    def execute_dml(self, sql: str, schema_name: Optional[str] = None) -> int:
        """Execute one INSERT, UPDATE, DELETE or MERGE and return the rows it affected.

        For a caller that needs the count of what a statement wrote: taking it
        from the statement's own result costs nothing, where counting the rows
        afterwards (or staging them first to count them) reads them again.

        Args:
            sql: A single DML statement
            schema_name: Optional schema context for the statement

        Returns:
            Number of rows inserted, updated or deleted

        Raises:
            NotImplementedError: If destination doesn't support direct SQL execution
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support direct SQL execution"
        )

    def supports_transactions(self) -> bool:
        """Return True if destination supports multi-statement transactions.

        When True, the partial refresh runner wraps the DELETE and UPDATE
        rollback phases in explicit BEGIN/COMMIT statements executed via
        separate execute_sql() calls.
        When False, statements are executed individually without transaction
        wrapping. The clone-and-swap pattern provides safety regardless.
        """
        return False

    def clone_table(self, source_table_id: str, target_table_id: str) -> None:
        """Create a writable copy of source_table as target_table.

        BigQuery: CREATE TABLE target CLONE source (zero-copy, copy-on-write).
        Other destinations: CREATE TABLE target AS SELECT * FROM source.

        Args:
            source_table_id: Fully qualified source table identifier.
            target_table_id: Fully qualified target table identifier.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support clone_table"
        )

    def rename_table(self, table_id: str, new_table_id: str) -> None:
        """Rename a table. Used for the clone-and-swap pattern.

        Args:
            table_id: Fully qualified current table identifier.
            new_table_id: Fully qualified new table identifier.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support rename_table"
        )

    # -------------------------------------------------------------------------
    # SQL dialect methods — override in subclasses for destination-specific SQL
    # -------------------------------------------------------------------------

    def quote_identifier(self, name: str) -> str:
        """Quote a table or column identifier for this destination.

        Default is the ANSI SQL delimited identifier: double quotes, with an
        embedded double quote doubled so a config-supplied name can't break out
        of the identifier (DuckDB follows this exactly and inherits it).
        Destinations whose delimiter differs override — BigQuery and Databricks
        both use backticks (BigQuery backslash-escapes an embedded backtick,
        Databricks doubles it).
        """
        escaped = name.replace('"', '""')
        return f'"{escaped}"'

    def select_all_except(self, columns: Sequence[str]) -> str:
        """Return the select-list item for every column of a relation but ``columns``."""
        excluded = ", ".join(self.quote_identifier(col) for col in columns)
        return f"* EXCEPT ({excluded})"

    def escape_string_literal(self, value: str) -> str:
        """Escape a string for safe interpolation into a single-quoted SQL literal.

        Default is standard SQL: the single quote is doubled (``''``), backslash
        is a literal character, and newlines/tabs are valid inside a single-quoted
        literal so they're left as-is; only NUL is dropped (unstorable /
        string-terminating in several drivers). DuckDB follows this and inherits
        it. Destinations that use C-style backslash escapes — BigQuery and
        Databricks, whose GoogleSQL/Spark dialects reject ``''`` and want ``\\'``
        — override with :meth:`_backslash_escape_string_literal`.

        Tolerates arbitrary input, notably multi-line error messages and
        tracebacks.
        """
        return self._ansi_escape_string_literal(value)

    @staticmethod
    def _ansi_escape_string_literal(value: str) -> str:
        """Standard-SQL literal escaping: double the quote, drop NUL."""
        return value.replace("'", "''").replace("\x00", "")

    @staticmethod
    def _backslash_escape_string_literal(value: str) -> str:
        """C-style (GoogleSQL/Spark) literal escaping for BigQuery/Databricks.

        Backslash is escaped first so later sequences aren't re-escaped; the
        single quote and the control characters that would break a single-quoted
        literal become escape sequences; NUL is dropped.
        """
        return (
            value.replace("\\", "\\\\")
            .replace("'", "\\'")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\t", "\\t")
            .replace("\x00", "")
        )

    def get_full_table_id(
        self, schema: str, table: str, database: Optional[str] = None
    ) -> str:
        """Build a fully qualified table identifier for this destination.

        Args:
            schema: Schema the table lives in (a BigQuery dataset, a
                Databricks/DuckDB schema).
            table: Table name.
            database: Project/catalog override. When None, the destination's own
                configured project/catalog is used. Set it to reference a table
                in another project/catalog (e.g. an external historize delivery).
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement get_full_table_id"
        )

    def hash_expression(self, columns: list[str]) -> str:
        """Build a SQL expression that hashes multiple columns for change detection.

        There is no portable SQL-standard hashing function, so there is no
        sensible default — each destination must supply its own (BigQuery
        ``FARM_FINGERPRINT``, Databricks ``xxhash64``, DuckDB ``md5``), all over
        a JSON serialisation of the columns so NULL is distinct from ``''`` and
        column boundaries are unambiguous.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement hash_expression"
        )

    def partition_ddl(self, column: str, col_type: Optional[str] = None) -> str:
        """Return DDL clause for table partitioning, or empty string if unsupported.

        Args:
            column: Partition column name.
            col_type: Optional SQL type hint. BigQuery uses it to choose between
                      ``PARTITION BY DATE(col)`` and ``PARTITION BY col``. Other
                      destinations may ignore it.
        """
        return ""

    def cluster_ddl(self, columns: list[str]) -> str:
        """Return DDL clause for table clustering, or empty string if unsupported."""
        return ""

    def partition_cluster_ddl(
        self,
        partition_column: Optional[str],
        cluster_columns: Optional[list[str]],
    ) -> str:
        """Return combined partition + cluster DDL clauses for a CREATE TABLE.

        Emits whichever clauses the destination supports. Destinations that
        cannot combine partitioning and clustering on the same table override
        this to reconcile (e.g. Databricks keeps clustering only). Callers that
        want both concepts applied should use this rather than calling
        ``partition_ddl`` and ``cluster_ddl`` separately, so per-destination
        rules are respected.
        """
        parts = []
        if partition_column:
            parts.append(self.partition_ddl(partition_column))
        if cluster_columns:
            parts.append(self.cluster_ddl(cluster_columns))
        return "\n".join(part for part in parts if part)

    def type_name(self, logical_type: str) -> str:
        """Map a logical type name to the destination's SQL type.

        Supported logical types: string, int64, bool, timestamp.
        Default returns standard SQL types; destinations with different type
        names (BigQuery ``STRING``/``INT64``/``BOOL``) override.
        """
        type_map = {
            "string": "VARCHAR",
            "int64": "BIGINT",
            "bool": "BOOLEAN",
            "timestamp": "TIMESTAMP",
        }
        return type_map.get(logical_type, logical_type.upper())

    def cast_to_string(self, expression: str) -> str:
        """Return SQL expression to cast a value to string type."""
        return f"CAST({expression} AS {self.type_name('string')})"

    def temporal_literal_keyword(self, column_type: str) -> Optional[str]:
        """Keyword a constant of a date or timestamp column's type is written with.

        ``<keyword> '<ISO text>'`` must denote the instant the text names when
        compared with a column of ``column_type`` (a catalog spelling), an
        offset in the text included. ``None`` for a type that is neither a
        date nor a timestamp. The default covers ``DATE`` and one timestamp
        type; a destination with several overrides.
        """
        kind = self.normalize_type_name(column_type)
        if kind == "DATE":
            return "DATE"
        if kind.startswith("TIMESTAMP"):
            return "TIMESTAMP"
        return None

    def null_safe_equals(self, left: str, right: str) -> str:
        """Return a predicate that is TRUE when both sides are equal *or both NULL*.

        Plain ``=`` is never true when either side is NULL. Key comparisons on
        columns declared in ``nullable_key_columns`` go through this instead, so
        NULL behaves as one more key value — the reading ``PARTITION BY`` and
        ``DISTINCT`` already give it. The default is the SQL-standard form;
        a dialect without it overrides with its own operator.
        """
        return f"{left} IS NOT DISTINCT FROM {right}"

    def columns_query(self, database: str, schema: str, table: str) -> str:
        """Return SQL to discover a table's data columns from the schema catalog.

        The result must be the columns that are part of the table's schema —
        the ones ``SELECT *`` returns and DDL can recreate — as
        ``(column_name, data_type)`` rows in ordinal order. Catalogs that also
        expose pseudo-columns (hidden, system-generated names that are
        referenceable but not part of the table) must filter them out:
        callers materialize whatever this returns, so a pseudo-column reaching
        them is emitted into DDL and into change-detection hashes.

        Explicit references are unaffected — a config may still name a
        pseudo-column (e.g. a snapshot column) and it resolves normally; only
        discovery is narrowed.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement columns_query"
        )

    def is_pseudo_column(self, name: str) -> bool:
        """Whether ``name`` is a catalog pseudo-column rather than a real column.

        Pseudo-columns are referenceable on a direct scan of the table they
        belong to, but are not part of its schema: they survive neither
        ``SELECT *`` nor a CTE that projects one, and cannot be materialized
        into a new table. Generated SQL therefore cannot use one as an input
        column, and callers use this to say so before a query fails with an
        opaque "unrecognized name".

        Default is False — destinations with no such concept inherit it.
        """
        return False

    def ensure_schema_exists(self, schema: str) -> None:
        """Ensure a schema/dataset exists, creating it if necessary.

        Base implementation uses ``CREATE SCHEMA IF NOT EXISTS``.
        Destinations may override for API-based creation or location settings.

        Args:
            schema: Schema/dataset name to ensure exists.
        """
        self.execute_sql(f"CREATE SCHEMA IF NOT EXISTS {self.quote_identifier(schema)}")

    def json_type_name(self) -> str:
        """Return the SQL type name for a JSON column.

        Default returns ``JSON`` (supported by BigQuery, Postgres 14+, etc.).
        Override for destinations with different JSON support.
        """
        return "JSON"

    def parse_json_expression(self, value_expr: str) -> str:
        """Return SQL to parse a string expression into a JSON value.

        Args:
            value_expr: SQL expression that evaluates to a JSON string.

        Default uses the standard ``CAST(expr AS JSON)`` (DuckDB, Postgres,
        etc.). BigQuery overrides with ``PARSE_JSON(expr)``.
        """
        return f"CAST({value_expr} AS {self.json_type_name()})"

    def current_timestamp_expression(self) -> str:
        """Return SQL expression for the current timestamp.

        Default returns ``CURRENT_TIMESTAMP()``.
        """
        return "CURRENT_TIMESTAMP()"

    def timestamp_n_days_ago(self, days: int) -> str:
        """Return a SQL expression for a timestamp ``days`` days in the past.

        Default uses standard SQL interval arithmetic:
        ``CURRENT_TIMESTAMP() - INTERVAL 'N' DAY``.
        Destinations that require a different dialect (e.g. BigQuery's
        ``TIMESTAMP_SUB``) should override this method.

        Args:
            days: Number of days to subtract from the current timestamp.

        Returns:
            SQL expression string (no trailing semicolon).
        """
        return f"CURRENT_TIMESTAMP() - INTERVAL '{days}' DAY"

    def render_filter(self, specs: list, column_resolver: Optional[Any] = None) -> str:
        """Render a list of FilterSpec objects as a SQL ``WHERE`` clause body.

        Returns an empty string when ``specs`` is empty (callers should
        skip appending ``WHERE`` in that case).  Otherwise returns an
        AND-joined predicate without the leading ``WHERE`` keyword.

        Path-based filters drill into JSON via the destination's JSON
        access syntax — ``_render_filter_column`` is the override hook
        for destinations that don't use the ANSI ``JSON_VALUE`` shape.

        Args:
            specs: List of ``dlt_saga.utility.filters.FilterSpec``.
            column_resolver: Optional callable ``(filter_column) -> sql_identifier``.
                When provided, used to map a user-facing column name to
                the underlying source column reference (e.g. a raw
                external/staging column).  Defaults to ``quote_identifier``.
        """
        from dlt_saga.utility.filters import FilterSpec  # local import

        if not specs:
            return ""

        resolve = column_resolver or self.quote_identifier
        parts: list[str] = []
        for spec in specs:
            if not isinstance(spec, FilterSpec):
                raise TypeError(
                    f"render_filter expects FilterSpec objects, got {type(spec).__name__}"
                )
            parts.append(self._render_filter_one(spec, resolve))
        return " AND ".join(parts)

    def _render_filter_one(self, spec: Any, resolve: Any) -> str:
        return self._render_comparison(
            self._render_filter_column(spec, resolve),
            spec.op,
            spec.value,
            as_text=bool(spec.path),
        )

    def _render_comparison(
        self, value_sql: str, op: str, value: Any, as_text: bool
    ) -> str:
        """Render ``value_sql <op> value`` for a filter or an element selector.

        ``as_text`` is set for a value read from inside JSON, which is a
        string on every supported destination: the compared values are
        rendered as quoted strings, matching the coercion in ``filters._eval``.
        """
        render_val = self._render_path_literal if as_text else self._render_sql_literal
        if op == "is_null":
            return f"{value_sql} IS NULL"
        if op == "is_not_null":
            return f"{value_sql} IS NOT NULL"
        if op == "eq":
            return f"{value_sql} = {render_val(value)}"
        if op == "ne":
            return f"{value_sql} <> {render_val(value)}"
        if op == "in":
            literals = ", ".join(render_val(v) for v in value)
            return f"{value_sql} IN ({literals})"
        if op == "not_in":
            literals = ", ".join(render_val(v) for v in value)
            return f"{value_sql} NOT IN ({literals})"
        if op == "matches":
            return self._render_regex_match(value_sql, str(value))
        raise ValueError(f"Unsupported filter op {op!r}")

    def _render_filter_column(self, spec: Any, resolve: Any) -> str:
        """Render the column reference part of a filter.

        Plain column → ``resolve(col)``; with a path, the scalar at that path
        via :meth:`json_extract_scalar`. A path that ends at a selector is the
        selected element itself, which such a filter only tests for NULL.
        """
        col = resolve(spec.column)
        if not spec.path:
            return col
        return self.json_path_expression(
            col,
            spec.path,
            lambda value_sql, keys: (
                self.json_extract_scalar(value_sql, keys) if keys else value_sql
            ),
        )

    def json_path_expression(
        self,
        column_sql: str,
        path: Tuple[Any, ...],
        extract: Callable[[str, Tuple[str, ...]], str],
        _depth: int = 0,
    ) -> str:
        """Return SQL for the value at ``path``, which may hold element selectors.

        A path of keys is ``extract(column_sql, path)``. A selector
        (:class:`~dlt_saga.utility.filters.ElementSelector`) splits it: the
        keys before it lead to an array, :meth:`json_array_first` picks its
        first matching element, and the rest of the path is read from that
        element the same way, so ``extract`` runs once, on the innermost
        selected element.

        Args:
            column_sql: SQL expression holding the JSON.
            path: Keys and selectors from the root.
            extract: One of the extract primitives, as
                ``(value_sql, keys) -> sql``; ``keys`` is empty when the path
                ends at a selector.
        """
        from dlt_saga.utility.filters import ElementSelector

        for position, segment in enumerate(path):
            if not isinstance(segment, ElementSelector):
                continue
            element = f"_saga_el{_depth}"
            predicate = self._render_comparison(
                self.json_extract_scalar(element, segment.path),
                segment.op,
                segment.value,
                as_text=True,
            )
            value = self.json_path_expression(
                element, path[position + 1 :], extract, _depth + 1
            )
            return self.json_array_first(
                column_sql, path[:position], element, predicate, value
            )
        return extract(column_sql, path)

    def json_array_first(
        self,
        column_sql: str,
        path: Tuple[str, ...],
        element: str,
        predicate_sql: str,
        value_sql: str,
    ) -> str:
        """Return SQL for ``value_sql`` on the first matching element of a JSON array.

        The array is the value at ``path`` inside ``column_sql``. Its elements
        are visited in array order under the name ``element``, which
        ``predicate_sql`` and ``value_sql`` reference and which reads like the
        column itself: the extract primitives take it in place of a column,
        with the column's catalog type. The result is ``value_sql`` for the
        first element where ``predicate_sql`` is true, and NULL when none is,
        when the value at ``path`` is not an array, or when the column isn't
        valid JSON.

        No portable form exists, so each destination that supports selectors
        implements it.

        Args:
            column_sql: SQL expression holding the JSON.
            path: Object keys from the root to the array; empty when the
                value itself is the array.
            element: Identifier to bind each element to.
            predicate_sql: Condition on ``element``.
            value_sql: Expression on ``element`` to return.
        """
        raise NotImplementedError(
            f"{type(self).__name__} does not support selecting an array element "
            f"in a JSON path"
        )

    def json_array_values(
        self,
        column_sql: str,
        path: Tuple[str, ...],
        element: str,
        value_sql: str,
    ) -> str:
        """Return SQL for an array of ``value_sql`` over the elements of a JSON array.

        The array is the value at ``path`` inside ``column_sql``. Its elements
        are bound to ``element`` as in :meth:`json_array_first`; the result
        holds ``value_sql`` of each in array order, leaving out those where it
        is NULL. When the value at ``path`` is not an array, or the column
        isn't valid JSON, the result is NULL or empty.

        No portable form exists, so each destination that supports array
        columns implements it.

        Args:
            column_sql: SQL expression holding the JSON.
            path: Object keys from the root to the array; empty when the
                value itself is the array.
            element: Identifier to bind each element to.
            value_sql: Expression on ``element`` to collect.
        """
        raise NotImplementedError(
            f"{type(self).__name__} does not support reading a JSON array into "
            f"an array column"
        )

    def array_type(self, element_type: str) -> str:
        """Return the destination's type for an array of ``element_type``."""
        return f"ARRAY<{element_type}>"

    def empty_array(self, element_type: str) -> str:
        """Return SQL for an empty array of ``element_type``, typed as such."""
        raise NotImplementedError(
            f"{type(self).__name__} does not implement empty_array"
        )

    def stored_null(self, type_name: str) -> str:
        """Return SQL for what a column of ``type_name`` holds after NULL is written.

        A typed NULL, except for a type the destination stores another value
        for in its place. Reading a column the source no longer has as that
        value keeps it equal to what earlier runs stored.
        """
        return f"CAST(NULL AS {type_name})"

    def array_length(self, array_sql: str) -> str:
        """Return SQL for the number of elements in ``array_sql``."""
        return f"ARRAY_LENGTH({array_sql})"

    def json_extract_scalar(self, column_sql: str, path: Tuple[str, ...]) -> str:
        """Return SQL extracting the scalar at ``path`` inside a JSON value, as text.

        The result is the scalar's text without JSON quoting (``x``, not
        ``"x"``), and NULL when the path is missing, holds JSON ``null``, or the
        value isn't valid JSON. What a path-based filter compares.

        The default is the ANSI/SQL-2016 ``JSON_VALUE``, which also yields NULL
        for an object or array; destinations whose JSON access has a different
        shape override.

        Args:
            column_sql: Already-quoted column reference holding the JSON (a
                JSON-typed column or a string containing JSON).
            path: Object keys from the root, e.g. ``("aid", "legal_entity")``.
        """
        return f"JSON_VALUE({column_sql}, '{self._json_path_literal(path)}')"

    def json_extract_text(
        self, column_sql: str, path: Tuple[str, ...], column_type: str
    ) -> str:
        """Return SQL reading the value at ``path`` inside a JSON value, as text.

        What a scalar ``historize.json_columns`` entry converts: a scalar as
        its text without JSON quoting, an object or array as its JSON text,
        and NULL when the path is missing, holds JSON ``null``, or the value
        isn't valid JSON — so a path that leads to a document is never silently
        NULL, and a conversion of it fails visibly.

        The default is the SQL-2016 pair: ``JSON_VALUE`` for a scalar, else
        ``JSON_QUERY`` for the document. Each supported destination overrides
        it, since the standard leaves the JSON ``null`` case and the result
        type of ``JSON_QUERY`` to the implementation.

        Args:
            column_sql: Already-quoted column reference holding the JSON.
            path: Object keys from the root.
            column_type: The column's catalog type, for destinations whose
                JSON functions read a JSON-typed column and a string
                differently.
        """
        path_literal = self._json_path_literal(path)
        return (
            f"COALESCE(JSON_VALUE({column_sql}, '{path_literal}'), "
            f"JSON_QUERY({column_sql}, '{path_literal}'))"
        )

    def json_extract_document(
        self, column_sql: str, path: Tuple[str, ...], column_type: str
    ) -> str:
        """Return SQL reading the value at ``path`` as a JSON document.

        What a ``data_type: json`` entry of ``historize.json_columns`` holds:
        any JSON value — object, array or scalar — in the type
        ``dlt_type_to_native("json")`` names, and NULL when the path is
        missing, holds JSON ``null``, or the value isn't valid JSON. The
        expression's type must be that one whatever the column's own type,
        since the historized table is created from it and later runs compare
        the two.

        The default is the SQL-2016 ``JSON_QUERY``; each supported destination
        overrides it for the same reasons as :meth:`json_extract_text`.

        Args:
            column_sql: Already-quoted column reference holding the JSON.
            path: Object keys from the root.
            column_type: The column's catalog type.
        """
        return f"JSON_QUERY({column_sql}, '{self._json_path_literal(path)}')"

    def _json_path_literal(self, path: Tuple[str, ...]) -> str:
        """The JSONPath for object keys ``path``, escaped for a string literal.

        A key that isn't a plain identifier (``content-type``, ``zip code``,
        ``a.b``) is double-quoted, the form BigQuery and DuckDB share, with
        any ``"`` or ``\\`` inside it backslash-escaped; a plain key stays
        bare, so the common path reads as before.
        """
        return self.escape_string_literal("$" + "".join(map(_json_path_key, path)))

    def safe_cast(self, expression: str, dlt_type: str) -> str:
        """Return SQL casting ``expression`` to a dlt logical type, NULL on failure.

        A value that can't be converted becomes NULL instead of failing the
        query. Default is ``TRY_CAST``; destinations spelling it differently
        override.

        Args:
            expression: SQL expression to convert.
            dlt_type: dlt logical type (``text``, ``bigint``, ``timestamp``, …),
                mapped through :meth:`dlt_type_to_native`.
        """
        return f"TRY_CAST({expression} AS {self.dlt_type_to_native(dlt_type)})"

    def _render_sql_literal(self, value: Any) -> str:
        """Render a Python value as a SQL literal.

        Strings → escaped single-quoted.  Bools → TRUE/FALSE.  None → NULL.
        Numbers → str().  Lists/dicts not allowed (caller should expand IN).
        """
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, float)):
            return str(value)
        if isinstance(value, str):
            return f"'{self.escape_string_literal(value)}'"
        raise ValueError(
            f"Cannot render value {value!r} of type {type(value).__name__} as SQL literal"
        )

    def _render_path_literal(self, value: Any) -> str:
        """Render a value as a quoted SQL STRING for path-based comparisons.

        Mirrors ``filters._coerce_for_path``: booleans become lowercase
        ``'true'``/``'false'`` to match the JSON wire form, everything
        else goes through ``str()`` and is single-quoted.  Used only when
        ``spec.path`` is set, where the destination's JSON access always
        returns STRING.
        """
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            literal = "true" if value else "false"
        else:
            literal = str(value)
        return f"'{self.escape_string_literal(literal)}'"

    def _render_regex_match(self, col_sql: str, pattern: str) -> str:
        """Render a regex-match predicate.

        Default uses ANSI ``SIMILAR TO`` semantics — most destinations
        override (BigQuery: ``REGEXP_CONTAINS``, Databricks: ``RLIKE``).
        """
        return f"{col_sql} SIMILAR TO '{self.escape_string_literal(pattern)}'"

    def create_or_replace_view(
        self, schema: str, view_name: str, view_sql: str
    ) -> None:
        """Create or replace a SQL view.

        Base implementation uses ``CREATE OR REPLACE VIEW``.

        Args:
            schema: Schema containing the view.
            view_name: Name of the view.
            view_sql: SELECT statement for the view body.
        """
        full_view_id = self.get_full_table_id(schema, view_name)
        ddl = f"CREATE OR REPLACE VIEW {full_view_id} AS {view_sql}"
        self.execute_sql(ddl, schema)

    def reset_destination_state(self, pipeline_name: str, table_name: str) -> None:
        """Reset destination state by dropping tables and metadata.

        Called before pipeline execution when full_refresh=True.
        Removes all destination-side resources (tables, state, metadata) to enable fresh reload.
        Base implementation does nothing - destinations override to provide cleanup.

        Args:
            pipeline_name: Pipeline name for state cleanup
            table_name: Main table name to drop
        """
        pass

    # -------------------------------------------------------------------------
    # Native-load contract — override on BigQuery and Databricks
    # -------------------------------------------------------------------------

    def supports_native_load(self) -> bool:
        """Return True if destination implements native_load_chunk."""
        return False

    def supported_native_load_uri_schemes(self) -> set:
        """Return the set of URI schemes supported for native_load (e.g. {'gs', 's3'})."""
        return set()

    def native_load_uses_staging_schema(self) -> bool:
        """Return True if native_load stages data through a separate schema.

        BigQuery materializes external tables in a staging dataset before the
        INSERT, so that dataset must be created up front. Databricks COPY INTO
        loads straight into the target — no staging schema — so this defaults
        to False.
        """
        return False

    def native_load_chunk(self, spec: "NativeLoadSpec") -> "NativeLoadResult":
        """Load one chunk of source URIs directly into the warehouse.

        Raises:
            NotImplementedError: if the destination does not support native_load.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support native_load. "
            "Set adapter: dlt_saga.native_load only on bigquery or databricks destinations."
        )

    def native_load_max_files_per_chunk(self) -> Optional[int]:
        """Most source files one ``native_load_chunk`` call can take, or None.

        A ``load_batch_size`` above it is rejected when the pipeline is built,
        rather than failing partway through a load.
        """
        return None

    def supports_concurrent_native_load(self) -> bool:
        """Return True if ``native_load_chunk`` may run for several chunks at once.

        Concurrent chunks call ``native_load_chunk`` from separate threads, all
        appending to an existing target. A destination opts in only when its
        clients are safe to use that way and concurrent appends to one table
        don't conflict.
        """
        return False

    def supports_native_load_precount(self) -> bool:
        """Return True if this destination can count source rows before loading.

        Gates the ``min_rows`` guard on the native_load adapter. The guard has
        to know the row count *before* the load statement runs, because a
        ``replace`` load rewrites the target in a single
        ``CREATE OR REPLACE TABLE ... AS SELECT`` — once it has executed there
        is nothing left to protect.
        """
        return False

    def native_load_count_rows(self, spec: "NativeLoadSpec") -> int:
        """Count the rows the source files would contribute, without loading.

        Reads ``spec.source_uris`` and applies the same row filters the load
        would, so the number is what the target actually ends up holding after
        a ``replace`` — not merely what exists in the files.

        Only called when :meth:`supports_native_load_precount` is True.

        Databricks support is tracked in issue #494: ``COPY INTO`` reads the
        files directly, so it needs ``read_files()`` rather than the external
        table BigQuery counts over.

        Raises:
            NotImplementedError: if the destination cannot pre-count.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement native_load_count_rows"
        )

    def native_load_file_name_expr(self) -> str:
        """Return the SQL expression that yields the source file path for each row.

        BigQuery: ``_FILE_NAME``.
        Databricks: ``_metadata.file_path``.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement native_load_file_name_expr"
        )

    def parse_filename_timestamp_expr(
        self, file_name_expr: str, regex_literal: str, format_literal: str
    ) -> str:
        """Return a SQL expression that extracts a TIMESTAMP from a file path string.

        Returns NULL on regex miss — never falls back to CURRENT_TIMESTAMP().

        Args:
            file_name_expr: SQL expression for the file path (e.g. ``_FILE_NAME``).
            regex_literal: Already-escaped regex string with one capture group.
            format_literal: Already-escaped strftime format string.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement parse_filename_timestamp_expr"
        )

    def table_exists(self, dataset: str, table: str) -> bool:
        """Return True if the table exists in the given dataset."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement table_exists"
        )

    def table_has_rows(self, dataset: str, table: str) -> Optional[bool]:
        """Return whether *table* currently holds at least one row.

        Used to confirm a change-detection skip against reality: the skip
        assumes the target still holds what the last recorded load wrote, and
        an emptied or dropped table breaks that assumption silently.

        Returns:
            ``True`` if the table has rows, ``False`` if it exists but is empty
            or does not exist at all, and ``None`` when the answer could not be
            determined. Callers must treat ``None`` as "don't skip" — doing
            redundant work is recoverable, silently skipping is not.
        """
        try:
            if not self.table_exists(dataset, table):
                return False
            table_id = self.get_full_table_id(dataset, table)
            rows = list(self.execute_sql(f"SELECT 1 FROM {table_id} LIMIT 1", dataset))
            return len(rows) > 0
        except Exception as exc:
            logger.debug(
                "Could not determine whether %s.%s has rows: %s", dataset, table, exc
            )
            return None

    def list_tables(self, schema: str) -> List[str]:
        """Return every table name in ``schema``, or ``[]`` if it doesn't exist.

        Unlike :meth:`list_tables_by_pattern` this must **raise** on any error
        other than a missing schema. Its caller (the ``state:`` selectors)
        reads an empty listing as "nothing has been built here yet" and selects
        every pipeline in the schema, so a swallowed permission or network
        error would silently expand a run into a full re-ingest instead of
        failing.

        Args:
            schema: Schema/dataset to list.

        Returns:
            Table names as the destination stores them. Empty when the schema
            itself does not exist.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement list_tables"
        )

    def drop_table(self, dataset: str, table: str) -> None:
        """Drop a table; no-op if it does not exist."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement drop_table"
        )

    def list_table_columns(self, dataset: str, table: str) -> list:
        """Return [(column_name, sql_type), ...] for the given table."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement list_table_columns"
        )

    def add_column(self, dataset: str, table: str, column: str, type_name: str) -> None:
        """Add a column to an existing table."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement add_column"
        )

    def normalize_type_name(self, type_name: str) -> str:
        """Canonical spelling of a SQL type name, for comparing two of them.

        The catalog may spell a type differently from the DDL that created it
        (an alias, a long form). Two names normalizing equal denote the same
        type. The default folds case and whitespace; a destination with
        aliases overrides.
        """
        return " ".join(type_name.upper().split())

    # --- Nested column evolution -------------------------------------------
    #
    # A struct column that gained or lost a field is the nested form of a
    # table that gained or lost a column, and the historize layer takes both
    # in place rather than refusing them. That needs three dialect-specific
    # pieces: spelling a type tree back as DDL, reshaping a value from the
    # source's type to the target's (fields reordered to the target's order,
    # missing ones NULL), and widening a stored column to the merged type. A
    # destination that implements none keeps refusing nested changes.

    def supports_nested_evolution(self) -> bool:
        """Whether nested field additions/removals are reconciled in place."""
        return False

    def spell_column_type(self, column_type: "ColumnType") -> str:
        """The DDL spelling of a :class:`ColumnType` in this dialect."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement spell_column_type"
        )

    def reshape_expression(
        self,
        expr: str,
        source_type: Optional["ColumnType"],
        target_type: "ColumnType",
    ) -> str:
        """SQL turning *expr*, a value of *source_type*, into *target_type*.

        Struct fields come out in the target's order, a field the source lacks
        as a typed NULL, arrays element by element in their original order;
        ``None`` for *source_type* is a value the source does not have at all.
        Returns *expr* itself when the types already match. Scalars of
        different types are never reshaped — the caller refuses those.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement reshape_expression"
        )

    def widen_column_type(
        self,
        dataset: str,
        table: str,
        column: str,
        current: "ColumnType",
        widened: "ColumnType",
    ) -> None:
        """Give a stored column the fields *widened* adds to *current*.

        Existing values keep what they had; the new fields are NULL on them.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement widen_column_type"
        )

    # =========================================================================
    # Column / table description reconciliation
    #
    # dlt writes descriptions only when a column is created, so config edits
    # don't propagate to existing tables; and it emits none at all for some
    # destinations (e.g. DuckDB). Historized tables are built by saga SQL and
    # dlt never sees them. These primitives let saga reconcile declared
    # descriptions against the live table after each load, idempotently.
    # =========================================================================

    def supports_description_reconcile(self) -> bool:
        """Whether this destination can read/write column and table descriptions."""
        return False

    def get_column_descriptions(self, dataset: str, table: str) -> Dict[str, str]:
        """Return {column_name: description} for the table's columns.

        Columns without a description map to "" (not omitted), so the reconcile
        can tell "no description" from "column absent".
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement get_column_descriptions"
        )

    def set_column_descriptions(
        self, dataset: str, table: str, descriptions: Dict[str, str]
    ) -> None:
        """Set descriptions for the given columns (only those passed)."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement set_column_descriptions"
        )

    def get_table_description(self, dataset: str, table: str) -> Optional[str]:
        """Return the table's description, or None if unset."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement get_table_description"
        )

    def set_table_description(self, dataset: str, table: str, description: str) -> None:
        """Set the table's description."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement set_table_description"
        )

    def reconcile_descriptions(
        self,
        dataset: str,
        table: str,
        descriptions: Dict[str, str],
        table_description: Optional[str] = None,
    ) -> None:
        """Align stored column/table descriptions with the declared set.

        Idempotent: reads current state and writes only what changed, so an
        unchanged config emits no writes (steady state is one metadata read).

        Args:
            dataset: Target dataset / schema.
            table: Target table.
            descriptions: {column_name: desired_description}. Keys are normalized
                to dlt's snake_case before matching stored columns; entries for
                columns not present in the table are skipped (e.g. columns the
                historized table leaves out via exclude_columns).
            table_description: Desired table description, or None to leave the
                table description untouched.
        """
        if not self.supports_description_reconcile():
            return

        from dlt_saga.utility.naming import normalize_identifier

        if descriptions:
            desired = {
                normalize_identifier(col): (desc or "")
                for col, desc in descriptions.items()
            }
            current = self.get_column_descriptions(dataset, table)
            changed = {
                col: desc
                for col, desc in desired.items()
                if col in current and (current[col] or "") != desc
            }
            if changed:
                self.set_column_descriptions(dataset, table, changed)
                logger.debug(
                    "Reconciled %d column description(s) on %s.%s",
                    len(changed),
                    dataset,
                    table,
                )

        if table_description is not None:
            current_td = self.get_table_description(dataset, table) or ""
            if current_td != table_description:
                self.set_table_description(dataset, table, table_description)
                logger.debug("Reconciled table description on %s.%s", dataset, table)

    # =========================================================================
    # Table layout (partitioning / clustering) reconciliation
    #
    # ``CREATE TABLE IF NOT EXISTS`` never re-lays-out an existing table, so a
    # table created with one layout keeps it however the config changes. These
    # primitives let ``saga maintenance`` reconcile the clustering of saga's
    # internal bookkeeping tables and let the historize runner enforce an
    # explicit ``cluster_columns`` on its target after each run. Reconcile is
    # spec-only — no data rewrite; the warehouse re-clusters lazily in the
    # background. Partitioning is read-only here: it cannot be changed in place
    # on any supported destination, so callers can only report a mismatch.
    # =========================================================================

    def supports_clustering_reconcile(self) -> bool:
        """Whether this destination can read table layout and reconcile clustering."""
        return False

    def supports_clustering_on_partitioned_table(self) -> bool:
        """Whether clustering can be set in place on a table that is partitioned.

        Destinations where partitioning and clustering are mutually exclusive
        (Databricks) return ``False``; the reconcile then reports the mismatch
        instead of attempting an ALTER that would fail.
        """
        return True

    def get_table_layout(self, dataset: str, table: str) -> Optional["TableLayout"]:
        """Return the table's current partitioning and clustering.

        Returns ``None`` when the table does not exist, so callers can
        distinguish "unpartitioned and unclustered" from "not created yet".
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement get_table_layout"
        )

    def supports_log_compaction(self) -> bool:
        """Whether ``saga maintenance`` can compact this destination's logs.

        Log compaction is plain ``DELETE ... WHERE EXISTS`` against the internal
        status logs — standard SQL that every SQL destination with
        ``execute_sql`` supports (BigQuery, Databricks, DuckDB), so it defaults
        to ``True``. Override to ``False`` for a destination without correlated
        DELETE support.
        """
        return True

    def get_clustering_columns(self, dataset: str, table: str) -> Optional[list]:
        """Return the table's current clustering columns.

        Returns an empty list when the table exists but is not clustered, and
        ``None`` when the table does not exist — so callers can distinguish
        "not clustered" from "not created yet".
        """
        layout = self.get_table_layout(dataset, table)
        return None if layout is None else list(layout.cluster_columns)

    def set_clustering_columns(
        self, dataset: str, table: str, cluster_columns: list
    ) -> None:
        """Set the table's clustering to ``cluster_columns``; empty removes it."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement set_clustering_columns"
        )

    def reconcile_clustering(
        self, dataset: str, table: str, cluster_columns: list
    ) -> str:
        """Align a table's clustering with ``cluster_columns``, idempotently.

        Reads current clustering and writes only when it differs, so a
        reconciled table is a no-op on subsequent runs.

        Returns one of:
            ``"unsupported"`` — destination cannot reconcile clustering
            ``"absent"``      — table does not exist
            ``"unchanged"``   — clustering already matches (no write)
            ``"reconciled"``  — clustering was changed
        """
        if not self.supports_clustering_reconcile():
            return "unsupported"
        current = self.get_clustering_columns(dataset, table)
        if current is None:
            return "absent"
        if [c.lower() for c in current] == [c.lower() for c in cluster_columns]:
            return "unchanged"
        self.set_clustering_columns(dataset, table, cluster_columns)
        logger.debug(
            "Reconciled clustering on %s.%s: %s -> %s",
            dataset,
            table,
            current,
            cluster_columns,
        )
        return "reconciled"

    def execute_sql_with_job(self, sql: str, schema: Optional[str] = None) -> tuple:
        """Execute SQL and return (rows, job_id) for traceability."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement execute_sql_with_job"
        )

    def dlt_type_to_native(self, dlt_type: str) -> str:
        """Convert a dlt logical type (e.g. 'timestamp') to the destination's SQL type.

        Falls back to the input uppercased if not recognized, so native types
        like 'INT64' or 'FLOAT64' pass through unchanged.
        """
        return dlt_type.upper()

    def list_tables_by_pattern(
        self, dataset: str, pattern: str, min_age_hours: Optional[int] = None
    ) -> list:
        """Return table names matching a SQL LIKE pattern in the given dataset.

        When ``min_age_hours`` is set, only tables created at least that many
        hours ago are returned (used to avoid sweeping a concurrent run's live
        staging tables). Destinations without a metadata source return ``[]``.
        """
        return []

    def build_historize_create_table_sql(
        self,
        create_clause: str,
        target_table_id: str,
        select_body: str,
        hints: "MaterializationHints",
    ) -> str:
        """Build the CREATE TABLE DDL for a historize target table.

        Default produces a native CTAS with optional partition/cluster.
        BigQuery and Databricks override this to add format-specific clauses
        (Iceberg OPTIONS, USING DELTA, TBLPROPERTIES, etc.).

        Args:
            create_clause: ``CREATE OR REPLACE TABLE`` or ``CREATE TABLE IF NOT EXISTS``.
            target_table_id: Fully-qualified target table identifier.
            select_body: The ``SELECT ... FROM src WHERE FALSE`` body for CTAS.
            hints: Materialization hints (partition, cluster, format,
                source-table identity, SCD2 column names). Adding new
                hint fields means extending :class:`MaterializationHints`
                — the signature here stays stable.

        Returns:
            Complete DDL string ready for execution.
        """
        partition = (
            self.partition_ddl(hints.partition_column) if hints.partition_column else ""
        )
        cluster = (
            self.cluster_ddl(hints.cluster_columns) if hints.cluster_columns else ""
        )
        parts = [f"{create_clause} {target_table_id}"]
        if partition:
            parts.append(partition)
        if cluster:
            parts.append(cluster)
        parts.extend(["AS", select_body])
        return "\n".join(parts)


class AccessManager(ABC):
    """Abstract base class for destination-specific access management.

    Different destinations have different access control mechanisms:
    - BigQuery: IAM policies at table level
    - Snowflake: GRANT statements for roles
    - Postgres: GRANT statements for users

    The reconcile control flow — the per-table grant/revoke diff, the
    ``--dry-run`` gate, the run-level counter bumps, and the per-table
    logging — is shared and lives here as a template method
    (:meth:`manage_access_for_tables`). Subclasses supply only the
    vendor-specific pieces via the hooks below:

    - :meth:`parse_access_list` — config entries → typed principal buckets.
    - :meth:`current_principals` — principals currently granted on a table.
    - :meth:`apply_access_changes` — write the computed grant/revoke delta.
    - :meth:`_prime_current_grants` (optional) — batch-load current grants.
    - :meth:`_revocable` (optional) — restrict which principals may be revoked.

    ``current_principals`` and the desired set built from
    ``parse_access_list`` must use the *same* principal representation so the
    base can diff them directly (BigQuery: IAM member strings like
    ``user:email``; Databricks: bare principal names).
    """

    def manage_access_for_tables(
        self,
        table_ids: list[str],
        access_config: Optional[list[str]],
        revoke_extra: bool = True,
    ) -> None:
        """Reconcile read access for multiple tables against config.

        Template method: owns the guards, the per-table diff, the dry-run
        gate, the counters, and the logging. Errors are isolated per table so
        one failure doesn't abort the rest of the batch.

        Args:
            table_ids: List of table identifiers (format varies by destination)
            access_config: List of access entries (e.g., ["user:email@example.com"]).
                None means don't manage access; [] means revoke all managed access.
            revoke_extra: Whether to revoke managed principals not in access_config
        """
        if access_config is None:
            logger.debug("No access configuration provided, skipping access management")
            return
        if not isinstance(access_config, list):
            logger.warning("Access config must be a list, got %s", type(access_config))
            return

        desired = self._desired_principal_set(access_config)
        self._prime_current_grants(table_ids)

        for table_id in table_ids:
            try:
                self._reconcile_table(table_id, desired, revoke_extra)
            except Exception as e:
                logger.error("Failed to manage access for table %s: %s", table_id, e)
                # Count the failure so `saga update-access` exits non-zero —
                # a swallowed grant error must not read as success. Errors are
                # still isolated per table so the rest of the batch proceeds.
                from dlt_saga.utility.cli.context import get_execution_context

                get_execution_context().access_error_count += 1

    def _reconcile_table(
        self, table_id: str, desired: set[str], revoke_extra: bool
    ) -> None:
        """Grant/revoke the delta for a single table."""
        current = self.current_principals(table_id)
        to_grant = desired - current
        to_revoke = (self._revocable(current) - desired) if revoke_extra else set()
        if not (to_grant or to_revoke):
            return

        from dlt_saga.utility.cli.context import get_execution_context

        context = get_execution_context()
        # Honour --dry-run: skip the destructive write, but still bump the
        # counters and log the diff so the run summary reports what *would*
        # be applied. Per-line wording is identical in both modes.
        if not context.dry_run:
            self.apply_access_changes(table_id, to_grant, to_revoke)
        context.access_grants_applied += len(to_grant)
        context.access_revokes_applied += len(to_revoke)
        self._log_access_changes(table_id, to_grant, to_revoke)

    def _log_access_changes(
        self, table_id: str, to_grant: set[str], to_revoke: set[str]
    ) -> None:
        """Emit a per-table access-change summary (same wording in dry-run)."""
        lines = [f"Updated access for table {table_id}"]
        for principal in sorted(to_grant):
            lines.append(f"  + granted {principal}")
        for principal in sorted(to_revoke):
            lines.append(f"  - revoked {principal}")
        logger.info("\n".join(lines))

    def _desired_principal_set(self, access_config: list[str]) -> set[str]:
        """Flatten the parsed access list into the canonical set of principals.

        Unions every principal bucket returned by :meth:`parse_access_list`, so
        the result is in the same representation :meth:`current_principals`
        returns and can be diffed directly.
        """
        parsed = self.parse_access_list(access_config)
        return set().union(*parsed.values()) if parsed else set()

    def _prime_current_grants(self, table_ids: list[str]) -> None:
        """Optional pre-pass to batch-load current grants before the per-table loop.

        Default is a no-op. Destinations with a schema-wide metadata source
        (e.g. Databricks ``information_schema``) override this to fetch every
        table's grants in one query and cache them, so a batch update-access
        does one metadata read per schema instead of one per table.
        """
        return None

    def _revocable(self, current: set[str]) -> set[str]:
        """Subset of currently-granted principals eligible for revocation.

        Default: all of them. BigQuery overrides this to exclude special IAM
        members (owners, domains, project roles) that table-level access
        management must never touch.
        """
        return current

    @abstractmethod
    def current_principals(self, table_id: str) -> set[str]:
        """Return the principals that currently hold managed read access.

        Same representation as the desired set built from
        :meth:`parse_access_list`, so the base can diff them directly.
        """
        pass

    @abstractmethod
    def apply_access_changes(
        self, table_id: str, to_grant: set[str], to_revoke: set[str]
    ) -> None:
        """Apply the computed grant/revoke delta to a single table.

        Called only when there is a change and only outside dry-run — the base
        owns the dry-run gate, the counters, and the logging. Implementations
        should batch where the destination allows it (BigQuery applies both
        directions in a single ``set_iam_policy`` write).
        """
        pass

    @abstractmethod
    def parse_access_list(self, access_list: list[str]) -> dict[str, set[str]]:
        """Parse access list from config into structured format.

        Args:
            access_list: List of access strings from config

        Returns:
            Dict categorizing access by type (users, groups, serviceAccounts, etc.)
        """
        pass
