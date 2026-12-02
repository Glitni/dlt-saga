"""BigQuery destination implementation."""

import logging
import re
import threading
import time
from contextlib import contextmanager
from datetime import datetime
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterator, List, Optional, Tuple

from dlt_saga.destinations.base import TableLayout
from dlt_saga.destinations.bigquery.base import BigQueryBaseDestination
from dlt_saga.destinations.bigquery.config import BigQueryDestinationConfig
from dlt_saga.utility.gcp.dataset_labels import dataset_labels
from dlt_saga.utility.naming import normalize_identifier
from dlt_saga.utility.sql import looks_like_missing_table
from dlt_saga.utility.system_columns import HISTORIZE_SYSTEM_COLUMNS

if TYPE_CHECKING:
    from dlt_saga.destinations.base import MaterializationHints
    from dlt_saga.historize.column_types import ColumnType

logger = logging.getLogger(__name__)

# Retries for an INSERT that BigQuery aborted over a concurrent update to its
# table (e.g. a parallel native_load chunk adding a column), with backoff.
_CONFLICT_RETRIES = 3

# Transfer tables carry a full chunk of data, so they expire on their own if a
# crash skips the drop; well past any single load, since BigQuery jobs end at 6h.
_TRANSFER_TABLE_EXPIRATION_HOURS = 24
_CONFLICT_BACKOFF_SECONDS = 2.0

_TARGET_COLUMN_LOCKS: Dict[str, threading.Lock] = {}
_TARGET_COLUMN_LOCKS_GUARD = threading.Lock()


def _aborted_by_concurrent_update(job: Any) -> bool:
    """True when ``job`` finished and BigQuery reports a concurrent-update abort.

    Only a job BigQuery has finished counts: a failed DML statement commits
    nothing, so running it again is safe. A transport error says nothing about
    whether the job committed, so it never qualifies.
    """
    if job.state != "DONE" or not job.error_result:
        return False
    return "concurrent update" in str(job.error_result.get("message", "")).lower()


def _target_columns_lock(target_id: str) -> threading.Lock:
    """Return the lock serializing native_load column reconciliation on a target.

    Concurrent chunks each compare the external table's columns with the
    target's and add the missing ones; two chunks seeing the same new column
    would both ALTER, and the second would fail on a column that now exists.
    """
    with _TARGET_COLUMN_LOCKS_GUARD:
        return _TARGET_COLUMN_LOCKS.setdefault(target_id, threading.Lock())


def _normalize_ext_cols(
    ext_cols: List[Tuple[str, str]], spec: Any
) -> List[Tuple[str, str, str, str]]:
    """Return (raw, norm, detected_type, target_type) for each source column.

    norm = snake_case(raw) always (column names are always normalized).
    target_type = spec.column_hints.get(normalized_key, detected_type).
    Hint lookup always uses the normalized key so config key format doesn't matter.
    """
    result = []
    for raw, detected in ext_cols:
        norm = normalize_identifier(raw)
        target = spec.column_hints.get(norm.lower(), detected)
        result.append((raw, norm, detected, target))
    return result


def _fmt_col_select(
    raw: str, norm: str, detected: str, target: str, quote: Callable[[str], str]
) -> str:
    """Build the SELECT expression for one source column.

    Emits SAFE_CAST when the target type differs from detected.
    Adds an AS alias when the name changes (normalization or cast).
    """
    cast_needed = target.upper() != detected.upper()
    inner = f"SAFE_CAST({quote(raw)} AS {target})" if cast_needed else quote(raw)
    alias_needed = cast_needed or (raw != norm)
    return f"{inner} AS {quote(norm)}" if alias_needed else inner


class BigQueryDestination(BigQueryBaseDestination):
    """BigQuery destination implementation.

    Supports both native BigQuery tables and BigLake Iceberg tables.
    Table format is controlled by config.table_format:
    - "native": Standard BigQuery tables (default)
    - "iceberg": BigLake Iceberg tables with Parquet storage

    Provides functionality including:
    - dlt BigQuery destination creation
    - Partitioning and clustering hints
    - IAM-based access management
    - Client pooling
    - Iceberg table creation and management
    """

    config: BigQueryDestinationConfig  # Type narrowing for mypy

    def __init__(self, config: BigQueryDestinationConfig):
        """Initialize BigQuery destination.

        Args:
            config: BigQuery-specific configuration
        """
        from dlt_saga.utility.optional_deps import require_optional

        require_optional("google.cloud.bigquery", "BigQuery destination")
        super().__init__(config)
        self._access_manager: Optional[Any] = None
        self._client_pool: Optional[Any] = None

    def _get_bigquery_destination_kwargs(self) -> dict:
        """Get BigQuery destination kwargs.

        For Iceberg tables, adds max_table_nesting=0 to flatten nested structures
        since Iceberg doesn't support JSON type.

        Returns:
            Dictionary of additional kwargs
        """
        if self.config.table_format == "iceberg":
            return {"max_table_nesting": 0}
        return {}

    def apply_hints(self, resource: Any, **hints) -> Any:
        """Apply hints to a dlt resource.

        For native tables: Uses bigquery_adapter
        For Iceberg tables: Stores hints for use during table creation

        Supported hints:
        - table_description: Table description
        - partition_column: Column to partition by (typically a date/timestamp)
        - cluster_columns: List of columns to cluster by

        Column names in partition_column and cluster_columns are normalized
        to match dlt's snake_case convention (e.g. "OrderItem_ID" -> "order_item_id").
        This may produce harmless dlt "collides with other column" warnings since
        dlt also normalizes the original column names internally.

        Unknown hints are silently ignored, making this method generic
        and compatible with destination-agnostic pipeline code.

        Args:
            resource: dlt resource to apply hints to
            **hints: Destination hints dictionary

        Returns:
            Resource (wrapped with adapter for native, stored hints for Iceberg)
        """
        # Normalize column name references to match dlt's snake_case convention
        if "partition_column" in hints and hints["partition_column"]:
            hints["partition_column"] = normalize_identifier(hints["partition_column"])
        if "cluster_columns" in hints and hints["cluster_columns"]:
            hints["cluster_columns"] = [
                normalize_identifier(c) for c in hints["cluster_columns"]
            ]

        if hints.get("insert_api"):
            logger.warning(
                "insert_api='%s' is only supported on the Databricks destination; "
                "ignoring on BigQuery.",
                hints["insert_api"],
            )

        if self.config.table_format == "iceberg":
            return self._apply_iceberg_hints(resource, hints)
        return self._apply_native_hints(resource, hints)

    def _apply_iceberg_hints(self, resource: Any, hints: dict) -> Any:
        """Store hints for Iceberg table creation during run_pipeline."""
        if not hasattr(resource, "_biglake_hints"):
            resource._biglake_hints = {}

        resource._biglake_hints.update(hints)

        if "partition_column" in hints:
            logger.debug(
                f"Partition hint for {resource.name}: {hints['partition_column']}"
            )
        if "cluster_columns" in hints:
            logger.debug(
                f"Cluster hint for {resource.name}: {hints['cluster_columns']}"
            )

        return resource

    def _apply_native_hints(self, resource: Any, hints: dict) -> Any:
        """Apply hints via bigquery_adapter for native BigQuery tables."""
        from dlt.destinations.adapters import bigquery_adapter

        adapter_args = {}

        if "table_description" in hints and hints["table_description"]:
            adapter_args["table_description"] = hints["table_description"]

        if "partition_column" in hints and hints["partition_column"]:
            adapter_args["partition"] = hints["partition_column"]

        if "cluster_columns" in hints and hints["cluster_columns"]:
            adapter_args["cluster"] = hints["cluster_columns"]

        # partition_expiration_days is a destination-level setting carried by
        # BigQueryDestinationConfig and applies to any partitioned table dlt
        # creates for this pipeline. dlt's bigquery_adapter honors it on CREATE
        # only — changes to an existing table are not propagated by dlt and
        # require a separate ALTER (tracked as a follow-up).
        if (
            self.config.partition_expiration_days is not None
            and "partition_column" in hints
            and hints["partition_column"]
        ):
            adapter_args["partition_expiration_days"] = (
                self.config.partition_expiration_days
            )

        if adapter_args:
            logger.debug(f"Applying BigQuery adapter with args: {adapter_args}")
            return bigquery_adapter(resource, **adapter_args)

        return resource

    def get_client_pool(self) -> Any:
        """Get BigQuery client pool for executing queries.

        Lazily initializes the client pool on first access.

        Returns:
            BigQuery client pool singleton
        """
        if self._client_pool is None:
            from dlt_saga.utility.gcp.client_pool import bigquery_pool

            self._client_pool = bigquery_pool

        return self._client_pool

    def _client(self, location: Optional[str] = None) -> Any:
        """Return a pooled BigQuery client for this destination's job project.

        Reuses a per-thread client (via the pool) instead of paying credential
        resolution + HTTP session setup on every ``execute_sql`` / metadata call;
        a single historize run issues dozens.

        ``location`` overrides the default query-job region — needed for the
        cross-cloud (BigQuery Omni) native_load path, where statements that read
        an S3 external table must run in the Omni region (e.g. aws-eu-west-1)
        while the rest of the run stays in ``self.config.location``.
        """
        return self.get_client_pool().get_client(
            self.config.job_project_id, location or self.config.location
        )

    @classmethod
    def prepare_for_execution(cls, pipeline_configs: list[Any]) -> None:
        """Pre-create all unique datasets needed by the pipelines.

        Extends base implementation to also create staging datasets that
        BigQuery uses for merge/replace operations.

        Args:
            pipeline_configs: List of PipelineConfig objects that will be executed
        """
        from dlt_saga.utility.cli.context import get_execution_context

        context = get_execution_context()

        # Collect all unique (project, location, dataset_name, schema_access) combinations
        datasets_to_create = set()

        for config in pipeline_configs:
            # Get values using same logic as BasePipeline
            project = context.get_database() or config.config_dict.get("gcp_project_id")
            location = context.get_location() or config.config_dict.get(
                "location", "EU"
            )
            # schema_name is already resolved by ConfigSource during discovery
            dataset_name = config.schema_name
            schema_access = config.config_dict.get("schema_access")

            if project and dataset_name:
                # Add main dataset
                datasets_to_create.add(
                    (
                        project,
                        location,
                        dataset_name,
                        tuple(schema_access) if schema_access else None,
                    )
                )

                # Add staging dataset (DLT creates this for merge/replace operations)
                staging_dataset_name = f"{dataset_name}_staging"
                datasets_to_create.add(
                    (
                        project,
                        location,
                        staging_dataset_name,
                        tuple(schema_access) if schema_access else None,
                    )
                )

        # Create all unique datasets
        if datasets_to_create:
            from dlt_saga.utility.gcp.client_pool import bigquery_pool

            # Use billing_project for the client (job execution), falling back to data project
            billing_project = None
            if context.profile_target:
                billing_project = context.profile_target.billing_project
            first = next(iter(datasets_to_create))
            client_project = billing_project or first[0]
            client = bigquery_pool.get_client(client_project, first[1])

            for (
                project,
                location,
                dataset_name,
                schema_access_tuple,
            ) in datasets_to_create:
                schema_access = (
                    list(schema_access_tuple) if schema_access_tuple else None
                )

                # A failed sync stays uncached so the pipeline's own sync retries it
                if cls._sync_dataset_and_access_static(
                    project_id=project,
                    location=location,
                    dataset_name=dataset_name,
                    schema_access=schema_access,
                    client=client,
                ):
                    cls._synced_datasets.add((project, dataset_name))

    def run_pipeline(self, pipeline: Any, data: Any, guard: Any = None) -> Any:
        """Run pipeline, ensuring datasets exist first to prevent race conditions.

        For native tables: Ensures datasets exist
        For Iceberg tables: Pre-creates minimal Iceberg table structure

        Args:
            pipeline: dlt Pipeline instance
            data: Data to load
            guard: Optional row-count guard enforced before the load step.

        Returns:
            LoadInfo from the run
        """
        if self.config.table_format == "iceberg":
            # Ensure dataset exists
            dataset_name = pipeline.dataset_name
            if dataset_name:
                self.sync_dataset_and_access(dataset_name)

            # Check if this is a data table (not a dlt system table)
            table_name = None
            if hasattr(data, "name"):
                table_name = data.name

            from dlt_saga.project_config import get_load_info_table_name

            is_data_table = table_name and not (
                table_name.startswith("_dlt_")
                or table_name == get_load_info_table_name()
            )

            # Pre-create Iceberg table for data tables
            if is_data_table:
                hints = getattr(data, "_biglake_hints", {})

                # Extract NOT NULL columns from dlt resource schema.
                # BigQuery Iceberg doesn't allow adding NOT NULL fields via
                # schema evolution, so any column dlt will write as NOT NULL
                # must exist at CREATE TABLE time. dlt marks primary_key and
                # merge_key columns as nullable: false.
                not_null_columns = None
                columns = None
                if hasattr(data, "compute_table_schema"):
                    schema_columns = data.compute_table_schema().get("columns", {})
                    not_null_columns = [
                        name
                        for name, col in schema_columns.items()
                        if col.get("nullable") is False
                    ]
                    if not_null_columns:
                        columns = schema_columns

                self._create_iceberg_table_if_not_exists(
                    table_name,
                    partition_column=hints.get("partition_column"),
                    cluster_columns=hints.get("cluster_columns"),
                    not_null_columns=not_null_columns,
                    columns=columns,
                )

            # Let dlt handle all loading
            return self.execute_dlt_run(pipeline, data, guard)
        else:
            # Native BigQuery tables
            # Sync main dataset and access controls before running pipeline
            # This prevents race conditions in parallel execution
            self.sync_dataset_and_access(pipeline.dataset_name)

            # DLT also creates a staging dataset - sync it too
            staging_dataset_name = f"{pipeline.dataset_name}_staging"
            self.sync_dataset_and_access(staging_dataset_name)

            # Now run pipeline normally - datasets are guaranteed to exist
            return self.execute_dlt_run(pipeline, data, guard)

    def save_load_info(
        self, schema_name: str, records: list[dict], pipeline: Any = None
    ) -> None:
        """Save load info records via DML INSERT.

        Uses parameterized DML INSERT instead of streaming inserts to avoid
        BigQuery streaming buffer limitations (rows in the streaming buffer
        cannot be targeted by UPDATE/DELETE, which breaks --full-refresh).

        Creates the _saga_load_info table on first use.

        Args:
            schema_name: Target schema (BigQuery dataset) name
            records: List of flat dicts to insert into _saga_load_info
            pipeline: Unused (kept for interface compatibility)
        """
        from google.cloud.exceptions import NotFound

        if not records:
            return

        # Serialize datetime/pendulum objects to ISO strings for JSON transport
        from datetime import datetime

        serialized = []
        for record in records:
            row = {}
            for k, v in record.items():
                row[k] = v.isoformat() if isinstance(v, datetime) else v
            serialized.append(row)

        from dlt_saga.project_config import get_load_info_table_name

        table_id = (
            f"{self.config.project_id}.{schema_name}.{get_load_info_table_name()}"
        )
        client = self._client()

        try:
            self._insert_load_info_dml(client, table_id, serialized)
        except NotFound:
            # Table doesn't exist yet — create it, then retry
            logger.debug("Load info table not found, creating it")
            ddl = f"""
                CREATE TABLE IF NOT EXISTS `{table_id}` (
                    pipeline_name STRING,
                    destination_name STRING,
                    destination_type STRING,
                    dataset_name STRING,
                    table_name STRING,
                    row_count INT64,
                    started_at TIMESTAMP,
                    finished_at TIMESTAMP,
                    first_run BOOL,
                    saved_at STRING,
                    _dlt_load_id STRING NOT NULL,
                    _dlt_id STRING NOT NULL
                )
            """
            client.query(ddl).result()

            self._insert_load_info_dml(client, table_id, serialized)

    @staticmethod
    def _insert_load_info_dml(client: Any, table_id: str, rows: list[dict]) -> None:
        """Insert load info records via DML query.

        Generates unique _dlt_load_id and _dlt_id values for each row since
        dlt adds these as required NOT NULL columns to the table schema.
        """
        import uuid

        from google.cloud import bigquery

        columns = [
            "pipeline_name",
            "destination_name",
            "destination_type",
            "dataset_name",
            "table_name",
            "row_count",
            "started_at",
            "finished_at",
            "first_run",
            "saved_at",
            "_dlt_load_id",
            "_dlt_id",
        ]
        col_names = ", ".join(columns)

        param_types = {
            "row_count": "INT64",
            "first_run": "BOOL",
            "started_at": "TIMESTAMP",
            "finished_at": "TIMESTAMP",
        }

        # One multi-row INSERT (a VALUES tuple per row, parameters suffixed by row
        # index) instead of one DML job per row — a run loading N tables issued N
        # jobs, each paying job-submission latency.
        load_id = str(uuid.uuid4())
        value_tuples: list[str] = []
        params: list[Any] = []
        for i, row in enumerate(rows):
            row["_dlt_load_id"] = load_id
            row["_dlt_id"] = str(uuid.uuid4())
            value_tuples.append(", ".join(f"@{c}_{i}" for c in columns))
            params.extend(
                bigquery.ScalarQueryParameter(
                    f"{c}_{i}", param_types.get(c, "STRING"), row.get(c)
                )
                for c in columns
            )

        values_sql = ", ".join(f"({t})" for t in value_tuples)
        insert_sql = f"INSERT INTO `{table_id}` ({col_names}) VALUES {values_sql}"
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        client.query(insert_sql, job_config=job_config).result()

    def get_last_load_timestamp(
        self, schema_name: str, pipeline_name: str, table_name: str
    ) -> Optional[datetime]:
        """Get the timestamp of the last successful load that had data."""
        from google.cloud import bigquery

        from dlt_saga.project_config import get_load_info_table_name

        try:
            client = self._client()
            query = f"""
                SELECT MAX(started_at) as started_at
                FROM `{self.config.project_id}.{schema_name}.{get_load_info_table_name()}`
                WHERE pipeline_name = @pipeline_name
                AND table_name = @table_name
                AND row_count > 0
            """
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter(
                        "pipeline_name", "STRING", pipeline_name
                    ),
                    bigquery.ScalarQueryParameter("table_name", "STRING", table_name),
                ]
            )
            results = list(client.query(query, job_config=job_config).result())
            if results and results[0].started_at:
                return results[0].started_at
            return None
        except Exception as e:
            # A missing load-info table means the first run — return None. Any
            # other error (permission, network) must propagate: swallowing it as
            # "no last load" would silently re-extract the entire history.
            if looks_like_missing_table(e):
                return None
            raise

    def get_max_column_value(self, table_id: str, column: str) -> Any:
        """Get the maximum value of a column in a BigQuery table."""

        try:
            client = self._client()
            query = f"SELECT MAX(`{column}`) as max_value FROM `{table_id}`"
            results = list(client.query(query).result())
            if results and results[0].max_value is not None:
                return results[0].max_value
            return None
        except Exception as e:
            # A missing target table means the first run — return None. Any other
            # error must propagate: swallowing it as "no watermark" would silently
            # re-extract from scratch (or duplicate rows) on an incremental run.
            if looks_like_missing_table(e):
                return None
            raise

    def execute_sql(
        self,
        sql: str,
        schema_name: Optional[str] = None,
        location: Optional[str] = None,
    ) -> Any:
        """Execute a SQL statement against BigQuery.

        Args:
            sql: SQL statement to execute
            schema_name: Optional default schema (BigQuery dataset) for
                unqualified table references
            location: Optional query-job region override (cross-cloud native_load).

        Returns:
            BigQuery RowIterator with query results
        """
        from google.cloud import bigquery

        client = self._client(location)

        job_config = bigquery.QueryJobConfig()
        if schema_name:
            job_config.default_dataset = f"{self.config.project_id}.{schema_name}"

        logger.debug(f"Executing SQL ({len(sql)} chars) in schema={schema_name}")
        # No client-side timeout: result() waits for the job to complete server-side
        # (bounded by BigQuery's own job timeout). The old hard 120s wait killed long
        # historize MERGEs client-side while the job kept running server-side, so saga
        # recorded failure for a statement that then committed — a partial-failure hazard.
        return client.query(sql, job_config=job_config).result()

    def execute_dml(self, sql: str, schema_name: Optional[str] = None) -> int:
        from google.cloud import bigquery

        job_config = bigquery.QueryJobConfig()
        if schema_name:
            job_config.default_dataset = f"{self.config.project_id}.{schema_name}"

        logger.debug(f"Executing DML ({len(sql)} chars) in schema={schema_name}")
        job = self._client(None).query(sql, job_config=job_config)
        # No client-side timeout, for the same reason as execute_sql.
        job.result()
        return int(job.num_dml_affected_rows or 0)

    # -------------------------------------------------------------------------
    # SQL dialect overrides
    # -------------------------------------------------------------------------

    def quote_identifier(self, name: str) -> str:
        # GoogleSQL uses C-style backslash escapes inside backtick-quoted
        # identifiers. Escape backslash first (so we don't re-escape the
        # sequences we add), then the backtick delimiter, so a column name
        # containing a backtick can't break out of the identifier.
        escaped = name.replace("\\", "\\\\").replace("`", "\\`")
        return f"`{escaped}`"

    def get_full_table_id(
        self, schema: str, table: str, database: Optional[str] = None
    ) -> str:
        return f"`{database or self.config.project_id}.{schema}.{table}`"

    def timestamp_n_days_ago(self, days: int) -> str:
        return f"TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {days} DAY)"

    def hash_expression(self, columns: list[str]) -> str:
        # Quoted so a reserved-word column (``end``, ``interval``) parses; the
        # STRUCT field names, and so the JSON and the hash, are unchanged.
        cols = ", ".join(self.quote_identifier(c) for c in columns)
        return f"FARM_FINGERPRINT(TO_JSON_STRING(STRUCT({cols})))"

    def escape_string_literal(self, value: str) -> str:
        # GoogleSQL rejects '' inside a single-quoted literal and uses C-style
        # backslash escapes instead (see base helper).
        return self._backslash_escape_string_literal(value)

    def parse_json_expression(self, value_expr: str) -> str:
        return f"PARSE_JSON({value_expr})"

    def partition_ddl(self, column: str, col_type: Optional[str] = None) -> str:
        col = self.quote_identifier(column)
        if col_type and col_type.upper() == "DATE":
            return f"PARTITION BY {col}"
        return f"PARTITION BY DATE({col})"

    def cluster_ddl(self, columns: list[str]) -> str:
        if not columns:
            return ""
        cols = ", ".join(self.quote_identifier(c) for c in columns)
        return f"CLUSTER BY {cols}"

    def _render_regex_match(self, col_sql: str, pattern: str) -> str:
        # Normal (non-raw) literal + backslash escaping: the parser unescapes
        # ``\\d`` back to ``\d`` for the regex engine, so this preserves regex
        # metacharacters while remaining safe for quotes — unlike a raw ``r'...'``
        # literal, which cannot contain the delimiter quote.
        return f"REGEXP_CONTAINS({col_sql}, '{self.escape_string_literal(pattern)}')"

    def type_name(self, logical_type: str) -> str:
        type_map = {
            "string": "STRING",
            "int64": "INT64",
            "bool": "BOOL",
            "timestamp": "TIMESTAMP",
        }
        return type_map.get(logical_type, logical_type.upper())

    def temporal_literal_keyword(self, column_type: str) -> Optional[str]:
        if self.normalize_type_name(column_type) == "DATETIME":
            return "DATETIME"
        return super().temporal_literal_keyword(column_type)

    def safe_cast(self, expression: str, dlt_type: str) -> str:
        return f"SAFE_CAST({expression} AS {self.dlt_type_to_native(dlt_type)})"

    def json_extract_text(
        self, column_sql: str, path: Tuple[str, ...], column_type: str
    ) -> str:
        # JSON_VALUE reads a JSON column and a JSON string alike but drops an
        # object or array; JSON_QUERY keeps one, in the input's own type — a
        # JSON value from a JSON column (JSON null included, which JSON_TYPE
        # tells apart), the text from a string column ('null' for JSON null).
        path_literal = self._json_path_literal(path)
        scalar = f"JSON_VALUE({column_sql}, '{path_literal}')"
        document = f"JSON_QUERY({column_sql}, '{path_literal}')"
        if self._is_json_typed(column_type):
            return (
                f"CASE WHEN JSON_TYPE({document}) IN ('object', 'array') "
                f"THEN TO_JSON_STRING({document}) ELSE {scalar} END"
            )
        return f"COALESCE({scalar}, NULLIF({document}, 'null'))"

    def json_extract_document(
        self, column_sql: str, path: Tuple[str, ...], column_type: str
    ) -> str:
        # JSON_QUERY of a string column is the document's text, parsed here so
        # the column is JSON whatever the source holds it as. Numbers too wide
        # for the JSON type are rounded rather than failing the parse.
        document = f"JSON_QUERY({column_sql}, '{self._json_path_literal(path)}')"
        if self._is_json_typed(column_type):
            return f"CASE WHEN JSON_TYPE({document}) = 'null' THEN NULL ELSE {document} END"
        return (
            f"SAFE.PARSE_JSON(NULLIF({document}, 'null'), wide_number_mode => 'round')"
        )

    def json_array_first(
        self,
        column_sql: str,
        path: Tuple[str, ...],
        element: str,
        predicate_sql: str,
        value_sql: str,
    ) -> str:
        # JSON_QUERY_ARRAY keeps the input's type per element (JSON from a JSON
        # column, JSON text from a string) and is NULL for anything but an
        # array, which UNNEST reads as no rows.
        array = f"JSON_QUERY_ARRAY({column_sql}, '{self._json_path_literal(path)}')"
        position = f"{element}_pos"
        return (
            f"(SELECT {value_sql} FROM UNNEST({array}) AS {element} "
            f"WITH OFFSET AS {position} WHERE {predicate_sql} "
            f"ORDER BY {position} LIMIT 1)"
        )

    def _is_json_typed(self, column_type: str) -> bool:
        return self.normalize_type_name(column_type) == "JSON"

    def ensure_schema_exists(self, schema: str) -> None:
        """Ensure a BigQuery dataset exists, creating it with the configured location.

        Race-safe: only a genuine ``NotFound`` triggers creation, so a
        permission/network error on the existence check propagates instead of
        being misread as "missing" (which would attempt a doomed create). The
        create uses ``exists_ok=True`` and swallows ``Conflict`` so parallel
        runs racing to create the same dataset don't fail.
        """
        from google.api_core.exceptions import Conflict
        from google.cloud import bigquery
        from google.cloud.exceptions import NotFound

        client = self._client()
        dataset_ref = bigquery.DatasetReference(self.config.project_id, schema)
        try:
            client.get_dataset(dataset_ref)
            return
        except NotFound:
            pass

        dataset = bigquery.Dataset(dataset_ref)
        dataset.location = self.config.location
        dataset.labels = dataset_labels()
        try:
            client.create_dataset(dataset, exists_ok=True)
        except Conflict:
            logger.debug(f"Dataset {schema} created by another process")

    def sync_table_options(self, dataset: str, table: str) -> None:
        """Reconcile partition_expiration_days against an existing BigQuery table.

        dlt's bigquery_adapter only honors partition_expiration_days on table
        creation; subsequent changes require an explicit ALTER. This method
        bridges that gap: it compares the declared value against the table's
        current ``time_partitioning.expiration_ms`` and updates it when they
        differ. Setting the config to ``None`` clears the expiration.

        Idempotent — no API call beyond ``get_table`` when nothing needs to
        change. Silently no-ops on Iceberg tables (which don't expose
        ``time_partitioning``) and when the target table doesn't exist yet
        (the CREATE-time path covers first runs).

        Args:
            dataset: BigQuery dataset name.
            table: BigQuery table name.
        """
        if self.config.table_format == "iceberg":
            return

        from google.cloud.exceptions import NotFound

        client = self._client()
        table_ref = f"{self.config.project_id}.{dataset}.{table}"

        try:
            tbl = client.get_table(table_ref)
        except NotFound:
            return

        desired_days = self.config.partition_expiration_days
        desired_ms = desired_days * 86_400_000 if desired_days else None

        if tbl.time_partitioning is None:
            if desired_days is not None:
                logger.warning(
                    "partition_expiration_days=%s declared on %s.%s, but the "
                    "table is not partitioned; skipping ALTER.",
                    desired_days,
                    dataset,
                    table,
                )
            return

        current_ms = tbl.time_partitioning.expiration_ms
        if current_ms == desired_ms:
            return

        tbl.time_partitioning.expiration_ms = desired_ms
        client.update_table(tbl, ["time_partitioning"])
        logger.info(
            "Updated partition_expiration_days on %s.%s: %s → %s (days: %s → %s)",
            dataset,
            table,
            current_ms,
            desired_ms,
            (current_ms // 86_400_000) if current_ms else None,
            desired_days,
        )

    # supports_transactions() is intentionally not overridden (returns False).
    # BigQuery supports BEGIN TRANSACTION / COMMIT at the SQL level, but
    # execute_sql() creates a separate query job per call, so transaction
    # state does not persist across calls.  The clone-and-swap pattern in
    # the partial-refresh runner protects the live table regardless.

    # System columns never written to the historize target table. Bound to the
    # shared definition so this DDL path and the CTAS path in
    # ``historize.sql`` cannot disagree about a target's shape.
    _HISTORIZE_EXCLUDE_COLS = HISTORIZE_SYSTEM_COLUMNS

    def build_historize_create_table_sql(
        self,
        create_clause: str,
        target_table_id: str,
        select_body: str,
        hints: "MaterializationHints",
    ) -> str:
        """Build CREATE TABLE DDL for a BigQuery historize target table.

        Native: standard CTAS with optional PARTITION BY / CLUSTER BY.
        Iceberg: explicit column definitions + BigLake OPTIONS (CTAS not supported
        for managed Iceberg tables with OPTIONS in the same statement).
        """
        if hints.table_format != "iceberg":
            return super().build_historize_create_table_sql(
                create_clause, target_table_id, select_body, hints
            )

        # BigQuery Iceberg: explicit CREATE TABLE (no CTAS)
        if not self.config.storage_path:
            raise ValueError(
                "storage_path is required for BigQuery Iceberg historize tables. "
                "Configure it in the profile or profile.historize.storage_path."
            )
        target_dataset = hints.schema or self.config.dataset_name or ""
        storage_uri = self._resolve_storage_uri(
            target_dataset, hints.table_name, layer="historize"
        )

        # Fetch source column names + types for explicit column definitions
        ts_type = self.type_name("timestamp")
        bool_type = self.type_name("bool")

        # Also exclude the configured SCD2 names so a source column with the same
        # name as a renamed SCD2 column doesn't collide with the explicit
        # definition added below (duplicate column → BigQuery rejects the DDL).
        system_cols = [
            (hints.valid_from_column, ts_type),
            (hints.valid_to_column, ts_type),
            (hints.is_deleted_column, bool_type),
        ]
        system_cols = [(name, typ) for name, typ in system_cols if name]
        excludes = self._HISTORIZE_EXCLUDE_COLS | {name for name, _ in system_cols}
        col_defs: List[str] = []
        if hints.source_schema and hints.source_table:
            src_db = hints.source_database or self.config.project_id
            cols_sql = self.columns_query(
                src_db, hints.source_schema, hints.source_table
            )
            rows = self.execute_sql(cols_sql)
            for row in rows:
                if row.column_name not in excludes:
                    col_defs.append(f"  `{row.column_name}` {row.data_type}")
        col_defs.extend(f"  `{name}` {typ}" for name, typ in hints.derived_columns)

        col_defs.extend(f"  `{name}` {typ}" for name, typ in system_cols)

        parts = [f"CREATE TABLE IF NOT EXISTS {target_table_id} ("]
        parts.append(",\n".join(col_defs))
        parts.append(")")

        if hints.partition_column:
            parts.append(self.partition_ddl(hints.partition_column))
        if hints.cluster_columns:
            parts.append(self.cluster_ddl(hints.cluster_columns))

        parts.extend(
            [
                "WITH CONNECTION DEFAULT",
                "OPTIONS (",
                "  file_format = 'PARQUET',",
                "  table_format = 'ICEBERG',",
                f"  storage_uri = '{storage_uri}'",
                ")",
            ]
        )
        return "\n".join(parts)

    def clone_table(self, source_table_id: str, target_table_id: str) -> None:
        """Create a zero-copy BigQuery clone of source_table as target_table."""
        sql = f"CREATE TABLE {target_table_id} CLONE {source_table_id}"
        self.execute_sql(sql)

    def rename_table(self, table_id: str, new_table_id: str) -> None:
        """Rename a BigQuery table using ALTER TABLE ... RENAME TO.

        BigQuery's RENAME TO clause takes only the new table name — no project
        or dataset prefix. Extracts the name from the fully-qualified new_table_id.
        """
        new_name = new_table_id.strip("`").split(".")[-1]
        sql = f"ALTER TABLE {table_id} RENAME TO `{new_name}`"
        self.execute_sql(sql)

    def columns_query(self, database: str, schema: str, table: str) -> str:
        safe_table = self.escape_string_literal(table)
        # is_hidden = 'NO' keeps pseudo-columns out of the result. An
        # ingestion-time partitioned table lists _PARTITIONTIME/_PARTITIONDATE
        # here; discovered as data columns they make BigQuery reject the
        # generated DDL outright (_PARTITION is a reserved field-name prefix),
        # and a per-row ingestion timestamp in the change-detection hash would
        # open a new SCD2 version for every row on every run.
        return f"""
            SELECT column_name, data_type
            FROM `{database}.{schema}.INFORMATION_SCHEMA.COLUMNS`
            WHERE table_name = '{safe_table}'
              AND is_hidden = 'NO'
            ORDER BY ordinal_position
        """

    # Field-name prefixes BigQuery reserves for pseudo-columns and internal
    # names; a real column can never carry one, so a config naming one is
    # always referring to a pseudo-column. Quoted verbatim from the error
    # BigQuery raises when such a name reaches DDL.
    _PSEUDO_COLUMN_PREFIXES = (
        "_partition",
        "_table_",
        "_file_",
        "_row_timestamp",
        "__root__",
        "_colidentifier",
        "__dremel_pk_merged_struct_",
    )

    def is_pseudo_column(self, name: str) -> bool:
        lowered = name.lower()
        return lowered.startswith(self._PSEUDO_COLUMN_PREFIXES)

    def reset_destination_state(self, pipeline_name: str, table_name: str) -> None:
        """Reset destination state by dropping tables and metadata.

        For native tables:
        - Main table
        - Staging table
        - Pipeline state metadata (_dlt_pipeline_state)
        - Load info tracking data (_dlt_load_info)
        - Schema version info (_dlt_version) from BOTH main and staging datasets

        For Iceberg tables:
        - BigLake Iceberg table from BigQuery
        - Table data from GCS storage_uri
        - Load info tracking data

        Args:
            pipeline_name: Pipeline name for state cleanup
            table_name: Table name to drop
        """
        from google.cloud import bigquery

        # Debug, not info: callers (full-refresh / destroy) own the user-facing
        # message. Full-refresh already logs its own "Resetting …" line before
        # calling this, and destroy emits a per-pipeline summary.
        logger.debug(f"Resetting destination state for {pipeline_name}")

        staging_dataset = f"{self.config.dataset_name}_staging"

        # Drop main table
        main_table_id = (
            f"{self.config.project_id}.{self.config.dataset_name}.{table_name}"
        )
        self._drop_table(main_table_id, "main table")

        # Drop staging table
        staging_table_id = f"{self.config.project_id}.{staging_dataset}.{table_name}"
        self._drop_table(staging_table_id, "staging table")

        # Iceberg-specific: purge GCS storage
        if self.config.table_format == "iceberg":
            try:
                from google.cloud import storage  # type: ignore[attr-defined]

                storage_uri = self._get_storage_uri(table_name)
                logger.debug(f"Purging Iceberg data from storage_uri: {storage_uri}")

                # Parse storage_uri (gs://bucket/dataset/table/ -> bucket, dataset/table/)
                path_without_scheme = storage_uri[5:]  # Remove "gs://"
                parts = path_without_scheme.split("/", 1)
                bucket_name = parts[0]
                prefix = parts[1] if len(parts) > 1 else ""

                # Delete all objects under this prefix
                storage_client = storage.Client(project=self.config.job_project_id)
                bucket = storage_client.bucket(bucket_name)

                blobs = list(bucket.list_blobs(prefix=prefix))
                if blobs:
                    bucket.delete_blobs(blobs)
                    logger.info(
                        f"Purged {len(blobs)} Iceberg file(s) from GCS for table {table_name}"
                    )
                else:
                    logger.debug(
                        f"No Iceberg files found to purge for table {table_name}"
                    )

            except Exception as e:
                logger.debug(f"Could not purge Iceberg data from GCS: {e}")

        # Common dlt metadata cleanup for all table formats

        # Clean up pipeline state
        try:
            state_table_id = self._get_dlt_table_id("_dlt_pipeline_state")
            self._delete_from_table(
                state_table_id,
                "pipeline_name = @pipeline_name",
                [
                    bigquery.ScalarQueryParameter(
                        "pipeline_name", "STRING", pipeline_name
                    )
                ],
            )
            logger.debug(f"Cleaned up pipeline state for {pipeline_name}")
        except Exception as e:
            logger.debug(f"No pipeline state to clean: {e}")

        # Clean up load info (used for change detection)
        self._cleanup_load_info_table(pipeline_name, table_name)

        # Clean up schema version info (dlt uses this for schema evolution)
        # If not cleaned, dlt may query non-existent tables based on cached schema
        # dlt normalizes schema names: handles length limits, special chars, etc.
        # Schema names are limited to 64 characters and get truncated with hashing.
        normalized_schema_name = normalize_identifier(pipeline_name, max_length=64)

        try:
            version_table_id = self._get_dlt_table_id("_dlt_version")
            self._delete_from_table(
                version_table_id,
                "schema_name = @schema_name",
                [
                    bigquery.ScalarQueryParameter(
                        "schema_name", "STRING", normalized_schema_name
                    )
                ],
            )
            logger.debug(
                f"Cleaned up schema version from main dataset for {pipeline_name}"
            )
        except Exception as e:
            logger.debug(f"No schema version in main dataset to clean: {e}")

        # Clean up schema version from STAGING dataset
        # The staging dataset has its own _dlt_version table with schema metadata
        try:
            staging_version_table_id = (
                f"{self.config.project_id}.{staging_dataset}._dlt_version"
            )
            self._delete_from_table(
                staging_version_table_id,
                "schema_name = @schema_name",
                [
                    bigquery.ScalarQueryParameter(
                        "schema_name", "STRING", normalized_schema_name
                    )
                ],
            )
            logger.debug(
                f"Cleaned up schema version from staging dataset for {pipeline_name}"
            )
        except Exception as e:
            logger.debug(f"No schema version in staging dataset to clean: {e}")

    # -------------------------------------------------------------------------
    # Native-load contract
    # -------------------------------------------------------------------------

    def supports_native_load(self) -> bool:
        return True

    def supports_concurrent_native_load(self) -> bool:
        # Clients come from a per-thread pool, concurrent INSERTs into one table
        # don't conflict, and each chunk stages through its own external table.
        # Column reconciliation is the one shared step; it's serialized per
        # target (_target_columns_lock).
        return True

    def supported_native_load_uri_schemes(self) -> set:
        return {"gs", "s3"}

    def native_load_uses_staging_schema(self) -> bool:
        # BigQuery materializes external tables in the staging dataset before
        # the INSERT, so the dataset must exist.
        return True

    def native_load_file_name_expr(self) -> str:
        return "_FILE_NAME"

    def parse_filename_timestamp_expr(
        self, file_name_expr: str, regex_literal: str, format_literal: str
    ) -> str:
        return (
            f"SAFE.PARSE_TIMESTAMP('{format_literal}', "
            f"REGEXP_EXTRACT({file_name_expr}, '{regex_literal}'))"
        )

    def table_exists(self, dataset: str, table: str) -> bool:
        from google.cloud.exceptions import NotFound

        client = self._client()
        try:
            client.get_table(f"{self.config.project_id}.{dataset}.{table}")
            return True
        except NotFound:
            return False

    def table_has_rows(self, dataset: str, table: str) -> Optional[bool]:
        """Answer from table metadata — no query job, so no cost and no region
        to get wrong.

        ``num_rows`` lags for rows still in the streaming buffer, but saga loads
        via DML and load jobs rather than streaming inserts, so the count is
        current for tables it writes. A lag would only make an empty-looking
        table extract again, which is the safe direction.
        """
        from google.cloud.exceptions import NotFound

        try:
            tbl = self._client().get_table(
                f"{self.config.project_id}.{dataset}.{table}"
            )
            return int(tbl.num_rows or 0) > 0
        except NotFound:
            return False
        except Exception as exc:
            logger.debug("Could not read row count for %s.%s: %s", dataset, table, exc)
            return None

    def list_tables(self, schema: str) -> List[str]:
        # The metadata API rather than INFORMATION_SCHEMA: it needs no query
        # job (so no region to get wrong — an INFORMATION_SCHEMA query run
        # outside the dataset's region reports the dataset as missing) and it
        # distinguishes an absent dataset (NotFound → legitimately empty) from
        # a denied one (Forbidden → propagates). See Destination.list_tables.
        from google.cloud.exceptions import NotFound

        client = self._client()
        try:
            return [
                table.table_id
                for table in client.list_tables(f"{self.config.project_id}.{schema}")
            ]
        except NotFound:
            logger.debug("Dataset %s does not exist; no tables to list", schema)
            return []

    def drop_table(self, dataset: str, table: str) -> None:
        full_id = f"{self.config.project_id}.{dataset}.{table}"
        self._drop_table(full_id)

    def list_table_columns(
        self, dataset: str, table: str, location: Optional[str] = None
    ) -> list:
        sql = self.columns_query(self.config.project_id, dataset, table)
        # INFORMATION_SCHEMA queries are region-scoped: an external table in the
        # Omni region must be introspected with a matching query location.
        rows = self.execute_sql(sql, location=location)
        return [(r.column_name, r.data_type) for r in rows]

    def add_column(self, dataset: str, table: str, column: str, type_name: str) -> None:
        table_id = self.get_full_table_id(dataset, table)
        # IF NOT EXISTS: a column list read just before can miss a column another
        # writer (e.g. a concurrent native_load chunk) has only just added.
        self.execute_sql(
            f"ALTER TABLE {table_id} ADD COLUMN IF NOT EXISTS "
            f"{self.quote_identifier(column)} {type_name}"
        )

    # --- Nested column evolution -------------------------------------------

    def supports_nested_evolution(self) -> bool:
        return True

    def _field_identifier(self, name: str) -> str:
        """A struct field name as GoogleSQL accepts it everywhere: backtick-quoted.

        Always quoted, since a field named after a reserved word (``end``,
        ``interval``) is legal in a schema but not bare in a type or a path.
        """
        return self.quote_identifier(name)

    def spell_column_type(self, column_type: "ColumnType") -> str:
        from dlt_saga.historize.column_types import ARRAY, STRUCT

        if column_type.kind == ARRAY and column_type.element is not None:
            return f"ARRAY<{self.spell_column_type(column_type.element)}>"
        if column_type.kind == STRUCT:
            fields = ", ".join(
                f"{self._field_identifier(name)} {self.spell_column_type(field_type)}"
                for name, field_type in column_type.fields
            )
            return f"STRUCT<{fields}>"
        return column_type.name

    def reshape_expression(
        self,
        expr: str,
        source_type: Optional["ColumnType"],
        target_type: "ColumnType",
        _depth: int = 0,
    ) -> str:
        from dlt_saga.historize.column_types import ARRAY, STRUCT, types_equal

        if source_type is None:
            return f"CAST(NULL AS {self.spell_column_type(target_type)})"
        if types_equal(source_type, target_type, self.normalize_type_name):
            return expr
        if target_type.kind == STRUCT:
            parts = []
            for name, field_type in target_type.fields:
                ident = self._field_identifier(name)
                inner = self.reshape_expression(
                    f"{expr}.{ident}", source_type.field(name), field_type, _depth
                )
                parts.append(f"{inner} AS {ident}")
            return f"STRUCT({', '.join(parts)})"
        if target_type.kind == ARRAY and target_type.element is not None:
            # Element by element, in stored order: an ARRAY() subquery has no
            # order of its own, and the row hash serialises the array as is.
            alias = f"_e{_depth}"
            inner = self.reshape_expression(
                alias, source_type.element, target_type.element, _depth + 1
            )
            return (
                f"IF({expr} IS NULL, NULL, ARRAY(SELECT {inner} FROM UNNEST({expr}) "
                f"AS {alias} WITH OFFSET AS {alias}_o ORDER BY {alias}_o))"
            )
        return expr

    def widen_column_type(
        self,
        dataset: str,
        table: str,
        column: str,
        current: "ColumnType",
        widened: "ColumnType",
    ) -> None:
        """Add the new nested fields through a schema update.

        BigQuery takes new fields inside a RECORD as a schema patch (DDL has no
        statement for it); the existing fields keep their SchemaField objects,
        descriptions and modes included, and the new ones are appended where
        the merged type puts them.
        """
        client, table_ref = self._description_client_and_ref(dataset, table)
        tbl = client.get_table(table_ref)
        new_schema = []
        found = False
        for schema_field in tbl.schema:
            if schema_field.name.lower() == column.lower():
                new_schema.append(self._widen_schema_field(schema_field, widened))
                found = True
            else:
                new_schema.append(schema_field)
        if not found:
            raise ValueError(f"Column {column!r} not found on {table_ref}")
        tbl.schema = new_schema
        client.update_table(tbl, ["schema"])

    @classmethod
    def _widen_schema_field(cls, schema_field: Any, widened: "ColumnType") -> Any:
        """*schema_field* with the fields *widened* adds, recursively."""
        from google.cloud import bigquery

        from dlt_saga.historize.column_types import ARRAY, STRUCT

        target = widened
        if target.kind == ARRAY and target.element is not None:
            target = target.element  # the REPEATED mode is on the field itself
        if target.kind != STRUCT:
            return schema_field
        existing = {sub.name.lower(): sub for sub in schema_field.fields}
        subfields = []
        for name, field_type in target.fields:
            sub = existing.get(name.lower())
            if sub is None:
                subfields.append(cls._schema_field_from_type(name, field_type))
            else:
                subfields.append(cls._widen_schema_field(sub, field_type))
        api_repr = schema_field.to_api_repr()
        api_repr["fields"] = [sub.to_api_repr() for sub in subfields]
        return bigquery.SchemaField.from_api_repr(api_repr)

    _API_FIELD_TYPES = {
        "INT64": "INTEGER",
        "FLOAT64": "FLOAT",
        "BOOL": "BOOLEAN",
        "STRUCT": "RECORD",
    }

    @classmethod
    def _schema_field_from_type(cls, name: str, column_type: "ColumnType") -> Any:
        """A new, nullable SchemaField for a field the source gained."""
        from google.cloud import bigquery

        from dlt_saga.historize.column_types import ARRAY, STRUCT

        mode = "NULLABLE"
        if column_type.kind == ARRAY and column_type.element is not None:
            mode = "REPEATED"
            column_type = column_type.element
        if column_type.kind == STRUCT:
            return bigquery.SchemaField(
                name,
                "RECORD",
                mode=mode,
                fields=[
                    cls._schema_field_from_type(sub_name, sub_type)
                    for sub_name, sub_type in column_type.fields
                ],
            )
        base, params = cls._split_type_params(column_type.name)
        kwargs: Dict[str, Any] = {}
        if base in ("STRING", "BYTES") and params:
            kwargs["max_length"] = params[0]
        elif base in ("NUMERIC", "BIGNUMERIC") and params:
            kwargs["precision"] = params[0]
            if len(params) > 1:
                kwargs["scale"] = params[1]
        return bigquery.SchemaField(
            name, cls._API_FIELD_TYPES.get(base, base), mode=mode, **kwargs
        )

    @staticmethod
    def _split_type_params(spelling: str) -> Tuple[str, List[int]]:
        """``NUMERIC(10, 2)`` → ``("NUMERIC", [10, 2])``; no params → ``[]``."""
        match = re.fullmatch(r"\s*([A-Za-z0-9_ ]+?)\s*(?:\((.*)\))?\s*", spelling)
        if match is None:
            return spelling.upper(), []
        base = " ".join(match.group(1).upper().split())
        params = [
            int(p) for p in (match.group(2) or "").split(",") if p.strip().isdigit()
        ]
        return base, params

    # --- Column / table description reconciliation -------------------------

    def supports_description_reconcile(self) -> bool:
        return True

    def _description_client_and_ref(self, dataset: str, table: str):
        client = self._client()
        table_ref = f"{self.config.project_id}.{dataset}.{table}"
        return client, table_ref

    def reconcile_descriptions(
        self,
        dataset: str,
        table: str,
        descriptions: Dict[str, str],
        table_description: Optional[str] = None,
    ) -> None:
        """Reconcile column + table descriptions in one read and one write.

        Overrides the generic (per-primitive) path: BigQuery's schema patch is a
        full-schema replace, so column descriptions already require the existing
        schema. Fetching the table once serves both the diff and the update, and
        column + table descriptions are patched together — one ``get_table`` plus
        at most one ``update_table``, versus several round-trips via the base
        primitives.
        """
        from google.cloud import bigquery
        from google.cloud.exceptions import NotFound

        from dlt_saga.utility.naming import normalize_identifier

        if not descriptions and table_description is None:
            return

        client, table_ref = self._description_client_and_ref(dataset, table)
        try:
            tbl = client.get_table(table_ref)
        except NotFound:
            return

        update_fields: List[str] = []

        if descriptions:
            desired = {
                normalize_identifier(col): (desc or "")
                for col, desc in descriptions.items()
            }
            new_schema = []
            changed = False
            for field in tbl.schema:
                want = desired.get(field.name)
                if want is not None and (field.description or "") != want:
                    api_repr = field.to_api_repr()
                    api_repr["description"] = want
                    new_schema.append(bigquery.SchemaField.from_api_repr(api_repr))
                    changed = True
                else:
                    new_schema.append(field)
            if changed:
                tbl.schema = new_schema
                update_fields.append("schema")

        if (
            table_description is not None
            and (tbl.description or "") != table_description
        ):
            tbl.description = table_description
            update_fields.append("description")

        if update_fields:
            client.update_table(tbl, update_fields)
            logger.debug(
                "Reconciled descriptions on %s.%s (%s)",
                dataset,
                table,
                ", ".join(update_fields),
            )

    # --- Clustering reconciliation -----------------------------------------

    def supports_clustering_reconcile(self) -> bool:
        return True

    def get_table_layout(self, dataset: str, table: str) -> Optional[TableLayout]:
        from google.cloud.exceptions import NotFound

        client, table_ref = self._description_client_and_ref(dataset, table)
        try:
            tbl = client.get_table(table_ref)
        except NotFound:
            return None
        partitioning = tbl.time_partitioning or tbl.range_partitioning
        return TableLayout(
            partition_column=partitioning.field if partitioning else None,
            cluster_columns=list(tbl.clustering_fields or []),
        )

    def set_clustering_columns(
        self, dataset: str, table: str, cluster_columns: List[str]
    ) -> None:
        client, table_ref = self._description_client_and_ref(dataset, table)
        tbl = client.get_table(table_ref)
        # None (not []) is what unsets clustering through the API.
        tbl.clustering_fields = list(cluster_columns) or None
        client.update_table(tbl, ["clustering_fields"])

    def reconcile_clustering(
        self, dataset: str, table: str, cluster_columns: List[str]
    ) -> str:
        """Reconcile clustering via the API in one get and at most one update.

        Spec-only: ``update_table`` rewrites the table's ``clustering_fields``
        metadata without a data rewrite — BigQuery reclusters in the background,
        so the benefit accrues without a costly rebuild.
        """
        from google.cloud.exceptions import NotFound

        client, table_ref = self._description_client_and_ref(dataset, table)
        try:
            tbl = client.get_table(table_ref)
        except NotFound:
            return "absent"

        current = list(tbl.clustering_fields or [])
        if [c.lower() for c in current] == [c.lower() for c in cluster_columns]:
            return "unchanged"

        tbl.clustering_fields = list(cluster_columns) or None
        client.update_table(tbl, ["clustering_fields"])
        logger.debug(
            "Reconciled clustering on %s.%s: %s -> %s",
            dataset,
            table,
            current,
            cluster_columns,
        )
        return "reconciled"

    def execute_sql_with_job(
        self, sql: str, schema: Optional[str] = None, location: Optional[str] = None
    ) -> tuple:
        """Execute SQL and return (rows, job_id). Uses job_project_id for billing.

        ``location`` overrides the query-job region (cross-cloud native_load).
        """
        from google.cloud import bigquery

        client = self._client(location)
        job_config = bigquery.QueryJobConfig()
        if schema:
            job_config.default_dataset = f"{self.config.project_id}.{schema}"
        job = client.query(sql, job_config=job_config)
        # No client-side timeout, for the same reason as execute_sql: the job
        # would keep running and commit after saga recorded it as failed.
        rows = list(job.result())
        return rows, job.job_id

    def list_tables_by_pattern(
        self, dataset: str, pattern: str, min_age_hours: Optional[int] = None
    ) -> list:
        safe_pattern = self.escape_string_literal(pattern)
        age_filter = ""
        if min_age_hours is not None:
            age_filter = (
                f" AND creation_time < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), "
                f"INTERVAL {int(min_age_hours)} HOUR)"
            )
        sql = (
            f"SELECT table_name "
            f"FROM `{self.config.project_id}.{dataset}.INFORMATION_SCHEMA.TABLES` "
            f"WHERE table_name LIKE '{safe_pattern}'{age_filter}"
        )
        try:
            rows = self.execute_sql(sql)
            return [r.table_name for r in rows]
        except Exception as exc:
            logger.debug("list_tables_by_pattern failed: %s", exc)
            return []

    def _resolve_connection_id(self, conn: str, omni_location: Optional[str]) -> str:
        """Normalize a source_connection to a fully-qualified connection path.

        Accepts the short ``<omni-region>.<id>`` form (built into
        ``projects/<project>/locations/<region>/connections/<id>``) or an already
        fully-qualified ``projects/.../connections/<id>`` path (returned as-is).
        """
        if "/connections/" in conn:
            return conn
        conn_id = conn.split(".", 1)[1] if "." in conn else conn
        return (
            f"projects/{self.config.project_id}/locations/{omni_location}"
            f"/connections/{conn_id}"
        )

    def _ensure_dataset(self, dataset: str, location: str) -> None:
        """Create ``dataset`` in ``location`` if absent (idempotent).

        Used to provision the Omni-region staging dataset that holds the S3
        external table (it must be colocated with the connection, not in the
        destination region).
        """
        from google.cloud import bigquery

        client = self._client(location)
        ds = bigquery.Dataset(f"{self.config.project_id}.{dataset}")
        ds.location = location
        ds.labels = dataset_labels()
        client.create_dataset(ds, exists_ok=True)

    def create_external_table(
        self,
        dataset: str,
        name: str,
        source_uris: list,
        source_format: str = "PARQUET",
        autodetect: bool = True,
        format_options: Optional[dict] = None,
        connection_id: Optional[str] = None,
        location: Optional[str] = None,
        schema: Optional[list] = None,
    ) -> None:
        """Create a transient external table over cloud-storage URIs.

        ``connection_id`` binds a BigQuery connection (required for BigLake /
        cross-cloud S3 external tables via BigQuery Omni). It accepts a
        fully-qualified ``projects/.../connections/<id>`` path.

        ``schema`` is an explicit ordered list of ``(name, type)`` column
        definitions used instead of autodetect — required for headerless CSV/TSV
        where positional column typing must be fixed (BigQuery maps columns
        positionally to this schema).
        """
        from google.cloud import bigquery

        client = self._client(location)
        table_ref = f"{self.config.project_id}.{dataset}.{name}"

        schema_fields = (
            [bigquery.SchemaField(n, t) for n, t in schema] if schema else None
        )

        ext_config = bigquery.ExternalConfig(source_format)
        ext_config.source_uris = source_uris
        ext_config.autodetect = autodetect if schema_fields is None else False
        if connection_id:
            ext_config.connection_id = connection_id
        # BigLake (connection-backed) external tables require the explicit schema
        # on the Table, not on ExternalConfig; plain external tables take it on
        # ExternalConfig. Set it in the right place based on connection presence.
        if schema_fields is not None and not connection_id:
            ext_config.schema = schema_fields
        if source_format == "CSV" and format_options:
            ext_config.csv_options = self._build_csv_external_options(format_options)

        table = bigquery.Table(table_ref)
        table.external_data_configuration = ext_config
        if schema_fields is not None and connection_id:
            table.schema = schema_fields
        client.create_table(table)

    @staticmethod
    def _build_csv_external_options(format_options: dict) -> Any:
        """Translate saga CSV format_options into a bigquery.CSVOptions."""
        from google.cloud import bigquery

        csv_opts = bigquery.CSVOptions()
        if "field_delimiter" in format_options:
            csv_opts.field_delimiter = format_options["field_delimiter"]
        if "skip_leading_rows" in format_options:
            csv_opts.skip_leading_rows = int(format_options["skip_leading_rows"])
        if "quote_character" in format_options:
            csv_opts.quote_character = format_options["quote_character"]
        if "null_marker" in format_options:
            csv_opts.null_markers = [format_options["null_marker"]]
        if "encoding" in format_options:
            csv_opts.encoding = format_options["encoding"].upper()
        if format_options.get("allow_quoted_newlines"):
            csv_opts.allow_quoted_newlines = True
        if format_options.get("allow_jagged_rows"):
            csv_opts.allow_jagged_rows = True
        if format_options.get("preserve_ascii_control_characters"):
            csv_opts.preserve_ascii_control_characters = True
        return csv_opts

    def patch_external_table_schema(
        self, dataset: str, name: str, column_type_overrides: dict
    ) -> None:
        """Override column types on an existing external table.

        Patching to STRING before a SAFE_CAST prevents BigQuery from raising
        "Bad double value" on empty CSV fields for hint-driven columns.
        """
        from google.cloud import bigquery

        client = self._client()
        dataset_ref = bigquery.DatasetReference(self.config.project_id, dataset)
        table_ref = bigquery.TableReference(dataset_ref, name)
        table = client.get_table(table_ref)
        new_schema = [
            bigquery.SchemaField(
                f.name,
                column_type_overrides.get(f.name, f.field_type),
                mode=f.mode,
            )
            for f in table.schema
        ]
        table.schema = new_schema
        client.update_table(table, ["schema"])
        logger.debug(
            "Patched ext table %s.%s: %s", dataset, name, column_type_overrides
        )

    def _patch_ext_for_hints(self, spec: "Any", ext_name: str, ext_cols: list) -> list:
        """Patch hint-driven columns to STRING in the external table.

        Returns updated ext_cols with STRING substituted for patched columns so
        that _normalize_ext_cols sees STRING as the detected type and emits the
        correct SAFE_CAST expression.  No-op (returns ext_cols unchanged) when no
        hints are configured.
        """
        if not spec.column_hints:
            return ext_cols

        derived_names = {c.name for c in spec.derived_columns}
        overrides: dict = {}
        for raw, detected in ext_cols:
            if raw in derived_names:
                continue
            # Always normalize for hint lookup so config key format doesn't matter
            norm = normalize_identifier(raw).lower()
            if norm in spec.column_hints and detected.upper() != "STRING":
                overrides[raw] = "STRING"
        if overrides:
            logger.debug(
                "Patching ext table %s: overriding %s to STRING for hint-driven CAST",
                ext_name,
                list(overrides.keys()),
            )
            self.patch_external_table_schema(spec.staging_dataset, ext_name, overrides)

        return [(raw, overrides.get(raw, detected)) for raw, detected in ext_cols]

    def native_load_chunk(self, spec: "Any") -> "Any":
        """Load one chunk via external table → INSERT/CTAS → drop external table."""
        import uuid

        from dlt_saga.destinations.base import NativeLoadResult

        _BQ_FORMAT_MAP = {
            "parquet": "PARQUET",
            "csv": "CSV",
            "jsonl": "NEWLINE_DELIMITED_JSON",
        }
        bq_format = _BQ_FORMAT_MAP.get(spec.file_type, "PARQUET")

        # Cross-cloud (BigQuery Omni) path: statements that read the S3 external
        # table run in the Omni region; the external table lives in an Omni-region
        # staging dataset. GCS keeps the default (self.config.location) throughout.
        omni_location = getattr(spec, "omni_location", None)
        query_location = omni_location or None
        connection_id = (
            self._resolve_connection_id(spec.source_connection, omni_location)
            if getattr(spec, "source_connection", None)
            else None
        )
        if omni_location:
            self._ensure_dataset(spec.staging_dataset, omni_location)

        ext_name = f"{spec.target_table}__ext_{uuid.uuid4().hex[:8]}"

        try:
            self.create_external_table(
                dataset=spec.staging_dataset,
                name=ext_name,
                source_uris=spec.source_uris,
                source_format=bq_format,
                autodetect=spec.autodetect_schema,
                format_options=spec.format_options or None,
                connection_id=connection_id,
                location=query_location,
                schema=getattr(spec, "external_schema", None),
            )
            ext_id = self.get_full_table_id(spec.staging_dataset, ext_name)
            ext_cols = self.list_table_columns(
                spec.staging_dataset, ext_name, location=query_location
            )
            ext_cols = self._patch_ext_for_hints(spec, ext_name, ext_cols)

            if not spec.target_exists:
                rows_loaded, job_id = self._native_load_create_target(
                    spec, ext_id, ext_cols, query_location=query_location
                )
                # The target was just created, so it holds only this chunk.
                rows_by_uri = self._native_load_rowcounts(spec)
            else:
                rows_loaded, job_id, rows_by_uri = self._native_load_insert_into_target(
                    spec, ext_id, ext_cols, query_location=query_location
                )

            return NativeLoadResult(
                rows_loaded=rows_loaded, job_id=job_id, rows_by_uri=rows_by_uri
            )

        finally:
            try:
                self.drop_table(spec.staging_dataset, ext_name)
            except Exception as exc:
                logger.warning("Could not drop external table %s: %s", ext_name, exc)

    def supports_native_load_precount(self) -> bool:
        return True

    def native_load_count_rows(self, spec: "Any") -> int:
        """Count rows across ``spec.source_uris`` without writing to the target.

        Builds the same transient external table the load would, then runs
        ``COUNT(*)`` over it with the load's own WHERE clause. ``COUNT(*)``
        selects no columns, so on Parquet this reads footer metadata and is
        near-free; on CSV/JSONL BigQuery still parses the files, making it a
        genuine second pass over the data.

        A filtered count reads the filter columns, so the saving over a full
        scan shrinks as filters are added — still cheaper than materializing
        the rows into a table.
        """
        import uuid

        _BQ_FORMAT_MAP = {
            "parquet": "PARQUET",
            "csv": "CSV",
            "jsonl": "NEWLINE_DELIMITED_JSON",
        }
        bq_format = _BQ_FORMAT_MAP.get(spec.file_type, "PARQUET")

        omni_location = getattr(spec, "omni_location", None)
        query_location = omni_location or None
        connection_id = (
            self._resolve_connection_id(spec.source_connection, omni_location)
            if getattr(spec, "source_connection", None)
            else None
        )
        if omni_location:
            self._ensure_dataset(spec.staging_dataset, omni_location)

        # Named under the same ``__ext_`` prefix the load path uses so the
        # pipeline's orphan sweeper reclaims it too: the finally below drops it
        # normally, but a SIGKILL or OOM-kill mid-count skips the finally and a
        # differently-prefixed table would linger forever.
        ext_name = f"{spec.target_table}__ext_cnt_{uuid.uuid4().hex[:8]}"
        try:
            self.create_external_table(
                dataset=spec.staging_dataset,
                name=ext_name,
                source_uris=spec.source_uris,
                source_format=bq_format,
                autodetect=spec.autodetect_schema,
                format_options=spec.format_options or None,
                connection_id=connection_id,
                location=query_location,
                schema=getattr(spec, "external_schema", None),
            )
            ext_id = self.get_full_table_id(spec.staging_dataset, ext_name)
            ext_cols = self.list_table_columns(
                spec.staging_dataset, ext_name, location=query_location
            )
            # Patch hint-driven columns exactly as the load does. It changes
            # column types, never row counts, but the load resolves its WHERE
            # against the patched columns — running the same step here keeps the
            # count's filter semantics identical to the load's rather than
            # merely equivalent.
            ext_cols = self._patch_ext_for_hints(spec, ext_name, ext_cols)
            where_sql = self._render_native_load_where(spec, ext_cols)

            sql = f"SELECT COUNT(*) AS cnt FROM {ext_id}"
            if where_sql:
                sql = f"{sql} WHERE {where_sql}"
            rows = list(
                self.execute_sql(sql, spec.staging_dataset, location=query_location)
            )
            return int(rows[0].cnt) if rows else 0
        finally:
            try:
                self.drop_table(spec.staging_dataset, ext_name)
            except Exception as exc:
                logger.warning(
                    "Could not drop pre-count external table %s: %s", ext_name, exc
                )

    def _native_load_create_target(
        self,
        spec: "Any",
        ext_id: str,
        ext_cols: list,
        query_location: Optional[str] = None,
    ) -> tuple:
        """CTAS on first run. Returns (rows_loaded, job_id).

        ``query_location`` runs the CTAS in the Omni region for cross-cloud S3
        loads; the target-row COUNT reads the (destination-region) target and
        stays on the default location.
        """
        if (
            spec.file_type == "csv"
            and not spec.autodetect_schema
            and not getattr(spec, "external_schema", None)
        ):
            raise ValueError(
                "Cannot create target table from CSV with autodetect_schema=False and "
                "no explicit schema: schema cannot be inferred. Set autodetect_schema=True, "
                "provide `columns:` for a positional schema, or pre-create the target."
            )

        derived_names = {c.name for c in spec.derived_columns}
        src_ext_cols = [(n, t) for n, t in ext_cols if n not in derived_names]
        normalized = _normalize_ext_cols(src_ext_cols, spec)
        source_select = ", ".join(
            _fmt_col_select(raw, norm, detected, target, self.quote_identifier)
            for raw, norm, detected, target in normalized
        )
        derived_select = ", ".join(
            f"{c.sql_expr} AS {self.quote_identifier(c.name)}"
            for c in spec.derived_columns
        )
        all_select = ", ".join(filter(None, [source_select, derived_select]))

        target_id = self.get_full_table_id(spec.target_schema, spec.target_table)
        create_clause = (
            "CREATE OR REPLACE TABLE"
            if getattr(spec, "write_disposition", "append") == "replace"
            else "CREATE TABLE"
        )
        parts = [f"{create_clause} {target_id}"]

        if spec.partition_column:
            # Look up partition column type by raw or normalized name
            col_type = next(
                (
                    target
                    for raw, norm, detected, target in normalized
                    if norm == spec.partition_column or raw == spec.partition_column
                ),
                next(
                    (
                        c.sql_type
                        for c in spec.derived_columns
                        if c.name == spec.partition_column
                    ),
                    None,
                ),
            )
            parts.append(self.partition_ddl(spec.partition_column, col_type))

        if spec.cluster_columns:
            parts.append(self.cluster_ddl(spec.cluster_columns))

        # partition_expiration_days is only valid on partitioned native tables.
        # Iceberg and unpartitioned tables silently skip the OPTIONS clause.
        expiration_days = self.config.partition_expiration_days
        if (
            expiration_days is not None
            and spec.partition_column
            and self.config.table_format != "iceberg"
        ):
            parts.append(
                f"OPTIONS (partition_expiration_days = {int(expiration_days)})"
            )

        where_sql = self._render_native_load_where(spec, ext_cols)

        if query_location:
            # Cross-cloud: build the real target in-region from a transfer
            # table, so PARTITION BY / CLUSTER BY apply (a cross-cloud write
            # can't create a clustered table directly).
            select_sql = f"SELECT {all_select} FROM {ext_id}"
            if where_sql:
                select_sql = f"{select_sql} WHERE {where_sql}"
            with self._transfer_table(spec, select_sql, query_location) as xfer_id:
                parts.append(f"AS SELECT * FROM {xfer_id}")
                _, job_id = self.execute_sql_with_job(" ".join(parts))
        else:
            # Same-cloud: one CTAS straight from the external table.
            select_sql = f"AS SELECT {all_select} FROM {ext_id}"
            if where_sql:
                select_sql = f"{select_sql} WHERE {where_sql}"
            parts.append(select_sql)
            _, job_id = self.execute_sql_with_job(" ".join(parts), spec.staging_dataset)

        # COUNT(*) to get rows written (CTAS doesn't expose num_dml_affected_rows)
        count_rows = list(self.execute_sql(f"SELECT COUNT(*) AS cnt FROM {target_id}"))
        total_rows = int(count_rows[0].cnt) if count_rows else 0
        return total_rows, job_id

    def _native_load_insert_into_target(
        self,
        spec: "Any",
        ext_id: str,
        ext_cols: list,
        query_location: Optional[str] = None,
    ) -> tuple:
        """INSERT INTO existing target. Returns (rows_loaded, job_id, rows_by_uri).

        ``query_location`` runs the read of the external table in the Omni
        region for cross-cloud S3 loads; target column reconciliation
        (list/add column) touches only the destination-region target and stays
        on the default location.
        """
        from google.cloud import bigquery

        target_id = self.get_full_table_id(spec.target_schema, spec.target_table)
        with _target_columns_lock(target_id):
            insert_col_exprs = self._reconcile_native_load_target_columns(
                spec, ext_cols
            )

        all_insert_cols = [norm for norm, _ in insert_col_exprs] + [
            c.name for c in spec.derived_columns
        ]
        col_list = ", ".join(self.quote_identifier(c) for c in all_insert_cols)
        data_select = ", ".join(expr for _, expr in insert_col_exprs)
        derived_select = ", ".join(
            f"{c.sql_expr} AS {self.quote_identifier(c.name)}"
            for c in spec.derived_columns
        )
        full_select = ", ".join(filter(None, [data_select, derived_select]))
        where_sql = self._render_native_load_where(spec, ext_cols)
        select_sql = f"SELECT {full_select} FROM {ext_id}"
        if where_sql:
            select_sql = f"{select_sql} WHERE {where_sql}"

        # A transfer table is needed cross-cloud (one statement can't span the
        # Omni and destination regions) and pays for itself when per-file counts
        # are recorded (incremental): counting from it reads only this chunk's
        # rows instead of scanning the target. Otherwise insert straight from
        # the external table, reading the source once.
        if not (query_location or spec.incremental):
            job_config = bigquery.QueryJobConfig()
            job_config.default_dataset = (
                f"{self.config.project_id}.{spec.staging_dataset}"
            )
            job = self._run_insert(
                f"INSERT INTO {target_id} ({col_list}) {select_sql}", job_config
            )
            return int(job.num_dml_affected_rows or 0), job.job_id, {}

        with self._transfer_table(spec, select_sql, query_location) as xfer_id:
            job = self._run_insert(  # destination region
                f"INSERT INTO {target_id} ({col_list}) SELECT {col_list} FROM {xfer_id}"
            )
            rows_by_uri = self._native_load_rowcounts(spec, transfer_id=xfer_id)
            return int(job.num_dml_affected_rows or 0), job.job_id, rows_by_uri

    def _run_insert(self, sql: str, job_config: Any = None) -> Any:
        """Run an INSERT and wait for it, retrying a concurrent-update abort.

        Concurrent native_load chunks append to one table while another chunk
        may be adding a column to it; BigQuery can abort one of those over the
        concurrent update. Only that abort is retried — see
        ``_aborted_by_concurrent_update``.
        """
        client = self._client()
        attempt = 0
        while True:
            job = client.query(sql, job_config=job_config)
            try:
                # No client-side timeout (see execute_sql): giving up on a
                # running INSERT records its files as failed while it commits.
                job.result()
                return job
            except Exception:
                if attempt >= _CONFLICT_RETRIES or not _aborted_by_concurrent_update(
                    job
                ):
                    raise
            attempt += 1
            delay = _CONFLICT_BACKOFF_SECONDS * 2 ** (attempt - 1)
            logger.warning(
                "INSERT %s aborted by a concurrent update to its table; "
                "retrying in %.1fs (%d/%d)",
                job.job_id,
                delay,
                attempt,
                _CONFLICT_RETRIES,
            )
            time.sleep(delay)

    def _reconcile_native_load_target_columns(
        self, spec: "Any", ext_cols: list
    ) -> list:
        """Add missing columns to the target and pair each with its SELECT expression.

        Returns ``[(target_col_name, select_expr)]`` for the data columns.

        Raises:
            ValueError: If a source column's type differs from the target's.
        """
        target_cols = self.list_table_columns(spec.target_schema, spec.target_table)
        target_col_map = {n: t for n, t in target_cols}
        derived_names = {c.name for c in spec.derived_columns}

        # Auto-add framework cols missing from target (independent of schema_evolution)
        for dc in spec.derived_columns:
            if dc.name not in target_col_map:
                self.add_column(
                    spec.target_schema, spec.target_table, dc.name, dc.sql_type
                )
                target_col_map[dc.name] = dc.sql_type
                logger.info(
                    "Added framework column %r to %s", dc.name, spec.target_table
                )

        # Reconcile data columns using normalized names and hint-driven target types
        src_ext_cols = [(n, t) for n, t in ext_cols if n not in derived_names]
        normalized = _normalize_ext_cols(src_ext_cols, spec)
        insert_col_exprs: list = []  # [(target_col_name, select_expr)]
        for raw, norm, detected, target in normalized:
            if norm in target_col_map:
                existing_type = target_col_map[norm]
                if existing_type.upper() != target.upper():
                    raise ValueError(
                        f"Type change for column {norm!r} in {spec.target_table!r}: "
                        f"existing={existing_type!r}, source={target!r}. "
                        "Type changes are not supported. Use --full-refresh to rebuild the table."
                    )
                insert_col_exprs.append(
                    (
                        norm,
                        _fmt_col_select(
                            raw, norm, detected, target, self.quote_identifier
                        ),
                    )
                )
            else:
                self.add_column(spec.target_schema, spec.target_table, norm, target)
                target_col_map[norm] = target
                insert_col_exprs.append(
                    (
                        norm,
                        _fmt_col_select(
                            raw, norm, detected, target, self.quote_identifier
                        ),
                    )
                )
                logger.info("Added new column %r to %s", norm, spec.target_table)

        return insert_col_exprs

    @contextmanager
    def _transfer_table(
        self, spec: "Any", select_sql: str, query_location: Optional[str] = None
    ) -> Iterator[str]:
        """Materialize ``select_sql`` into a transient native table; yield its id.

        Cross-cloud (``query_location`` set) the CTAS reads S3 in the Omni
        region and writes the destination region, so the table lives in the
        target dataset. Same-cloud it lives in the staging dataset under the
        ``__ext_`` prefix, which the pipeline's orphan sweep also reclaims.
        Either way it is dropped on exit and expires on its own after
        ``_TRANSFER_TABLE_EXPIRATION_HOURS`` should a crash skip the drop.
        """
        import uuid

        suffix = uuid.uuid4().hex[:8]
        if query_location:
            dataset, name = spec.target_schema, f"{spec.target_table}__xfer_{suffix}"
        else:
            dataset = spec.staging_dataset
            name = f"{spec.target_table}__ext_xfer_{suffix}"
        table_id = self.get_full_table_id(dataset, name)

        self.execute_sql_with_job(
            f"CREATE TABLE {table_id} OPTIONS(expiration_timestamp = "
            f"TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL "
            f"{_TRANSFER_TABLE_EXPIRATION_HOURS} HOUR)) AS {select_sql}",
            spec.staging_dataset,
            location=query_location,
        )
        try:
            yield table_id
        finally:
            try:
                self.drop_table(dataset, name)
            except Exception as exc:
                logger.warning("Could not drop transfer table %s: %s", name, exc)

    def _render_native_load_where(self, spec: "Any", ext_cols: list) -> str:
        """Resolve filter column names against the external table and render WHERE.

        Filters in YAML reference the source column name (which may differ
        from the normalized target column name).  Match case-insensitively
        against ext_cols and emit the raw external name in the WHERE — the
        clause runs on the external table read, before projection.
        """
        if not getattr(spec, "filters", None):
            return ""

        ext_by_lower = {raw.lower(): raw for raw, _ in ext_cols}

        def resolve(col_name: str) -> str:
            raw = ext_by_lower.get(col_name.lower())
            if raw is None:
                raise ValueError(
                    f"Filter column {col_name!r} not found in external table "
                    f"columns: {sorted(r for r, _ in ext_cols)}"
                )
            return self.quote_identifier(raw)

        return self.render_filter(spec.filters, column_resolver=resolve)

    def _native_load_rowcounts(
        self, spec: "Any", transfer_id: Optional[str] = None
    ) -> dict:
        """Per-file row counts for the load state, keyed by source URI.

        Only incremental runs record them, so other runs skip the query. Read
        from the chunk's transfer table when there is one (it holds only this
        chunk's rows), else from the target filtered to this run's ingest
        timestamp.
        """
        from dlt_saga.pipelines.native_load.pipeline import (
            NativeLoadPipeline as _NLP,
        )

        if not getattr(spec, "incremental", False):
            return {}

        file_col = _NLP._FILE_NAME_COLUMN
        at_col = _NLP._INGESTED_AT_COLUMN

        has_file_col = any(c.name == file_col for c in spec.derived_columns)
        if not has_file_col:
            return {}

        if transfer_id:
            source, where = transfer_id, ""
        else:
            at_expr = next(
                (c.sql_expr for c in spec.derived_columns if c.name == at_col), None
            )
            if not at_expr:
                return {}
            source = self.get_full_table_id(spec.target_schema, spec.target_table)
            where = f"WHERE {self.quote_identifier(at_col)} = {at_expr} "

        sql = (
            f"SELECT {self.quote_identifier(file_col)} AS uri, COUNT(*) AS cnt "
            f"FROM {source} {where}"
            f"GROUP BY {self.quote_identifier(file_col)}"
        )
        try:
            rows = self.execute_sql(sql)
            return {r.uri: int(r.cnt) for r in rows}
        except Exception as exc:
            logger.warning("Could not derive per-file row counts: %s", exc)
            return {}

    # Iceberg-specific methods

    def _resolve_storage_uri(
        self, dataset: str, table_name: str, *, layer: str = "ingest"
    ) -> str:
        """Resolve the GCS storage URI for a BigLake Iceberg table.

        Routes through ``naming_module.generate_target_location`` so a
        project can shape the URI per layer (e.g. ``…/raw/…`` vs
        ``…/historized/…``), per tenant, or per environment.  The framework
        default keeps the historical ``{storage_path}/{dataset}/{table}/``
        layout unchanged.

        Args:
            dataset: Target BigQuery dataset.
            table_name: Target table name within the dataset.
            layer: ``"ingest"`` (default) or ``"historize"``.

        Returns:
            Fully-qualified ``gs://`` URI with trailing slash.
        """
        storage_path = self.config.storage_path
        if not storage_path or not storage_path.startswith("gs://"):
            raise ValueError(f"storage_path must start with gs://: {storage_path!r}")

        from dlt_saga.pipeline_config import default_generate_target_location
        from dlt_saga.pipeline_config.naming import call_hook, load_naming_module
        from dlt_saga.project_config import get_project_config
        from dlt_saga.utility.naming import get_environment

        try:
            project_config = get_project_config()
            naming_module_name = project_config.naming_module
        except Exception:
            naming_module_name = None

        module = (
            load_naming_module({"naming_module": naming_module_name})
            if naming_module_name
            else None
        )
        if module and hasattr(module, "generate_target_location"):
            try:
                uri = call_hook(
                    module.generate_target_location,
                    [],
                    get_environment(),
                    storage_path,
                    layer=layer,
                    schema=dataset,
                    table=table_name,
                )
                if uri:
                    return uri
            except Exception as exc:
                logger.debug("naming_module.generate_target_location() raised: %s", exc)

        uri = default_generate_target_location(
            [],
            get_environment(),
            storage_path,
            layer=layer,
            schema=dataset,
            table=table_name,
        )
        # default_generate_target_location returns None only when
        # default_storage_root is falsy — already guarded above.
        assert uri is not None  # noqa: S101 — narrowing for type-checker
        return uri

    def _get_storage_uri(self, table_name: str) -> str:
        """Get the GCS storage URI for an ingest-layer Iceberg table.

        Thin wrapper around :meth:`_resolve_storage_uri` for ingest-layer
        callers.
        """
        return self._resolve_storage_uri(
            self.config.dataset_name or "", table_name, layer="ingest"
        )

    # Mapping from dlt data types to BigQuery SQL types
    DLT_TO_BIGQUERY_TYPE = {
        "text": "STRING",
        "double": "FLOAT64",
        "bool": "BOOL",
        "timestamp": "TIMESTAMP",
        "bigint": "INT64",
        "date": "DATE",
        "time": "TIME",
        "decimal": "NUMERIC",
        "binary": "BYTES",
        "json": "JSON",
        "wei": "BIGNUMERIC",
    }

    def dlt_type_to_native(self, dlt_type: str) -> str:
        """Convert a dlt logical type to a BigQuery SQL type."""
        return self.DLT_TO_BIGQUERY_TYPE.get(dlt_type.lower(), dlt_type.upper())

    def _build_create_table_ddl(
        self,
        table_name: str,
        schema: dict,
        partition_column: Optional[str] = None,
        cluster_columns: Optional[list] = None,
    ) -> str:
        """Build CREATE TABLE IF NOT EXISTS DDL for BigLake Iceberg table.

        Args:
            table_name: Table name
            schema: Column definitions dict. Each value can be a dict with
                'data_type' (dlt type) or just a plain dict (defaults to STRING).
            partition_column: Optional partition column
            cluster_columns: Optional clustering columns

        Returns:
            CREATE TABLE DDL string
        """
        table_id = f"{self.config.project_id}.{self.config.dataset_name}.{table_name}"
        storage_uri = self._get_storage_uri(table_name)

        # Build column definitions with proper type mapping
        column_defs = []
        for col_name, col_config in schema.items():
            dlt_type = (
                col_config.get("data_type", "text")
                if isinstance(col_config, dict)
                else "text"
            )
            bq_type = self.DLT_TO_BIGQUERY_TYPE.get(dlt_type, "STRING")
            # BigLake Iceberg has no native JSON column type; store JSON as STRING.
            if bq_type == "JSON":
                bq_type = "STRING"
            # Quote column names with backticks to handle reserved keywords
            quoted_col = f"`{col_name}`"
            column_defs.append(
                f"  {quoted_col} {bq_type} NOT NULL"
                if col_config.get("required")
                else f"  {quoted_col} {bq_type}"
            )

        columns_sql = ",\n".join(column_defs)

        # Build DDL
        ddl_parts = [f"CREATE TABLE IF NOT EXISTS `{table_id}` (", columns_sql, ")"]

        # Normalize column names to match dlt's snake_case convention
        # Add partitioning
        if partition_column:
            normalized = normalize_identifier(partition_column)
            ddl_parts.append(f"PARTITION BY DATE({normalized})")

        # Add clustering
        if cluster_columns:
            normalized_cols = [normalize_identifier(c) for c in cluster_columns]
            cluster_cols = ", ".join(normalized_cols)
            ddl_parts.append(f"CLUSTER BY {cluster_cols}")

        # Add Iceberg OPTIONS
        ddl_parts.extend(
            [
                "WITH CONNECTION DEFAULT",
                "OPTIONS (",
                "  file_format = 'PARQUET',",
                "  table_format = 'ICEBERG',",
                f"  storage_uri = '{storage_uri}'",
                ")",
            ]
        )

        return "\n".join(ddl_parts)

    def _create_iceberg_table_if_not_exists(
        self,
        table_name: str,
        partition_column: Optional[str] = None,
        cluster_columns: Optional[list] = None,
        not_null_columns: Optional[list] = None,
        columns: Optional[dict] = None,
    ) -> None:
        """Create BigLake Iceberg table if it doesn't exist.

        Creates table with dlt system columns plus any NOT NULL columns
        (which must be included upfront since BigQuery Iceberg doesn't allow
        adding required/NOT NULL fields via schema evolution). dlt marks
        ``primary_key`` and ``merge_key`` columns as ``nullable: false``.

        Args:
            table_name: Table name
            partition_column: Optional partition column
            cluster_columns: Optional clustering columns
            not_null_columns: Optional list of column names that must be NOT NULL
            columns: Optional column definitions dict from config
        """
        from google.cloud.exceptions import NotFound

        client = self._client()

        table_id = f"{self.config.project_id}.{self.config.dataset_name}.{table_name}"

        try:
            # Check if table already exists
            client.get_table(table_id)

            # Table exists - don't recreate it
            logger.debug(f"Table already exists: {table_name}")
            return

        except NotFound:
            pass  # Table doesn't exist, create it

        try:
            # Start with dlt system columns
            schema: dict[str, dict[str, Any]] = {
                "_dlt_load_id": {"data_type": "text"},
                "_dlt_id": {"data_type": "text"},
            }

            # Include NOT NULL columns upfront.
            # BigQuery Iceberg doesn't allow adding required fields via schema evolution,
            # so any column dlt will write as NOT NULL must exist from table creation.
            if not_null_columns:
                if not columns:
                    raise ValueError(
                        f"Iceberg table '{table_name}' has NOT NULL columns "
                        f"{not_null_columns} but no 'columns' configuration. Add them to "
                        f"the 'columns' config with data_type to avoid schema evolution "
                        f"errors."
                    )
                for col_name in not_null_columns:
                    if col_name in columns:
                        schema[col_name] = {**columns[col_name], "required": True}
                    else:
                        raise ValueError(
                            f"Iceberg table '{table_name}' has NOT NULL column '{col_name}' "
                            f"(from primary_key or merge_key) but it's not defined in "
                            f"'columns'. Add it with a data_type "
                            f'(e.g., columns:\n  {col_name}:\n    data_type: "text") '
                            f"to the config file. BigQuery Iceberg cannot add NOT NULL "
                            f"fields to existing tables via schema evolution."
                        )

            ddl = self._build_create_table_ddl(
                table_name, schema, partition_column, cluster_columns
            )

            logger.info(f"Creating BigLake Iceberg table: {table_name}")
            logger.debug(f"DDL:\n{ddl}")

            client.query(ddl).result()

            logger.info(
                f"Successfully created BigLake Iceberg table: {table_name}. "
                f"NOT NULL columns included: {not_null_columns or 'none'}. "
                f"Remaining columns will be added via schema evolution."
            )

        except Exception as e:
            logger.error(
                f"Failed to create Iceberg table {table_name}: {e}", exc_info=True
            )
            raise
