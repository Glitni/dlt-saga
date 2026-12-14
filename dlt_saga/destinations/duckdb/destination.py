"""DuckDB destination implementation.

Provides a local, in-process destination for fast integration testing
and development without requiring cloud credentials.
"""

import logging
import re
import threading
import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple

if TYPE_CHECKING:
    from dlt_saga.historize.column_types import ColumnType

import duckdb

from dlt_saga.destinations.base import Destination
from dlt_saga.destinations.duckdb.config import DuckDBDestinationConfig
from dlt_saga.utility.naming import normalize_identifier
from dlt_saga.utility.sql import looks_like_missing_table

logger = logging.getLogger(__name__)


class _Row:
    """Query row supporting both attribute and index access, for parity with the
    BigQuery client's result rows."""

    __slots__ = ("_columns", "_values")

    def __init__(self, cols, vals):
        object.__setattr__(self, "_columns", cols)
        object.__setattr__(self, "_values", vals)

    def __getattr__(self, name):
        try:
            idx = self._columns.index(name)
            return self._values[idx]
        except ValueError:
            raise AttributeError(f"No column named '{name}'")

    def __getitem__(self, idx):
        return self._values[idx]

    def __len__(self):
        return len(self._values)


class DuckDBDestination(Destination):
    """DuckDB destination implementation.

    Supports both in-memory databases (for testing) and file-based databases
    (for local development). Uses dlt's built-in DuckDB destination for
    pipeline execution.
    """

    config: DuckDBDestinationConfig

    def __init__(self, config: DuckDBDestinationConfig):
        super().__init__(config)
        self._connection: Optional[duckdb.DuckDBPyConnection] = None
        # One connection is shared by every caller, and a DuckDB connection is
        # not safe for concurrent use: `saga report` runs its queries from a
        # thread pool, and unserialized they interleave — one query's result
        # read from another's cursor, one call's search_path applied to the
        # next. Reentrant, since helpers here call execute_sql themselves.
        self._lock = threading.RLock()

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        """Get or create the DuckDB connection.

        Uses a persistent connection for the lifetime of the destination
        to ensure in-memory databases maintain state across queries.
        """
        with self._lock:
            if self._connection is None:
                self._connection = duckdb.connect(self.config.database_path)
                logger.debug(f"Connected to DuckDB: {self.config.database_path}")
            return self._connection

    def close(self):
        """Close the DuckDB connection."""
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def create_dlt_destination(self) -> Any:
        """Create dlt DuckDB destination instance."""
        from dlt.destinations import duckdb as dlt_duckdb

        logger.debug(f"Creating dlt DuckDB destination: {self.config.database_path}")
        return dlt_duckdb(credentials=self.connection)

    def apply_hints(self, resource: Any, **hints) -> Any:
        """Apply hints to a dlt resource.

        DuckDB doesn't support partitioning or clustering, so these hints
        are silently ignored. Table descriptions are stored as comments.
        """
        if hints.get("table_description"):
            logger.debug(
                f"Table description for {resource.name}: {hints['table_description']}"
            )
        if hints.get("insert_api"):
            logger.warning(
                "insert_api='%s' is only supported on the Databricks destination; "
                "ignoring on DuckDB.",
                hints["insert_api"],
            )
        return resource

    def get_access_manager(self) -> None:
        return None

    def supports_access_management(self) -> bool:
        return False

    def supports_partitioning(self) -> bool:
        return False

    def supports_clustering(self) -> bool:
        return False

    def run_pipeline(self, pipeline: Any, data: Any, guard: Any = None) -> Any:
        """Run pipeline with DuckDB destination.

        Ensures the schema (dataset) exists before running. *guard*, when set,
        enforces a minimum row count before the load step.
        """
        schema_name = pipeline.dataset_name
        if schema_name:
            self.connection.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"')
        return self.execute_dlt_run(pipeline, data, guard)

    def save_load_info(
        self, schema_name: str, records: list[dict], pipeline: Any = None
    ) -> None:
        """Save load info records via direct INSERT into DuckDB."""
        if not records:
            return

        from dlt_saga.project_config import get_load_info_table_name

        conn = self.connection
        table_id = f'"{schema_name}"."{get_load_info_table_name()}"'

        # Ensure table exists
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {table_id} (
                pipeline_name VARCHAR,
                destination_name VARCHAR,
                destination_type VARCHAR,
                dataset_name VARCHAR,
                table_name VARCHAR,
                row_count BIGINT,
                started_at TIMESTAMP,
                finished_at TIMESTAMP,
                first_run BOOLEAN,
                saved_at VARCHAR,
                _dlt_load_id VARCHAR NOT NULL,
                _dlt_id VARCHAR NOT NULL
            )
        """)

        load_id = str(uuid.uuid4())
        for original in records:
            # Copy before mutating: these records belong to the caller (reused for
            # other destinations / logging), so stamping ids and serializing
            # datetimes in place would corrupt them.
            record = dict(original)
            record["_dlt_load_id"] = load_id
            record["_dlt_id"] = str(uuid.uuid4())

            # Serialize datetime objects
            for k, v in record.items():
                if isinstance(v, datetime):
                    record[k] = v.isoformat()

            columns = list(record.keys())
            col_names = ", ".join(f'"{c}"' for c in columns)
            placeholders = ", ".join("?" for _ in columns)
            values = [record[c] for c in columns]

            conn.execute(
                f"INSERT INTO {table_id} ({col_names}) VALUES ({placeholders})",
                values,
            )

    def get_last_load_timestamp(
        self, schema_name: str, pipeline_name: str, table_name: str
    ) -> Optional[datetime]:
        """Get the timestamp of the last successful load that had data."""
        from dlt_saga.project_config import get_load_info_table_name

        try:
            table_id = f'"{schema_name}"."{get_load_info_table_name()}"'
            result = self.connection.execute(
                f"""
                SELECT MAX(started_at) as started_at
                FROM {table_id}
                WHERE pipeline_name = ?
                AND table_name = ?
                AND row_count > 0
            """,
                [pipeline_name, table_name],
            ).fetchone()
            if result and result[0] is not None:
                return result[0]
            return None
        except Exception as e:
            # Missing load-info table = first run → None. Other errors propagate
            # rather than silently re-extracting the entire history.
            if looks_like_missing_table(e):
                return None
            raise

    def get_max_column_value(self, table_id: str, column: str) -> Any:
        """Get the maximum value of a column in a DuckDB table.

        ``table_id`` is the ``database.schema.table`` id callers build the same
        way for every destination.
        """
        try:
            result = self.connection.execute(
                f'SELECT MAX("{column}") as max_value '
                f"FROM {self._without_placeholder_database(table_id)}"
            ).fetchone()
        except duckdb.CatalogException:
            # Missing table or schema = first run. Anything else (an unknown
            # column, a bad id) propagates rather than passing for a first run,
            # which would silently re-extract from scratch.
            return None
        if result and result[0] is not None:
            return result[0]
        return None

    def _without_placeholder_database(self, table_id: str) -> str:
        """Drop the ``config.database`` part from a ``database.schema.table`` id.

        That name stands in for a project in ids and logs; it is not a catalog
        DuckDB can resolve, so the table is addressed as ``schema.table``.
        """
        prefix = f"{self.config.database}."
        if table_id.count(".") == 2 and table_id.startswith(prefix):
            return table_id[len(prefix) :]
        return table_id

    def execute_sql(self, sql: str, schema_name: Optional[str] = None) -> Any:
        """Execute a SQL statement against DuckDB.

        For multi-statement scripts (separated by ;), executes each
        statement individually and returns the result of the last one. Uses a
        literal/comment-aware splitter so a ``;`` inside a string literal (e.g. a
        COMMENT body) or a comment doesn't truncate the statement.

        Serialized across threads: the search_path switch and the result fetch
        must not interleave with another call on the shared connection.
        """
        with self._lock:
            return self._execute_sql(sql, schema_name)

    def execute_dml(self, sql: str, schema_name: Optional[str] = None) -> int:
        # DuckDB answers a DML statement with one row holding the affected count.
        rows = self.execute_sql(sql, schema_name)
        return int(rows[0][0]) if rows else 0

    def _execute_sql(self, sql: str, schema_name: Optional[str]) -> Any:
        from dlt_saga.utility.sql import split_sql_statements

        conn = self.connection

        prior_search_path = None
        if schema_name:
            conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"')
            # Capture the current search_path first: the SET below is scoped to
            # this call and restored in the finally. Left unrestored it leaks onto
            # the persistent connection and silently changes unqualified-name
            # resolution for every subsequent execute_sql.
            prior_search_path = conn.execute(
                "SELECT current_setting('search_path')"
            ).fetchone()[0]
            conn.execute(f'SET search_path TO "{schema_name}"')

        try:
            logger.debug(f"Executing SQL ({len(sql)} chars) in schema={schema_name}")

            # Split multi-statement scripts and execute individually
            statements = split_sql_statements(sql)
            result = None
            for stmt in statements:
                result = conn.execute(stmt)

            # Return rows that support attribute access for compatibility with BigQuery
            if result is None:
                return []

            try:
                columns = [desc[0] for desc in result.description]
                rows = result.fetchall()
            except Exception:
                return []

            return [_Row(columns, row) for row in rows]
        finally:
            if prior_search_path is not None:
                conn.execute(
                    f"SET search_path TO '{self.escape_string_literal(prior_search_path)}'"
                )

    def reset_destination_state(self, pipeline_name: str, table_name: str) -> None:
        """Reset destination state by dropping tables and metadata."""
        # Debug, not info: callers (full-refresh / destroy) own the user-facing
        # message.
        logger.debug(f"Resetting destination state for {pipeline_name}")

        conn = self.connection
        dataset = self.config.schema_name

        if not dataset:
            return

        # Drop main table
        self._drop_table_safe(conn, dataset, table_name)

        # Clean up pipeline state
        self._delete_rows_safe(
            conn,
            dataset,
            "_dlt_pipeline_state",
            "pipeline_name = ?",
            [pipeline_name],
        )

        # Clean up load info
        from dlt_saga.project_config import get_load_info_table_name

        self._delete_rows_safe(
            conn,
            dataset,
            get_load_info_table_name(),
            "pipeline_name = ? AND table_name = ?",
            [pipeline_name, table_name],
        )

        # Clean up schema version
        normalized_schema = normalize_identifier(pipeline_name, max_length=64)

        self._delete_rows_safe(
            conn,
            dataset,
            "_dlt_version",
            "schema_name = ?",
            [normalized_schema],
        )

    @staticmethod
    def _drop_table_safe(
        conn: duckdb.DuckDBPyConnection, schema: str, table: str
    ) -> None:
        """Drop a table if it exists."""
        try:
            conn.execute(f'DROP TABLE IF EXISTS "{schema}"."{table}"')
            logger.debug(f'Dropped table: "{schema}"."{table}"')
        except Exception as e:
            logger.debug(f"Could not drop table {schema}.{table}: {e}")

    @staticmethod
    def _delete_rows_safe(
        conn: duckdb.DuckDBPyConnection,
        schema: str,
        table: str,
        where: str,
        params: list,
    ) -> None:
        """Delete rows from a table, ignoring errors if table doesn't exist."""
        try:
            conn.execute(f'DELETE FROM "{schema}"."{table}" WHERE {where}', params)
        except Exception as e:
            logger.debug(f"Could not clean {schema}.{table}: {e}")

    def supports_transactions(self) -> bool:
        """DuckDB maintains a persistent connection, so BEGIN/COMMIT work across calls."""
        return True

    def clone_table(self, source_table_id: str, target_table_id: str) -> None:
        """Create a full copy of source_table as target_table in DuckDB."""
        sql = f"CREATE TABLE {target_table_id} AS SELECT * FROM {source_table_id}"
        self.execute_sql(sql)

    def rename_table(self, table_id: str, new_table_id: str) -> None:
        """Rename a DuckDB table using ALTER TABLE ... RENAME TO.

        DuckDB's RENAME TO clause takes only the new table name — no schema prefix.
        Extracts the name from the fully-qualified new_table_id.
        """
        # new_table_id format: '"schema"."new_name"' → take last component
        new_name = new_table_id.split(".")[-1].strip('"')
        sql = f"ALTER TABLE {table_id} RENAME TO {self.quote_identifier(new_name)}"
        self.execute_sql(sql)

    # -------------------------------------------------------------------------
    # SQL dialect overrides
    # -------------------------------------------------------------------------

    def current_timestamp_expression(self) -> str:
        # DuckDB treats CURRENT_TIMESTAMP as a keyword, not a scalar function:
        # the parenthesised CURRENT_TIMESTAMP() raises a Catalog Error. Use now().
        return "now()"

    def timestamp_n_days_ago(self, days: int) -> str:
        return f"now() - INTERVAL '{days}' DAY"

    def get_full_table_id(
        self, schema: str, table: str, database: Optional[str] = None
    ) -> str:
        if database:
            return f'"{database}"."{schema}"."{table}"'
        return f'"{schema}"."{table}"'

    def hash_expression(self, columns: list[str]) -> str:
        # JSON-serialise the value columns (named keys) before hashing, for
        # parity with BigQuery. The old md5(concat(COALESCE(...,''))) silently
        # missed SCD2 changes: COALESCE(...,'') conflated NULL with '', and
        # concat() had no separator at all (adjacent column values ran together,
        # so different rows could hash identically). A JSON object keeps NULL
        # distinct from '' and keeps column boundaries unambiguous.
        pairs = ", ".join(
            f"'{self.escape_string_literal(c)}', \"{c}\"" for c in columns
        )
        return f"md5(json_object({pairs}))"

    def partition_ddl(self, column: str, col_type: Optional[str] = None) -> str:
        return ""  # DuckDB doesn't support partitioning

    def cluster_ddl(self, columns: list[str]) -> str:
        return ""  # DuckDB doesn't support clustering

    def type_name(self, logical_type: str) -> str:
        type_map = {
            "string": "VARCHAR",
            "int64": "BIGINT",
            "bool": "BOOLEAN",
            "timestamp": "TIMESTAMP",
        }
        return type_map.get(logical_type, logical_type.upper())

    def cast_to_string(self, expression: str) -> str:
        return f"CAST({expression} AS VARCHAR)"

    # dlt logical types → DuckDB SQL types, matching what dlt creates on DuckDB
    # (timestamp is zone-aware, so an offset in a cast string is honoured).
    DLT_TO_DUCKDB_TYPE = {
        "text": "VARCHAR",
        "double": "DOUBLE",
        "bool": "BOOLEAN",
        "timestamp": "TIMESTAMPTZ",
        "bigint": "BIGINT",
        "date": "DATE",
        "time": "TIME",
        "decimal": "DECIMAL",
        "binary": "BLOB",
        "json": "JSON",
    }

    def dlt_type_to_native(self, dlt_type: str) -> str:
        return self.DLT_TO_DUCKDB_TYPE.get(dlt_type.lower(), dlt_type.upper())

    # The catalog spells a few types in their long form.
    TYPE_NAME_ALIASES = {
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
        "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
    }

    def normalize_type_name(self, type_name: str) -> str:
        canonical = super().normalize_type_name(type_name)
        if canonical.endswith("[]"):
            return self.normalize_type_name(canonical[:-2]) + "[]"
        return self.TYPE_NAME_ALIASES.get(canonical, canonical)

    def temporal_literal_keyword(self, column_type: str) -> Optional[str]:
        # A TIMESTAMP literal drops an offset and is then read in the session
        # time zone when compared with a zone-aware column.
        if self.normalize_type_name(column_type) == "TIMESTAMPTZ":
            return "TIMESTAMPTZ"
        return super().temporal_literal_keyword(column_type)

    def select_all_except(self, columns: Sequence[str]) -> str:
        excluded = ", ".join(self.quote_identifier(col) for col in columns)
        return f"* EXCLUDE ({excluded})"

    def _render_regex_match(self, col_sql: str, pattern: str) -> str:
        # SIMILAR TO must match the whole value; a filter's regex is a search.
        return f"regexp_matches({col_sql}, '{self.escape_string_literal(pattern)}')"

    def json_extract_scalar(self, column_sql: str, path: Tuple[str, ...]) -> str:
        # DuckDB's JSON_VALUE returns the scalar JSON-encoded ('"x"'), and every
        # JSON function raises on malformed input rather than returning NULL.
        # Guard with json_valid and unwrap the scalar with ->> '$'.
        path_literal = self._json_path_literal(path)
        return (
            f"CASE WHEN json_valid({column_sql}) "
            f"THEN json_value({column_sql}, '{path_literal}') ->> '$' END"
        )

    def json_extract_text(
        self, column_sql: str, path: Tuple[str, ...], column_type: str
    ) -> str:
        # json_extract_string reads a JSON and a VARCHAR column alike: a scalar
        # unquoted, an object or array as its JSON text, JSON null as NULL.
        return (
            f"CASE WHEN json_valid({column_sql}) "
            f"THEN json_extract_string({column_sql}, '{self._json_path_literal(path)}') END"
        )

    def json_extract_document(
        self, column_sql: str, path: Tuple[str, ...], column_type: str
    ) -> str:
        # json_extract keeps JSON null as the JSON value null; json_type names
        # it 'NULL' (and is NULL itself for a missing path).
        path_literal = self._json_path_literal(path)
        return (
            f"CASE WHEN json_valid({column_sql}) "
            f"AND json_type({column_sql}, '{path_literal}') <> 'NULL' "
            f"THEN json_extract({column_sql}, '{path_literal}') END"
        )

    def json_array_first(
        self,
        column_sql: str,
        path: Tuple[str, ...],
        element: str,
        predicate_sql: str,
        value_sql: str,
    ) -> str:
        # A wildcard path returns the elements as a list of JSON values, empty
        # for anything but an array; indexing past the end of a list is NULL.
        elements = f"json_extract({column_sql}, '{self._json_path_literal(path)}[*]')"
        return (
            f"CASE WHEN json_valid({column_sql}) THEN "
            f"([{value_sql} for {element} in {elements} if {predicate_sql}])[1] END"
        )

    def json_array_values(
        self,
        column_sql: str,
        path: Tuple[str, ...],
        element: str,
        value_sql: str,
    ) -> str:
        elements = f"json_extract({column_sql}, '{self._json_path_literal(path)}[*]')"
        value = f"{element}_value"
        return (
            f"CASE WHEN json_valid({column_sql}) THEN "
            f"[{value} for {value} in [{value_sql} for {element} in {elements}] "
            f"if {value} IS NOT NULL] END"
        )

    def array_type(self, element_type: str) -> str:
        return f"{element_type}[]"

    def empty_array(self, element_type: str) -> str:
        return f"CAST([] AS {self.array_type(element_type)})"

    def columns_query(self, database: str, schema: str, table: str) -> str:
        safe_schema = self.escape_string_literal(schema)
        safe_table = self.escape_string_literal(table)
        return f"""
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = '{safe_schema}'
            AND table_name = '{safe_table}'
            ORDER BY ordinal_position
        """

    def list_table_columns(self, dataset: str, table: str) -> list:
        rows = self.execute_sql(self.columns_query("", dataset, table))
        return [(r.column_name, r.data_type) for r in rows]

    def table_exists(self, dataset: str, table: str) -> bool:
        safe_schema = self.escape_string_literal(dataset)
        safe_table = self.escape_string_literal(table)
        rows = self.execute_sql(
            "SELECT 1 FROM duckdb_tables() "
            f"WHERE schema_name = '{safe_schema}' AND table_name = '{safe_table}' "
            "LIMIT 1"
        )
        return bool(list(rows))

    def list_tables(self, schema: str) -> List[str]:
        safe_schema = self.escape_string_literal(schema)
        rows = self.execute_sql(
            f"SELECT table_name FROM duckdb_tables() WHERE schema_name = '{safe_schema}'"
        )
        return [r.table_name for r in rows]

    def drop_table(self, dataset: str, table: str) -> None:
        """Drop a table; no-op if it does not exist."""
        self._drop_table_safe(self.connection, dataset, table)

    # --- Column / table description reconciliation -------------------------
    # dlt emits no descriptions for DuckDB, so this reconcile is DuckDB's only
    # source of column/table comments.

    def supports_description_reconcile(self) -> bool:
        return True

    def get_column_descriptions(self, dataset: str, table: str) -> Dict[str, str]:
        safe_schema = self.escape_string_literal(dataset)
        safe_table = self.escape_string_literal(table)
        rows = self.execute_sql(
            "SELECT column_name, comment FROM duckdb_columns() "
            f"WHERE schema_name = '{safe_schema}' AND table_name = '{safe_table}'"
        )
        return {r.column_name: (r.comment or "") for r in rows}

    def set_column_descriptions(
        self, dataset: str, table: str, descriptions: Dict[str, str]
    ) -> None:
        table_id = self.get_full_table_id(dataset, table)
        # Execute directly on the connection: execute_sql splits scripts on ';',
        # which would truncate a COMMENT whose text contains a semicolon (e.g. a
        # multi-key [saga:...] block or prose).
        conn = self.connection
        for column, description in descriptions.items():
            conn.execute(
                f"COMMENT ON COLUMN {table_id}.{self.quote_identifier(column)} "
                f"IS '{self.escape_string_literal(description)}'"
            )

    def get_table_description(self, dataset: str, table: str) -> Optional[str]:
        safe_schema = self.escape_string_literal(dataset)
        safe_table = self.escape_string_literal(table)
        rows = list(
            self.execute_sql(
                "SELECT comment FROM duckdb_tables() "
                f"WHERE schema_name = '{safe_schema}' AND table_name = '{safe_table}'"
            )
        )
        return rows[0].comment if rows else None

    def set_table_description(self, dataset: str, table: str, description: str) -> None:
        table_id = self.get_full_table_id(dataset, table)
        # Direct execute — see set_column_descriptions (avoid ';' script split).
        self.connection.execute(
            f"COMMENT ON TABLE {table_id} IS '{self.escape_string_literal(description)}'"
        )

    def add_column(self, dataset: str, table: str, column: str, type_name: str) -> None:
        table_id = self.get_full_table_id(dataset, table)
        self.execute_sql(
            f"ALTER TABLE {table_id} ADD COLUMN {self.quote_identifier(column)} {type_name}"
        )

    # --- Nested column evolution -------------------------------------------

    def supports_nested_evolution(self) -> bool:
        return True

    @staticmethod
    def _field_identifier(name: str) -> str:
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            return name
        return '"' + name.replace('"', '""') + '"'

    def spell_column_type(self, column_type: "ColumnType") -> str:
        from dlt_saga.historize.column_types import ARRAY, STRUCT

        if column_type.kind == ARRAY and column_type.element is not None:
            return f"{self.spell_column_type(column_type.element)}[]"
        if column_type.kind == STRUCT:
            fields = ", ".join(
                f"{self._field_identifier(name)} {self.spell_column_type(field_type)}"
                for name, field_type in column_type.fields
            )
            return f"STRUCT({fields})"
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
                literal = self.escape_string_literal(name)
                inner = self.reshape_expression(
                    f"struct_extract({expr}, '{literal}')",
                    source_type.field(name),
                    field_type,
                    _depth,
                )
                parts.append(f"{self._field_identifier(name)} := {inner}")
            return f"struct_pack({', '.join(parts)})"
        if target_type.kind == ARRAY and target_type.element is not None:
            alias = f"_e{_depth}"
            inner = self.reshape_expression(
                alias, source_type.element, target_type.element, _depth + 1
            )
            return f"list_transform({expr}, {self.lambda_sql(alias, inner)})"
        return expr

    @staticmethod
    def lambda_sql(param: str, body: str) -> str:
        """A one-parameter lambda in the syntax the installed DuckDB accepts.

        DuckDB 1.3 introduced ``lambda x: body`` and deprecated ``x -> body``,
        which later releases reject by default; earlier releases know only the
        arrow. Chosen by the installed version so the same SQL binds on both.
        """
        major, minor = (int(part) for part in duckdb.__version__.split(".")[:2])
        if (major, minor) >= (1, 3):
            return f"lambda {param}: {body}"
        return f"{param} -> {body}"

    def widen_column_type(
        self,
        dataset: str,
        table: str,
        column: str,
        current: "ColumnType",
        widened: "ColumnType",
    ) -> None:
        table_id = self.get_full_table_id(dataset, table)
        quoted = self.quote_identifier(column)
        self.execute_sql(
            f"ALTER TABLE {table_id} ALTER COLUMN {quoted} SET DATA TYPE "
            f"{self.spell_column_type(widened)} USING "
            f"{self.reshape_expression(quoted, current, widened)}"
        )
