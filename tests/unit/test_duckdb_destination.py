"""Unit tests for DuckDB destination dialect methods."""

import pytest


@pytest.mark.unit
class TestDuckDBTimestampNDaysAgo:
    def test_returns_duckdb_interval_syntax(self):
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            assert dest.timestamp_n_days_ago(7) == "now() - INTERVAL '7' DAY"
            assert dest.timestamp_n_days_ago(0) == "now() - INTERVAL '0' DAY"
            assert dest.timestamp_n_days_ago(365) == "now() - INTERVAL '365' DAY"
        finally:
            dest.close()

    def test_expression_is_valid_duckdb_sql(self):
        """Verify the expression executes without error in DuckDB."""
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            expr = dest.timestamp_n_days_ago(30)
            rows = dest.execute_sql(f"SELECT ({expr})::DATE AS d")
            assert len(rows) == 1
            assert rows[0][0] is not None
        finally:
            dest.close()

    def test_expression_does_not_use_bigquery_syntax(self):
        """CURRENT_TIMESTAMP() is BigQuery syntax and must not appear."""
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            expr = dest.timestamp_n_days_ago(7)
            assert "CURRENT_TIMESTAMP" not in expr
        finally:
            dest.close()


@pytest.mark.unit
class TestDuckDBFullTableId:
    def test_two_part_by_default(self):
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            assert dest.get_full_table_id("my_schema", "my_table") == (
                '"my_schema"."my_table"'
            )
        finally:
            dest.close()

    def test_database_override_prepends_catalog(self):
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            assert dest.get_full_table_id(
                "my_schema", "my_table", database="other_cat"
            ) == ('"other_cat"."my_schema"."my_table"')
        finally:
            dest.close()


@pytest.mark.unit
class TestDuckDBHashExpression:
    """Change-detection hash must not conflate NULL with '' and must keep column
    boundaries unambiguous (the old md5(concat(COALESCE(...,''))) did both,
    silently missing SCD2 changes)."""

    def test_shape_uses_json_not_naive_concat(self):
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            expr = dest.hash_expression(["a", "b"])
            assert "json_object" in expr
            assert "md5(" in expr
            assert "COALESCE" not in expr
            assert "concat(" not in expr
        finally:
            dest.close()

    def test_distinguishes_null_empty_and_separator_cases(self):
        """(NULL,'x') vs ('','x') and ('a|b','c') vs ('a','b|c') must all hash
        differently — each collided under the old expression."""
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            dest.execute_sql("CREATE TABLE t (a VARCHAR, b VARCHAR)")
            dest.execute_sql(
                "INSERT INTO t VALUES (NULL,'x'), ('','x'), ('a|b','c'), ('a','b|c')"
            )
            expr = dest.hash_expression(["a", "b"])
            rows = dest.execute_sql(f"SELECT {expr} AS h FROM t")
            hashes = [r[0] for r in rows]
            assert len(set(hashes)) == len(hashes)
        finally:
            dest.close()


@pytest.mark.unit
class TestDuckDBQuoteIdentifier:
    def test_plain_identifier_double_quoted(self):
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            assert dest.quote_identifier("my_col") == '"my_col"'
        finally:
            dest.close()

    def test_embedded_double_quote_is_doubled(self):
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            # A " in the name must be doubled so it can't terminate the
            # identifier early.
            assert dest.quote_identifier('a"b') == '"a""b"'
        finally:
            dest.close()

    def test_reserved_word_column_round_trips(self):
        """A reserved-word column name survives a real CREATE/INSERT/SELECT once
        quoted — the point of routing DDL through quote_identifier."""
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            col = dest.quote_identifier("select")
            dest.execute_sql(f"CREATE TABLE t ({col} INTEGER)")
            dest.execute_sql(f"INSERT INTO t ({col}) VALUES (1)")
            rows = dest.execute_sql(f"SELECT {col} FROM t")
            assert rows[0][0] == 1
        finally:
            dest.close()


@pytest.mark.unit
class TestDuckDBExecuteSqlSearchPath:
    """execute_sql(schema_name=...) sets search_path for the call but must
    restore it — otherwise the persistent connection keeps the last schema and
    unqualified names in later calls resolve to the wrong schema."""

    def test_search_path_restored_after_call(self):
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            conn = dest.connection
            before = conn.execute("SELECT current_setting('search_path')").fetchone()[0]
            dest.execute_sql("SELECT 1", schema_name="scratch")
            after = conn.execute("SELECT current_setting('search_path')").fetchone()[0]
            assert after == before
        finally:
            dest.close()

    def test_search_path_restored_even_on_error(self):
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            conn = dest.connection
            before = conn.execute("SELECT current_setting('search_path')").fetchone()[0]
            with pytest.raises(Exception):
                dest.execute_sql("SELECT * FROM does_not_exist", schema_name="scratch")
            after = conn.execute("SELECT current_setting('search_path')").fetchone()[0]
            assert after == before
        finally:
            dest.close()


@pytest.mark.unit
class TestDuckDBSaveLoadInfo:
    def test_does_not_mutate_caller_records(self):
        """save_load_info stamps _dlt ids and serializes datetimes — it must do so
        on copies, not the caller's dicts (reused for other destinations)."""
        import copy
        from datetime import datetime

        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            dest.connection.execute('CREATE SCHEMA IF NOT EXISTS "test"')
            records = [
                {
                    "pipeline_name": "p",
                    "table_name": "t",
                    "row_count": 3,
                    "started_at": datetime(2026, 1, 1, 12, 0, 0),
                }
            ]
            snapshot = copy.deepcopy(records)
            dest.save_load_info("test", records)
            assert records == snapshot
            # No system ids leaked into the caller's dict; datetime left intact.
            assert "_dlt_load_id" not in records[0]
            assert "_dlt_id" not in records[0]
            assert isinstance(records[0]["started_at"], datetime)
        finally:
            dest.close()


@pytest.fixture
def events_destination():
    """A DuckDB destination holding ``raw.events`` with two dated rows."""
    from dlt_saga.testing import make_destination

    dest = make_destination()
    dest.connection.execute('CREATE SCHEMA "raw"')
    dest.connection.execute(
        "CREATE TABLE raw.events AS SELECT * FROM (VALUES "
        "(DATE '2024-03-01'), (DATE '2024-03-04')) AS t(event_date)"
    )
    yield dest
    dest.close()


@pytest.mark.unit
class TestDuckDBMaxColumnValue:
    def test_reads_the_table_behind_a_database_qualified_id(self, events_destination):
        """Incremental pipelines build the id as ``database.schema.table``; the
        database part is a placeholder DuckDB has no catalog for."""
        from datetime import date

        dest = events_destination
        table_id = f"{dest.config.database}.raw.events"

        assert dest.get_max_column_value(table_id, "event_date") == date(2024, 3, 4)

    def test_reads_a_schema_qualified_id(self, events_destination):
        from datetime import date

        value = events_destination.get_max_column_value("raw.events", "event_date")

        assert value == date(2024, 3, 4)

    def test_schema_named_like_the_placeholder_is_not_stripped(self):
        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            schema = dest.config.database
            dest.connection.execute(f'CREATE SCHEMA "{schema}"')
            dest.connection.execute(f'CREATE TABLE "{schema}".events AS SELECT 7 AS n')

            assert dest.get_max_column_value(f"{schema}.events", "n") == 7
        finally:
            dest.close()

    def test_empty_table_has_no_value(self, events_destination):
        dest = events_destination
        dest.connection.execute("DELETE FROM raw.events")

        table_id = f"{dest.config.database}.raw.events"
        assert dest.get_max_column_value(table_id, "event_date") is None

    @pytest.mark.parametrize("table", ["raw.missing", "no_such_schema.events"])
    def test_missing_table_or_schema_is_a_first_run(self, events_destination, table):
        dest = events_destination
        table_id = f"{dest.config.database}.{table}"

        assert dest.get_max_column_value(table_id, "event_date") is None

    def test_unknown_column_is_not_mistaken_for_a_first_run(self, events_destination):
        import duckdb

        dest = events_destination
        table_id = f"{dest.config.database}.raw.events"

        with pytest.raises(duckdb.BinderException):
            dest.get_max_column_value(table_id, "no_such_col")

    def test_unknown_catalog_is_not_mistaken_for_a_first_run(self, events_destination):
        import duckdb

        with pytest.raises(duckdb.BinderException):
            events_destination.get_max_column_value(
                "other_catalog.raw.events", "event_date"
            )


@pytest.mark.unit
class TestDuckDBConcurrentExecuteSql:
    """`saga report` queries from a thread pool over one shared connection.

    Each call switches search_path and reads its own result; unserialized, the
    calls interleave and return another schema's rows (or fail outright).
    """

    def test_parallel_queries_each_see_their_own_schema(self):
        from concurrent.futures import ThreadPoolExecutor

        from dlt_saga.testing import make_destination

        dest = make_destination()
        try:
            for schema in ("a", "b"):
                dest.execute_sql(f"CREATE TABLE t AS SELECT '{schema}' AS v", schema)

            def query(i):
                schema = "ab"[i % 2]
                return schema, [
                    row.v for row in dest.execute_sql("SELECT v FROM t", schema)
                ]

            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(query, range(400)))
        finally:
            dest.close()

        assert all(rows == [schema] for schema, rows in results)
