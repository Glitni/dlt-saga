"""Database source: config error wording, test_connection routing, and the
falsy-``0`` incremental watermark fix."""

from unittest.mock import MagicMock, patch

import pytest

from dlt_saga.pipelines.database.client import DatabaseClient
from dlt_saga.pipelines.database.config import DatabaseConfig
from dlt_saga.pipelines.database.pipeline import DatabasePipeline

pytestmark = pytest.mark.unit


class TestConfigErrorMessages:
    """Errors name the real config keys (source_database), not a phantom
    'database' key that doesn't exist on the config surface."""

    def test_sqlite_missing_source_database(self):
        with pytest.raises(ValueError, match="source_database"):
            DatabaseConfig(database_type="sqlite", source_table="t")

    def test_sqlite_error_avoids_bare_database_key(self):
        with pytest.raises(ValueError) as exc:
            DatabaseConfig(database_type="sqlite", source_table="t")
        assert "'database'" not in str(exc.value)

    def test_generic_db_missing_host_names_source_database(self):
        with pytest.raises(ValueError, match="'host' and 'source_database'"):
            DatabaseConfig(database_type="postgres", source_table="t")


class TestPermanentErrorFastFail:
    """fetch_data retries transient errors but fails fast on permanent ones
    (bad SQL, bad credentials, missing objects) — no wasted backoff."""

    def _client(self):
        return DatabaseClient(
            DatabaseConfig(
                connection_string="postgresql://u:p@h/d",
                database_type="postgres",
                source_table="t",
                max_retries=3,
                retry_backoff_base=2,
            )
        )

    def test_permanent_error_not_retried(self):
        client = self._client()
        err = Exception('syntax error at or near "SELCT"')
        with (
            patch(
                "dlt_saga.pipelines.database.client.cx.read_sql", side_effect=err
            ) as cx_read,
            patch("dlt_saga.pipelines.database.client.time.sleep") as sleep,
        ):
            with pytest.raises(Exception, match="syntax error"):
                client.fetch_data()
        cx_read.assert_called_once()  # no retry
        sleep.assert_not_called()

    def test_transient_error_is_retried(self):
        client = self._client()
        err = Exception("connection reset by peer")
        with (
            patch(
                "dlt_saga.pipelines.database.client.cx.read_sql", side_effect=err
            ) as cx_read,
            patch("dlt_saga.pipelines.database.client.time.sleep"),
        ):
            with pytest.raises(Exception, match="connection reset"):
                client.fetch_data()
        # 1 initial + 3 retries.
        assert cx_read.call_count == 4

    def test_is_permanent_db_error_classifier(self):
        from dlt_saga.pipelines.database.client import _is_permanent_db_error

        assert _is_permanent_db_error(
            Exception("FATAL: password authentication failed")
        )
        assert _is_permanent_db_error(Exception('relation "foo" does not exist'))
        assert not _is_permanent_db_error(Exception("connection timed out"))


class TestConnectionRouting:
    """test_connection must probe via the same backend fetch_data would use —
    ConnectorX can't reach DuckDB or BigQuery-with-ADC."""

    def test_duckdb_uses_native_client_not_connectorx(self):
        client = DatabaseClient(
            DatabaseConfig(
                database_type="duckdb", source_database=":memory:", source_table="t"
            )
        )
        with (
            patch.object(client, "_fetch_from_duckdb") as duck,
            patch("dlt_saga.pipelines.database.client.cx.read_sql") as cx_read,
        ):
            assert client.test_connection() is True
        duck.assert_called_once()
        cx_read.assert_not_called()

    def test_bigquery_adc_uses_bigquery_client_not_connectorx(self):
        client = DatabaseClient(
            DatabaseConfig(database_type="bigquery", source_table="t")
        )
        with (
            patch.object(client, "_has_bigquery_credentials", return_value=False),
            patch.object(client, "_fetch_from_bigquery") as bq,
            patch("dlt_saga.pipelines.database.client.cx.read_sql") as cx_read,
        ):
            assert client.test_connection() is True
        bq.assert_called_once()
        cx_read.assert_not_called()

    def test_other_database_uses_connectorx(self):
        client = DatabaseClient(
            DatabaseConfig(
                connection_string="postgresql://u:p@h/d",
                database_type="postgres",
                source_table="t",
            )
        )
        with patch("dlt_saga.pipelines.database.client.cx.read_sql") as cx_read:
            assert client.test_connection() is True
        cx_read.assert_called_once()


class TestFalsyWatermark:
    """A legitimate incremental watermark of 0 must not be treated as 'no
    previous load' and replaced by initial_value."""

    def _pipeline(self, max_value):
        # Bypass BasePipeline.__init__ (destination/target wiring); wire only what
        # extract_data() touches.
        pipeline = object.__new__(DatabasePipeline)
        pipeline.logger = MagicMock()
        pipeline.table_name = "events"
        pipeline.destination_database = "proj"
        pipeline.config_dict = {
            "incremental": True,
            "incremental_column": "seq",
            "initial_value": 100,
        }
        pipeline.pipeline = MagicMock(dataset_name="dlt_db")
        pipeline.destination = MagicMock()
        pipeline.destination.get_max_column_value.return_value = max_value

        captured = {}

        def fake_fetch(**kwargs):
            captured.update(kwargs)
            return "arrow-table"

        pipeline.client = MagicMock()
        pipeline.client.iter_arrow.side_effect = fake_fetch
        pipeline._get_source_description = MagicMock(return_value="postgres table: t")
        return pipeline, captured

    def test_zero_watermark_used_not_initial_value(self):
        pipeline, captured = self._pipeline(max_value=0)
        with patch(
            "dlt_saga.pipelines.database.pipeline.dlt.resource",
            side_effect=lambda tbl, **kw: tbl,
        ):
            pipeline.extract_data()
        # 0 is a real watermark — must be forwarded, not swallowed to initial_value.
        assert captured["incremental_value"] == 0

    def test_none_watermark_falls_back_to_initial_value(self):
        pipeline, captured = self._pipeline(max_value=None)
        with patch(
            "dlt_saga.pipelines.database.pipeline.dlt.resource",
            side_effect=lambda tbl, **kw: tbl,
        ):
            pipeline.extract_data()
        assert captured["incremental_value"] == 100


class TestIterArrow:
    """iter_arrow streams a BigQuery client read as Arrow record batches,
    retrying only the query, and hands every other source over as one table."""

    def _client(self):
        return DatabaseClient(
            DatabaseConfig(
                database_type="bigquery",
                source_database="proj",
                source_table="t",
                max_retries=2,
                retry_backoff_base=2,
            )
        )

    def _bq_client(self, rows):
        bq = MagicMock()
        bq.query.return_value.result.return_value = rows
        return bq

    def _rows(self, batches, total_rows):
        rows = MagicMock()
        rows.total_rows = total_rows
        rows.to_arrow_iterable.return_value = iter(batches)
        return rows

    def _iter(self, client, bq):
        context = MagicMock()
        context.get_database.return_value = "proj"
        with (
            patch(
                "dlt_saga.utility.cli.context.get_execution_context",
                return_value=context,
            ),
            patch(
                "dlt_saga.utility.gcp.client_pool.bigquery_pool.get_client",
                return_value=bq,
            ),
            patch("dlt_saga.pipelines.database.client.time.sleep"),
            patch.object(client, "_has_bigquery_credentials", return_value=False),
        ):
            return client.iter_arrow()

    @staticmethod
    def _batch(*ids):
        import pyarrow as pa

        return pa.record_batch([pa.array(ids)], names=["id"])

    def test_streams_batches_and_closes_storage_client(self):
        first, second = self._batch(1, 2), self._batch(3)
        rows = self._rows([first, second], total_rows=3)
        bq = self._bq_client(rows)

        batches = self._iter(self._client(), bq)
        bq._ensure_bqstorage_client.assert_not_called()  # nothing read yet

        assert list(batches) == [first, second]
        storage = bq._ensure_bqstorage_client.return_value
        rows.to_arrow_iterable.assert_called_once_with(bqstorage_client=storage)
        storage.transport.close.assert_called_once()

    def test_empty_result_yields_schema_bearing_table(self):
        rows = self._rows([], total_rows=0)
        bq = self._bq_client(rows)

        assert list(self._iter(self._client(), bq)) == [rows.to_arrow.return_value]
        rows.to_arrow.assert_called_once_with(create_bqstorage_client=False)
        bq._ensure_bqstorage_client.assert_not_called()

    def test_query_is_retried_on_server_error(self):
        from google.api_core.exceptions import InternalServerError

        batch = self._batch(1)
        rows = self._rows([batch], total_rows=1)
        bq = MagicMock()
        bq.query.return_value.result.side_effect = [
            InternalServerError("backend error"),
            rows,
        ]

        assert list(self._iter(self._client(), bq)) == [batch]
        assert bq.query.call_count == 2

    def test_other_sources_yield_one_table(self):
        client = DatabaseClient(
            DatabaseConfig(
                connection_string="postgresql://u:p@h/d",
                database_type="postgres",
                source_table="t",
            )
        )
        with patch.object(client, "fetch_data", return_value="table") as fetch:
            assert list(client.iter_arrow(5, "seq")) == ["table"]
        fetch.assert_called_once_with(5, "seq", "arrow")

    def test_fetch_data_still_returns_a_table(self):
        rows = self._rows([], total_rows=3)
        bq = self._bq_client(rows)
        client = self._client()
        context = MagicMock()
        context.get_database.return_value = "proj"
        with (
            patch(
                "dlt_saga.utility.cli.context.get_execution_context",
                return_value=context,
            ),
            patch(
                "dlt_saga.utility.gcp.client_pool.bigquery_pool.get_client",
                return_value=bq,
            ),
            patch.object(client, "_has_bigquery_credentials", return_value=False),
        ):
            assert client.fetch_data() is rows.to_arrow.return_value
        rows.to_arrow_iterable.assert_not_called()


class TestFetchFromDuckdb:
    """Reads a real DuckDB file into every supported return type."""

    @pytest.fixture
    def client(self, tmp_path):
        import duckdb

        path = str(tmp_path / "source.duckdb")
        with duckdb.connect(path) as conn:
            conn.execute(
                "CREATE TABLE t AS SELECT 1 AS id, "
                "TIMESTAMPTZ '2026-01-01 10:00:00+00' AS ts"
            )
        return DatabaseClient(
            DatabaseConfig(
                database_type="duckdb", source_database=path, source_table="t"
            )
        )

    def test_arrow_strips_timezones(self, client):
        import pyarrow as pa

        table = client._fetch_from_duckdb("SELECT * FROM t", "arrow")
        assert table.num_rows == 1
        assert table.schema.field("ts").type == pa.timestamp("us")

    @pytest.mark.parametrize("return_type", ["pandas", "polars"])
    def test_dataframes(self, client, return_type):
        assert len(client._fetch_from_duckdb("SELECT * FROM t", return_type)) == 1

    def test_query_without_result_set_is_rejected(self, client):
        # DuckDB 1.x returns None from sql() for a statement with no result set
        conn = MagicMock()
        conn.sql.return_value = None
        with (
            patch("duckdb.connect", return_value=conn),
            pytest.raises(ValueError, match="no result set"),
        ):
            client._fetch_from_duckdb("CREATE TABLE u (id INT)", "arrow")
        conn.close.assert_called_once()
