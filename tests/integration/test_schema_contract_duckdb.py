"""Schema contracts against real DuckDB.

Runs a pipeline several times over one database file, changing the rows and the
config between runs, and asserts on what DuckDB holds afterwards: a refused load
writes nothing and leaves nothing behind for the next run, and a column declared
in the config is admitted where an undeclared one is not.
"""

import decimal

import dlt
import duckdb
import pyarrow as pa
import pytest

from dlt_saga.pipelines.base_pipeline import BasePipeline, local_pipelines_dir
from dlt_saga.testing import run_pipeline_test

_SCHEMA = "contract_test"
# A separator in the name, as the dev naming of every table has.
_TABLE = "shop__orders"

# Rows for the next run, read by the pipeline classes below.
_ROWS = {"rows": []}


class _OrdersPipeline(BasePipeline):
    def extract_data(self):
        return [(dlt.resource(list(_ROWS["rows"]), name=self.table_name), "orders")]


class _ArrowOrdersPipeline(BasePipeline):
    def extract_data(self):
        table = pa.Table.from_pylist(list(_ROWS["rows"]))
        return [(dlt.resource(table, name=self.table_name), "orders")]


def _run(pipeline_class, db_path, rows, full_refresh=False, **config):
    _ROWS["rows"] = rows
    return run_pipeline_test(
        pipeline_class,
        config_dict={
            "schema_name": _SCHEMA,
            "table_name": _TABLE,
            "pipeline_name": f"contract__{_TABLE}",
            "write_disposition": "append",
            "database_path": db_path,
            **config,
        },
        schema_name=_SCHEMA,
        database_path=db_path,
        full_refresh=full_refresh,
    )


def _drop_working_directory(db_path):
    """Leave the pipeline's schema at the destination only, as a new worker finds it."""
    dlt.pipeline(
        pipeline_name=f"contract__{_TABLE}",
        destination=dlt.destinations.duckdb(db_path),
        dataset_name=_SCHEMA,
        pipelines_dir=local_pipelines_dir("duckdb", "local", _SCHEMA),
    ).drop()


def _query(db_path, sql):
    conn = duckdb.connect(db_path)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def _ids(db_path):
    return [
        r[0] for r in _query(db_path, f"SELECT id FROM {_SCHEMA}.{_TABLE} ORDER BY id")
    ]


def _columns(db_path):
    rows = _query(
        db_path,
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_schema = '{_SCHEMA}' AND table_name = '{_TABLE}'",
    )
    return {r[0] for r in rows}


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / "contract.duckdb")


@pytest.mark.integration
class TestFrozenColumns:
    def test_first_load_creates_undeclared_columns(self, db_path):
        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 1, "name": "a"}],
            schema_contract="freeze",
            columns={"id": {"data_type": "bigint"}},
        )

        assert result.success, result.error
        assert {"id", "name"} <= _columns(db_path)

    def test_new_column_is_refused_and_nothing_is_written(self, db_path):
        _run(_OrdersPipeline, db_path, [{"id": 1}], schema_contract="freeze")

        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x"}],
            schema_contract="freeze",
        )

        assert not result.success
        assert "Schema contract violated" in result.error
        assert "extra" in result.error
        assert _ids(db_path) == [1]
        assert "extra" not in _columns(db_path)

    def test_refused_load_does_not_block_the_next_run(self, db_path):
        _run(_OrdersPipeline, db_path, [{"id": 1}], schema_contract="freeze")
        _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x"}],
            schema_contract="freeze",
        )

        recovered = _run(
            _OrdersPipeline, db_path, [{"id": 3}], schema_contract="freeze"
        )

        assert recovered.success, recovered.error
        assert _ids(db_path) == [1, 3]

    @pytest.mark.parametrize("pipeline_class", [_OrdersPipeline, _ArrowOrdersPipeline])
    def test_declared_column_is_accepted(self, db_path, pipeline_class):
        _run(pipeline_class, db_path, [{"id": 1}], schema_contract="freeze")

        result = _run(
            pipeline_class,
            db_path,
            [{"id": 2, "extra": "x"}],
            schema_contract="freeze",
            columns={"extra": {"data_type": "text"}},
        )

        assert result.success, result.error
        assert _query(
            db_path, f"SELECT id, extra FROM {_SCHEMA}.{_TABLE} ORDER BY id"
        ) == [(1, None), (2, "x")]

    def test_undeclared_column_is_refused_beside_a_declared_one(self, db_path):
        _run(_OrdersPipeline, db_path, [{"id": 1}], schema_contract="freeze")

        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x", "other": 1}],
            schema_contract="freeze",
            columns={"extra": {"data_type": "text"}},
        )

        assert not result.success
        assert "other" in result.error
        assert _ids(db_path) == [1]

    def test_full_refresh_recreates_the_table_with_new_columns(self, db_path):
        _run(_OrdersPipeline, db_path, [{"id": 1}], schema_contract="freeze")

        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x"}],
            full_refresh=True,
            schema_contract="freeze",
        )

        assert result.success, result.error
        assert _ids(db_path) == [2]
        assert "extra" in _columns(db_path)

    def test_declared_column_is_accepted_without_a_working_directory(self, db_path):
        _run(_OrdersPipeline, db_path, [{"id": 1}], schema_contract="freeze")
        _drop_working_directory(db_path)

        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x", "other": 1}],
            schema_contract="freeze",
            columns={"extra": {"data_type": "text"}},
        )
        assert not result.success
        assert "other" in result.error

        _drop_working_directory(db_path)
        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x"}],
            schema_contract="freeze",
            columns={"extra": {"data_type": "text"}},
        )
        assert result.success, result.error
        assert _ids(db_path) == [1, 2]

    def test_refused_declaration_can_be_corrected(self, db_path):
        """A declaration the data's type contradicts must not outlive its run."""
        rows = [{"id": 2, "extra": decimal.Decimal("1.25")}]
        _run(_ArrowOrdersPipeline, db_path, [{"id": 1}], schema_contract="freeze")

        refused = _run(
            _ArrowOrdersPipeline,
            db_path,
            rows,
            schema_contract="freeze",
            columns={"extra": {"data_type": "decimal"}},
        )
        assert not refused.success
        assert "precision" in refused.error

        corrected = _run(
            _ArrowOrdersPipeline,
            db_path,
            rows,
            schema_contract="freeze",
            columns={"extra": {"data_type": "decimal", "precision": 3, "scale": 2}},
        )
        assert corrected.success, corrected.error
        assert _ids(db_path) == [1, 2]

    def test_contract_holds_beside_a_row_guard(self, db_path):
        config = {"schema_contract": "freeze", "min_rows": 1}
        _run(_OrdersPipeline, db_path, [{"id": 1}], **config)

        refused = _run(_OrdersPipeline, db_path, [{"id": 2, "extra": "x"}], **config)
        assert not refused.success
        assert "Schema contract violated" in refused.error

        accepted = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x"}],
            columns={"extra": {"data_type": "text"}},
            **config,
        )
        assert accepted.success, accepted.error
        assert _ids(db_path) == [1, 2]

    def test_columns_evolve_when_only_data_type_is_frozen(self, db_path):
        contract = {"data_type": "freeze"}
        _run(_OrdersPipeline, db_path, [{"id": 1}], schema_contract=contract)

        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x"}],
            schema_contract=contract,
        )

        assert result.success, result.error
        assert "extra" in _columns(db_path)


@pytest.mark.integration
class TestFrozenDataType:
    def test_value_that_does_not_fit_is_refused(self, db_path):
        contract = {"data_type": "freeze"}
        _run(_OrdersPipeline, db_path, [{"id": 1, "qty": 5}], schema_contract=contract)

        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "qty": "many"}],
            schema_contract=contract,
        )

        assert not result.success
        assert "Schema contract violated" in result.error
        assert _ids(db_path) == [1]
        assert "qty__v_text" not in _columns(db_path)

    def test_without_a_contract_the_value_gets_a_variant_column(self, db_path):
        _run(_OrdersPipeline, db_path, [{"id": 1, "qty": 5}])

        result = _run(_OrdersPipeline, db_path, [{"id": 2, "qty": "many"}])

        assert result.success, result.error
        assert "qty__v_text" in _columns(db_path)


@pytest.mark.integration
class TestDiscardModes:
    def test_discard_value_loads_the_row_without_the_new_column(self, db_path):
        contract = {"columns": "discard_value"}
        _run(_OrdersPipeline, db_path, [{"id": 1}], schema_contract=contract)

        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x"}],
            schema_contract=contract,
        )

        assert result.success, result.error
        assert _ids(db_path) == [1, 2]
        assert "extra" not in _columns(db_path)

    def test_discard_row_drops_the_row_with_the_new_column(self, db_path):
        contract = {"columns": "discard_row"}
        _run(_OrdersPipeline, db_path, [{"id": 1}], schema_contract=contract)

        result = _run(
            _OrdersPipeline,
            db_path,
            [{"id": 2, "extra": "x"}, {"id": 3}],
            schema_contract=contract,
        )

        assert result.success, result.error
        assert _ids(db_path) == [1, 3]
