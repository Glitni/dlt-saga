"""Date-window load batches against real DuckDB.

The unit tests show that each batch's resource is built only when asked for.
These run a real pipeline through ``BasePipeline.run`` to show what that buys:
a run that fails partway keeps the batches it had loaded, and the next run
resumes from them through the warehouse watermark.
"""

from datetime import date

import dlt
import duckdb
import pytest

from dlt_saga.pipelines.api.date_window import DateWindowApiPipeline
from dlt_saga.testing import make_pipeline_config, run_pipeline_test

_SCHEMA = "batch_test"
_TABLE = "events"

# Read by the pipeline class below; run_pipeline_test instantiates the class
# itself, so the tests steer it through this module-level dial.
_DIAL = {"today": date(2024, 3, 6), "fail_from": None, "fetched": []}


class _EventsPipeline(DateWindowApiPipeline):
    """One row per day of the window; fails on the batch starting at ``fail_from``."""

    def _today(self):
        return _DIAL["today"]

    def _fetch_window(self, start, end):
        _DIAL["fetched"].append((start, end))
        if _DIAL["fail_from"] is not None and start >= _DIAL["fail_from"]:
            raise RuntimeError(f"source unavailable for {start}")
        return [{"event_date": day} for day in self.iter_days(start, end)]


def _config(db_path, **overrides):
    config = {
        "schema_name": _SCHEMA,
        "table_name": _TABLE,
        "pipeline_name": f"batch__{_TABLE}",
        "write_disposition": "append",
        "database_path": db_path,
        "base_url": "https://api.example.com",
        "endpoint": "/events",
        "incremental_column": "event_date",
        "initial_value": "2024-03-01",
        "load_batch_days": 2,
    }
    config.update(overrides)
    return config


def _run(db_path, **overrides):
    return run_pipeline_test(
        _EventsPipeline,
        config_dict=_config(db_path, **overrides),
        schema_name=_SCHEMA,
        database_path=db_path,
    )


def _leave_pending_package(db_path, rows, **overrides):
    """Extract *rows* without loading them, as a run interrupted before its load."""
    from dlt_saga.defaults import apply_dlt_defaults
    from dlt_saga.utility.cli.context import execution_context_scope
    from dlt_saga.utility.cli.profiles import ProfileTarget

    apply_dlt_defaults()
    target = ProfileTarget(
        name="test",
        environment="dev",
        destination_type="duckdb",
        schema=_SCHEMA,
        destination_config={"database_path": db_path},
    )
    config = make_pipeline_config(
        schema_name=_SCHEMA, config_dict=_config(db_path, **overrides)
    ).config_dict
    with execution_context_scope(target):
        dlt_pipeline = _EventsPipeline(config).pipeline
        dlt_pipeline.extract(
            dlt.resource(rows, name=_TABLE, write_disposition="append")
        )
        assert dlt_pipeline.has_pending_data


def _execute(db_path, sql):
    conn = duckdb.connect(db_path)
    try:
        conn.execute(sql)
    finally:
        conn.close()


def _loaded_days(db_path):
    conn = duckdb.connect(db_path)
    try:
        rows = conn.execute(
            f"SELECT CAST(event_date AS DATE) FROM {_SCHEMA}.{_TABLE} ORDER BY 1"
        ).fetchall()
    finally:
        conn.close()
    return [row[0] for row in rows]


@pytest.fixture
def db_path(tmp_path):
    """File-backed DuckDB so state survives between runs."""
    _DIAL.update(today=date(2024, 3, 6), fail_from=None, fetched=[])
    return str(tmp_path / "batches.duckdb")


@pytest.mark.integration
class TestLoadBatches:
    def test_failed_run_keeps_the_batches_loaded_before_it(self, db_path):
        _DIAL["fail_from"] = date(2024, 3, 5)

        result = _run(db_path)

        assert not result.success
        assert "source unavailable" in result.error
        assert _loaded_days(db_path) == [date(2024, 3, day) for day in range(1, 5)]

    def test_next_run_resumes_after_the_last_loaded_batch(self, db_path):
        _DIAL["fail_from"] = date(2024, 3, 5)
        _run(db_path, overlap=0)

        _DIAL.update(fail_from=None, fetched=[])
        resumed = _run(db_path, overlap=0)

        assert resumed.success, resumed.error
        assert _DIAL["fetched"] == [(date(2024, 3, 5), date(2024, 3, 6))]
        assert _loaded_days(db_path) == [date(2024, 3, day) for day in range(1, 7)]

    def test_complete_run_loads_every_batch_once(self, db_path):
        result = _run(db_path)

        assert result.success, result.error
        assert _DIAL["fetched"] == [
            (date(2024, 3, 1), date(2024, 3, 2)),
            (date(2024, 3, 3), date(2024, 3, 4)),
            (date(2024, 3, 5), date(2024, 3, 6)),
        ]
        assert _loaded_days(db_path) == [date(2024, 3, day) for day in range(1, 7)]

    def test_replace_is_refused_before_anything_is_fetched(self, db_path):
        result = _run(db_path, write_disposition="replace")

        assert not result.success
        assert "write_disposition replace" in result.error
        assert _DIAL["fetched"] == []


@pytest.mark.integration
class TestPendingPackageBeforeBatches:
    @pytest.fixture(autouse=True)
    def _isolated_dlt_home(self, tmp_path_factory, monkeypatch):
        """A package left behind by a failed test run must not leak into the next."""
        home = str(tmp_path_factory.mktemp("home"))
        monkeypatch.setenv("HOME", home)
        monkeypatch.setenv("USERPROFILE", home)

    def test_every_batch_is_loaded_after_the_pending_package(self, db_path):
        """dlt's run(data) would load the pending package instead of batch 1."""
        pipeline_name = "batch__events_pending"
        _leave_pending_package(
            db_path, [{"event_date": date(2024, 2, 28)}], pipeline_name=pipeline_name
        )

        result = _run(db_path, pipeline_name=pipeline_name)

        assert result.success, result.error
        assert _loaded_days(db_path) == [date(2024, 2, 28)] + [
            date(2024, 3, day) for day in range(1, 7)
        ]

    def test_package_failing_terminally_is_discarded_and_the_run_extracts(
        self, db_path
    ):
        """dlt's auto-abort drops it, so there is nothing to ask the user."""
        pipeline_name = "batch__events_pending_terminal"
        _DIAL["today"] = date(2024, 3, 2)
        assert _run(db_path, pipeline_name=pipeline_name, overlap=0).success
        _execute(
            db_path,
            f"ALTER TABLE {_SCHEMA}.{_TABLE} ALTER COLUMN event_date SET NOT NULL",
        )
        _leave_pending_package(
            db_path,
            [{"event_date": None, "note": "rejected by the NOT NULL"}],
            pipeline_name=pipeline_name,
            overlap=0,
        )

        _DIAL["today"] = date(2024, 3, 6)
        result = _run(db_path, pipeline_name=pipeline_name, overlap=0)

        assert result.success, result.error
        assert _loaded_days(db_path) == [date(2024, 3, day) for day in range(1, 7)]
