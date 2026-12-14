"""Integration tests for native_load state semantics against real DuckDB.

The unit tests in tests/unit/test_native_load_state.py mock execute_sql, so they
can't exercise the actual SQL. These run the queries against in-memory DuckDB to
validate latest-event-wins dedup — notably that a trailing 'failed' row re-enables
a file for retry rather than being shadowed by its own 'started' row.
"""

from datetime import datetime, timezone
from unittest.mock import patch

import pytest

from dlt_saga.destinations.duckdb.config import DuckDBDestinationConfig
from dlt_saga.destinations.duckdb.destination import DuckDBDestination
from dlt_saga.pipelines.native_load import state
from dlt_saga.pipelines.native_load.state import NativeLoadStateManager, make_load_id

_DS = "nl_state"


@pytest.fixture
def state_manager():
    dest = DuckDBDestination(
        DuckDBDestinationConfig(
            project_id="test",
            location="local",
            schema_name=_DS,
            database_path=":memory:",
        )
    )
    mgr = NativeLoadStateManager(dest, _DS)
    mgr.ensure_table_exists()
    yield mgr
    dest.close()


@pytest.mark.integration
class TestFailedFileShadowing:
    def test_trailing_failed_row_re_enables_file(self, state_manager):
        # A failed chunk writes both a 'started' and a later 'failed' row for the
        # same file. The file must NOT be treated as loaded/in-progress — a retry
        # has to pick it back up.
        uri = "gs://b/f1.parquet"
        rows = [(uri, "20240101", 1)]
        load_ids, started = state_manager.record_loads_started_bulk("p", rows)
        state_manager.record_loads_failed_bulk(
            "p", rows, load_ids, error="boom", started_at=started
        )
        assert (uri, 1) not in state_manager.get_loaded_uri_generations("p")

    def test_success_row_marks_file_loaded(self, state_manager):
        uri = "gs://b/ok.parquet"
        rows = [(uri, "20240101", 1)]
        load_ids, started = state_manager.record_loads_started_bulk("p", rows)
        state_manager.record_loads_success_bulk("p", rows, load_ids, "job", {}, started)
        assert (uri, 1) in state_manager.get_loaded_uri_generations("p")

    def test_fresh_started_row_is_in_progress(self, state_manager):
        # A lone fresh 'started' row (no terminal event yet) is assumed to be a
        # concurrent run and is not re-attempted.
        uri = "gs://b/inflight.parquet"
        state_manager.record_loads_started_bulk("p", [(uri, "20240101", 1)])
        assert (uri, 1) in state_manager.get_loaded_uri_generations("p")

    def test_success_then_new_generation_failure_only_reloads_new_gen(
        self, state_manager
    ):
        # gen 1 succeeded; the file was overwritten (gen 2) and that load failed.
        # Only gen 2 should be re-enabled — gen 1 stays loaded.
        uri = "gs://b/versioned.parquet"
        g1 = [(uri, "20240101", 1)]
        ids1, s1 = state_manager.record_loads_started_bulk("p", g1)
        state_manager.record_loads_success_bulk("p", g1, ids1, "job", {}, s1)
        g2 = [(uri, "20240102", 2)]
        ids2, s2 = state_manager.record_loads_started_bulk("p", g2)
        state_manager.record_loads_failed_bulk(
            "p", g2, ids2, error="boom", started_at=s2
        )

        loaded = state_manager.get_loaded_uri_generations("p")
        assert (uri, 1) in loaded
        assert (uri, 2) not in loaded


@pytest.mark.integration
class TestLatestView:
    def test_view_holds_the_latest_event_per_file(self, state_manager):
        rows = [("gs://b/f1.parquet", "20240101", 1)]
        load_ids, started = state_manager.record_loads_started_bulk("p", rows)
        state_manager.record_loads_success_bulk("p", rows, load_ids, "job", {}, started)

        view_id = state_manager._dest.get_full_table_id(_DS, state_manager._view)
        events = state_manager._dest.execute_sql(f"SELECT * FROM {view_id}")

        assert [e.status for e in events] == ["success"]
        assert not hasattr(events[0], "rn")

    @pytest.mark.parametrize("outcome", ["success", "failed"])
    def test_terminal_event_wins_at_the_started_timestamp(self, state_manager, outcome):
        """A load that finishes within the clock's resolution."""
        rows = [("gs://b/f1.parquet", "20240101", 1)]
        instant = datetime(2026, 1, 1, tzinfo=timezone.utc)

        class _FrozenClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return instant

        with patch.object(state, "datetime", _FrozenClock):
            load_ids, started = state_manager.record_loads_started_bulk("p", rows)
            if outcome == "success":
                state_manager.record_loads_success_bulk(
                    "p", rows, load_ids, "job", {}, started
                )
            else:
                state_manager.record_loads_failed_bulk(
                    "p", rows, load_ids, error="boom", started_at=started
                )

        view_id = state_manager._dest.get_full_table_id(_DS, state_manager._view)
        events = state_manager._dest.execute_sql(f"SELECT * FROM {view_id}")

        assert [e.status for e in events] == [outcome]


@pytest.mark.integration
class TestGetLoadedLoadIds:
    def test_load_ids_agree_with_uri_generations(self, state_manager):
        # get_loaded_load_ids must apply the same latest-event-wins filter as
        # get_loaded_uri_generations and project the deterministic load_id, so
        # flat-mode's recomputed ids line up 1:1 with the loaded tuples.
        loaded = [("gs://b/ok.parquet", "20240101", 1)]
        failed = [("gs://b/bad.parquet", "20240102", 1)]
        ids_ok, s_ok = state_manager.record_loads_started_bulk("p", loaded)
        state_manager.record_loads_success_bulk("p", loaded, ids_ok, "job", {}, s_ok)
        ids_bad, s_bad = state_manager.record_loads_started_bulk("p", failed)
        state_manager.record_loads_failed_bulk(
            "p", failed, ids_bad, error="boom", started_at=s_bad
        )

        load_ids = state_manager.get_loaded_load_ids("p")
        expected = {
            make_load_id("p", uri, gen)
            for uri, gen in state_manager.get_loaded_uri_generations("p")
        }
        assert load_ids == expected
        assert make_load_id("p", "gs://b/ok.parquet", 1) in load_ids
        assert make_load_id("p", "gs://b/bad.parquet", 1) not in load_ids

    def test_load_ids_are_read_without_the_source_uri(self, state_manager):
        """The id stands for (uri, generation), so the widest column isn't read."""
        sql = state_manager._loaded_filtered_sql("p", None, "load_id")

        assert "source_uri" not in sql
        assert "PARTITION BY load_id" in sql
        assert "PARTITION BY source_uri, generation" in (
            state_manager._loaded_filtered_sql("p", None, "source_uri, generation")
        )
