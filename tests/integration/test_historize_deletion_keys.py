"""Integration tests for ``historize.deletion_keys``: deletions read from key sweeps.

The source is an incremental feed (each load holds only the records sent in
it), so a deleted record simply stops arriving. A second table holds key
sweeps: every load of it lists the keys that exist in the source.
"""

from datetime import datetime, timedelta, timezone

import pytest

from dlt_saga.destinations.duckdb.config import DuckDBDestinationConfig
from dlt_saga.destinations.duckdb.destination import DuckDBDestination
from dlt_saga.historize.config import HistorizeConfig
from dlt_saga.historize.runner import HistorizeRunner

SCHEMA = "test_deletion_keys"
SOURCE_TABLE = "orders"
KEYS_TABLE = "orders_keys"
RECENT_KEYS_TABLE = "orders_keys_recent"
TARGET_TABLE = "orders_historized"

pytestmark = pytest.mark.integration


@pytest.fixture
def dest():
    cfg = DuckDBDestinationConfig(
        project_id="test",
        location="local",
        schema_name=SCHEMA,
        database_path=":memory:",
    )
    destination = DuckDBDestination(cfg)
    destination.execute_sql(
        f"""
        CREATE TABLE "{SCHEMA}"."{SOURCE_TABLE}" (
            id INTEGER,
            status VARCHAR,
            modified_at TIMESTAMP,
            _dlt_ingested_at TIMESTAMP
        )
        """,
        SCHEMA,
    )
    for table in (KEYS_TABLE, RECENT_KEYS_TABLE):
        destination.execute_sql(
            f"""
            CREATE TABLE "{SCHEMA}"."{table}" (
                id INTEGER,
                modified_at TIMESTAMP,
                _dlt_ingested_at TIMESTAMP
            )
            """,
            SCHEMA,
        )
    yield destination
    destination.close()


def _load(dest, at, rows):
    """Load ``(id, status, modified_at)`` rows into the source, stamped ``at``."""
    values = ", ".join(
        f"({i}, '{status}', TIMESTAMP '{modified}', TIMESTAMP '{at}')"
        for i, status, modified in rows
    )
    dest.execute_sql(f'INSERT INTO "{SCHEMA}"."{SOURCE_TABLE}" VALUES {values}', SCHEMA)


def _sweep(dest, at, keys, table=KEYS_TABLE, recorded=True):
    """Load one key sweep stamped ``at``: ``id`` or ``(id, modified_at)`` entries.

    ``recorded=False`` leaves out the load record a completed load writes.
    """
    entries = [key if isinstance(key, tuple) else (key, "2026-01-01") for key in keys]
    values = ", ".join(
        f"({i}, TIMESTAMP '{modified}', TIMESTAMP '{at}')" for i, modified in entries
    )
    dest.execute_sql(f'INSERT INTO "{SCHEMA}"."{table}" VALUES {values}', SCHEMA)
    if recorded:
        _record_load(dest, at, table)


def _record_load(dest, at, table=KEYS_TABLE):
    """Record a completed load of a key pipeline whose rows are stamped ``at``."""
    stamp = datetime.fromisoformat(at).replace(tzinfo=timezone.utc)
    dest.save_load_info(
        SCHEMA,
        [
            {
                "pipeline_name": table,
                "table_name": table,
                "row_count": 1,
                "started_at": stamp - timedelta(seconds=5),
                "finished_at": stamp + timedelta(seconds=5),
            }
        ],
    )


def _runner(
    dest, *, deletion_keys=None, full_refresh=False, historize_from=None, **overrides
):
    settings = {
        "primary_key": ["id"],
        "delivery": "incremental",
        "deletion_keys": deletion_keys or [{"pipeline": "orders_keys"}],
        **overrides,
    }
    return HistorizeRunner(
        pipeline_name="test__orders",
        historize_config=HistorizeConfig(**settings),
        destination=dest,
        database="test",
        schema=SCHEMA,
        source_table_name=SOURCE_TABLE,
        target_table_name=TARGET_TABLE,
        config_dict={"write_disposition": "append+historize", "primary_key": ["id"]},
        full_refresh=full_refresh,
        historize_from=historize_from,
        deletion_key_tables={
            "orders_keys": (SCHEMA, KEYS_TABLE),
            "orders_keys_recent": (SCHEMA, RECENT_KEYS_TABLE),
        },
    )


def _run(dest, **kwargs):
    stats = _runner(dest, **kwargs).run()
    assert stats["status"] == "completed", stats.get("error")
    return stats


def _history(dest, key):
    """``(valid_from, valid_to, is_deleted, status)`` rows of one key, in order."""
    result = dest.connection.execute(
        f"""
        SELECT CAST(_dlt_valid_from AS VARCHAR), CAST(_dlt_valid_to AS VARCHAR),
               _dlt_is_deleted, status
        FROM "{SCHEMA}"."{TARGET_TABLE}"
        WHERE id = {key}
        ORDER BY _dlt_valid_from
        """
    )
    return [
        (vf[:19], vt[:19] if vt else None, d, s) for vf, vt, d, s in result.fetchall()
    ]


D1, D2, D3, D4 = (f"2026-03-0{day} 06:00:00" for day in range(1, 5))
S1, S2, S3, S4 = (f"2026-03-0{day} 07:00:00" for day in range(1, 5))


class TestScd2Deletions:
    def test_missing_key_gets_a_deletion_marker(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest)
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])

        stats = _run(dest)

        assert stats["deleted_rows"] == 1
        assert _history(dest, 2) == [
            (D1, S2, False, "new"),
            (S2, None, True, "new"),
        ]
        assert _history(dest, 1) == [
            (D1, D2, False, "new"),
            (D2, None, False, "paid"),
        ]

    def test_sweep_alone_triggers_a_run(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest)
        _load(dest, D2, [(1, "paid", D2)])
        _run(dest)
        _sweep(dest, S2, [1])

        stats = _run(dest)

        assert stats["snapshots_processed"] == 0
        assert stats["deleted_rows"] == 1
        assert _history(dest, 2)[-1] == (S2, None, True, "new")

    def test_applied_sweep_is_not_applied_again(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest)
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _run(dest)

        stats = _run(dest)

        assert stats["deleted_rows"] == 0
        assert len(_history(dest, 2)) == 2

    def test_key_back_in_a_later_sweep_is_reopened(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest)
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _run(dest)
        _sweep(dest, S3, [1, 2])

        _run(dest)

        assert _history(dest, 2) == [
            (D1, S2, False, "new"),
            (S2, S3, True, "new"),
            (S3, None, False, "new"),
        ]

    def test_redelivery_after_a_deletion_opens_a_version(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest)
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _run(dest)
        _load(dest, D3, [(2, "new", D1)])

        _run(dest)

        assert _history(dest, 2) == [
            (D1, S2, False, "new"),
            (S2, D3, True, "new"),
            (D3, None, False, "new"),
        ]

    def test_newest_load_before_a_sweep_waits_for_the_next_one(self, dest):
        """A load that may still have been reading when the sweep did isn't judged."""
        _load(dest, D1, [(1, "new", D1)])
        _run(dest)
        _load(dest, D2, [(2, "new", D2)])
        _sweep(dest, S2, [1])

        _run(dest)
        assert _history(dest, 2) == [(D2, None, False, "new")]

        _load(dest, D3, [(1, "paid", D3)])
        _sweep(dest, S3, [1])
        _run(dest)
        assert _history(dest, 2)[-1] == (S3, None, True, "new")


class TestRebuild:
    def _three_days(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _load(dest, D3, [(1, "sent", D3)])
        _sweep(dest, S3, [1, 2])
        _load(dest, D4, [(1, "done", D4)])
        _sweep(dest, S4, [1])

    def test_full_refresh_matches_run_by_run(self, dest):
        self._three_days(dest)
        _run(dest)
        rebuilt = _history(dest, 2)

        assert rebuilt == [
            (D1, S2, False, "new"),
            (S2, S3, True, "new"),
            (S3, S4, False, "new"),
            (S4, None, True, "new"),
        ]
        _run(dest, full_refresh=True)
        assert _history(dest, 2) == rebuilt

    def test_partial_refresh_keeps_sweep_deletions_in_its_window(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1), (3, "new", D1)])
        _run(dest)
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _run(dest)
        _load(dest, D3, [(1, "sent", D3), (3, "back", D3)])
        _run(dest)
        before = {key: _history(dest, key) for key in (1, 2, 3)}
        assert before[3] == [
            (D1, S2, False, "new"),
            (S2, D3, True, "new"),
            (D3, None, False, "back"),
        ]

        _run(dest, historize_from=D2)

        assert {key: _history(dest, key) for key in (1, 2, 3)} == before

    def test_late_main_snapshot_keeps_the_sweeps_after_it(self, dest):
        """The rollback from a batch's first snapshot removes later sweep rows."""
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest)
        _load(dest, D3, [(1, "sent", D3)])
        _sweep(dest, S3, [1])
        _run(dest)
        assert _history(dest, 2)[-1] == (S3, None, True, "new")

        _load(dest, D4, [(1, "done", D4)])
        _run(dest)

        assert _history(dest, 2) == [
            (D1, S3, False, "new"),
            (S3, None, True, "new"),
        ]

    def test_reapplied_sweep_judges_the_rows_it_judged_before(self, dest):
        """A late load that changes nothing must not undo an applied deletion."""
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _sweep(dest, S1, [1, 2])
        _run(dest)
        _sweep(dest, S2, [1])
        _run(dest)
        deleted = [(D1, S2, False, "new"), (S2, None, True, "new")]
        assert _history(dest, 2) == deleted

        _load(dest, D2, [(1, "new", D1)])
        _run(dest)

        assert _history(dest, 2) == deleted


class TestScope:
    KEYS = [{"pipeline": "orders_keys_recent", "scope": {"column": "modified_at"}}]

    def test_only_versions_inside_the_sweep_window_are_judged(self, dest):
        old, recent = "2025-01-01 00:00:00", "2026-02-20 00:00:00"
        _load(dest, D1, [(1, "new", old), (2, "new", recent), (3, "new", recent)])
        _run(dest, deletion_keys=self.KEYS)
        _load(dest, D2, [(4, "new", D2)])
        _sweep(dest, S2, [(3, recent), (4, D2)], table=RECENT_KEYS_TABLE)

        _run(dest, deletion_keys=self.KEYS)

        assert _history(dest, 1) == [(D1, None, False, "new")]
        assert _history(dest, 2)[-1] == (S2, None, True, "new")
        assert _history(dest, 3) == [(D1, None, False, "new")]


class TestGuard:
    KEYS = [{"pipeline": "orders_keys", "max_deleted_fraction": 0.5}]

    def test_sweep_above_the_limit_fails_and_is_not_applied(self, dest):
        _load(dest, D1, [(i, "new", D1) for i in range(1, 5)])
        _run(dest, deletion_keys=self.KEYS)
        _load(dest, D2, [(9, "new", D2)])
        _sweep(dest, S2, [1])

        stats = _runner(dest, deletion_keys=self.KEYS).run()

        assert stats["status"] == "failed"
        assert "max_deleted_fraction" in stats["error"]
        assert all(len(_history(dest, i)) == 1 for i in range(1, 5))

    def test_rejected_sweep_is_applied_on_request_with_a_raised_limit(self, dest):
        _load(dest, D1, [(i, "new", D1) for i in range(1, 5)])
        _run(dest, deletion_keys=self.KEYS)
        _load(dest, D2, [(9, "new", D2)])
        _sweep(dest, S2, [1])
        _runner(dest, deletion_keys=self.KEYS).run()

        raised = [{"pipeline": "orders_keys", "max_deleted_fraction": 0.9}]
        _run(dest, deletion_keys=raised, historize_from=S2)

        assert _history(dest, 1) == [(D1, None, False, "new")]
        assert all(
            _history(dest, i)[-1] == (S2, None, True, "new") for i in range(2, 5)
        )

    def test_next_sweep_is_judged_on_its_own(self, dest):
        _load(dest, D1, [(i, "new", D1) for i in range(1, 5)])
        _run(dest, deletion_keys=self.KEYS)
        _load(dest, D2, [(9, "new", D2)])
        _sweep(dest, S2, [1])
        _runner(dest, deletion_keys=self.KEYS).run()
        _sweep(dest, S3, [1, 2, 3, 9])

        _run(dest, deletion_keys=self.KEYS)

        assert _history(dest, 4)[-1] == (S3, None, True, "new")
        assert _history(dest, 2) == [(D1, None, False, "new")]


class TestScd1:
    def _flags(self, dest):
        result = dest.connection.execute(
            f'SELECT id, _dlt_is_deleted FROM "{SCHEMA}"."{TARGET_TABLE}" ORDER BY id'
        )
        return dict(result.fetchall())

    def test_missing_key_is_flagged_and_comes_back(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest, strategy="scd1")
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _run(dest, strategy="scd1")
        assert self._flags(dest) == {1: False, 2: True}

        _load(dest, D3, [(2, "new", D1)])
        _run(dest, strategy="scd1")
        assert self._flags(dest) == {1: False, 2: False}

    def test_key_back_in_a_later_sweep_is_unflagged(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest, strategy="scd1")
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _run(dest, strategy="scd1")
        _sweep(dest, S3, [1, 2])

        _run(dest, strategy="scd1")

        assert self._flags(dest) == {1: False, 2: False}

    def test_scope_limits_which_rows_are_judged(self, dest):
        keys = [{"pipeline": "orders_keys_recent", "scope": {"column": "modified_at"}}]
        old, recent = "2025-01-01 00:00:00", "2026-02-20 00:00:00"
        _load(dest, D1, [(1, "new", old), (2, "new", recent), (3, "new", recent)])
        _run(dest, strategy="scd1", deletion_keys=keys)
        _load(dest, D2, [(4, "new", D2)])
        _sweep(dest, S2, [(3, recent), (4, D2)], table=RECENT_KEYS_TABLE)

        _run(dest, strategy="scd1", deletion_keys=keys)

        assert self._flags(dest) == {1: False, 2: True, 3: False, 4: False}

    def test_sweep_above_the_limit_fails_and_is_not_applied(self, dest):
        keys = [{"pipeline": "orders_keys", "max_deleted_fraction": 0.5}]
        _load(dest, D1, [(i, "new", D1) for i in range(1, 5)])
        _run(dest, strategy="scd1", deletion_keys=keys)
        _load(dest, D2, [(9, "new", D2)])
        _sweep(dest, S2, [1])

        stats = _runner(dest, strategy="scd1", deletion_keys=keys).run()

        assert stats["status"] == "failed"
        assert "max_deleted_fraction" in stats["error"]
        assert not any(self._flags(dest).values())

    def test_full_refresh_matches_run_by_run(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _load(dest, D3, [(1, "sent", D3)])
        _sweep(dest, S3, [1, 2])
        _load(dest, D4, [(1, "done", D4)])
        _sweep(dest, S4, [1])
        _run(dest, strategy="scd1")
        assert self._flags(dest) == {1: False, 2: True}

        _run(dest, strategy="scd1", full_refresh=True)
        assert self._flags(dest) == {1: False, 2: True}

    def test_lookback_rereading_a_deleted_keys_rows_keeps_it_deleted(self, dest):
        settings = {"strategy": "scd1", "watermark_lookback_hours": 48}
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest, **settings)
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _run(dest, **settings)
        assert self._flags(dest) == {1: False, 2: True}

        stats = _run(dest, **settings)

        assert (stats["new_or_changed_rows"], stats["deleted_rows"]) == (0, 0)
        assert self._flags(dest) == {1: False, 2: True}

    def test_sweep_is_applied_by_a_lookback_run_with_nothing_new(self, dest):
        settings = {"strategy": "scd1", "watermark_lookback_hours": 48}
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest, **settings)
        _load(dest, D2, [(1, "paid", D2)])
        _run(dest, **settings)
        _sweep(dest, S2, [1])

        stats = _run(dest, **settings)

        assert stats["snapshots_processed"] == 0
        assert stats["deleted_rows"] == 1
        assert self._flags(dest) == {1: False, 2: True}


class TestKeyTableProblems:
    def test_missing_key_column_is_named(self, dest):
        _load(dest, D1, [(1, "new", D1)])
        _sweep(dest, S1, [1])
        dest.execute_sql(
            f'ALTER TABLE "{SCHEMA}"."{KEYS_TABLE}" RENAME COLUMN id TO order_id',
            SCHEMA,
        )

        stats = _runner(dest).run()

        assert stats["status"] == "failed"
        assert "lacks column(s) ['id']" in stats["error"]

    def test_unknown_pipeline_is_a_config_error(self, dest):
        _load(dest, D1, [(1, "new", D1)])
        stats = _runner(dest, deletion_keys=[{"pipeline": "nope"}]).run()
        assert stats["status"] == "failed"
        assert "not enabled pipelines" in stats["error"]

    def test_scope_column_the_source_lacks_is_named(self, dest):
        keys = [{"pipeline": "orders_keys", "scope": {"column": "changed_at"}}]
        _load(dest, D1, [(1, "new", D1)])

        stats = _runner(dest, deletion_keys=keys).run()

        assert stats["status"] == "failed"
        assert "deletion_keys scope.column: 'changed_at'" in stats["error"]


def _flags(dest):
    result = dest.connection.execute(
        f'SELECT id, _dlt_is_deleted FROM "{SCHEMA}"."{TARGET_TABLE}" ORDER BY id'
    )
    return dict(result.fetchall())


def _completed_log_rows(dest):
    log_table = _runner(dest).state_manager.log_table_id
    result = dest.connection.execute(
        f"SELECT COUNT(*) FROM {log_table} WHERE status = 'completed'"
    )
    return result.fetchone()[0]


class TestSeveralSweepsInOneRun:
    def test_deleted_key_that_returns_and_leaves_again_ends_deleted(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _sweep(dest, S1, [1, 2])
        _run(dest)
        _sweep(dest, S2, [1])
        _run(dest)
        _sweep(dest, S3, [1, 2])
        _sweep(dest, S4, [1])

        _run(dest)

        assert _history(dest, 2) == [
            (D1, S2, False, "new"),
            (S2, S3, True, "new"),
            (S3, S4, False, "new"),
            (S4, None, True, "new"),
        ]

    def test_scd1_deleted_key_that_returns_and_leaves_again_ends_deleted(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _sweep(dest, S1, [1, 2])
        _run(dest, strategy="scd1")
        _sweep(dest, S2, [1])
        _run(dest, strategy="scd1")
        _sweep(dest, S3, [1, 2])
        _sweep(dest, S4, [1])

        _run(dest, strategy="scd1")

        assert _flags(dest) == {1: False, 2: True}

    def test_guard_counts_a_deletion_at_the_sweep_that_makes_it(self, dest):
        keys = [{"pipeline": "orders_keys", "max_deleted_fraction": 0.3}]
        _load(dest, D1, [(i, "new", D1) for i in range(1, 11)])
        _sweep(dest, S1, list(range(1, 11)))
        _run(dest, deletion_keys=keys)
        _sweep(dest, S2, list(range(3, 11)))
        _sweep(dest, S3, list(range(5, 11)))

        _run(dest, deletion_keys=keys)

        assert _history(dest, 1)[-1] == (S2, None, True, "new")
        assert _history(dest, 3)[-1] == (S3, None, True, "new")

    def test_guard_judges_a_sweep_against_the_keys_live_at_that_sweep(self, dest):
        """Applied with earlier sweeps, a sweep gets the verdict it gets alone."""
        keys = [{"pipeline": "orders_keys", "max_deleted_fraction": 0.4}]
        _load(dest, D1, [(i, "new", D1) for i in range(1, 6)])
        _load(dest, D2, [(9, "new", D2)])
        _sweep(dest, S2, [2, 3, 4, 5, 9])
        _sweep(dest, S3, [3, 4, 5, 9])
        _sweep(dest, S4, [4, 9])

        stats = _runner(dest, deletion_keys=keys).run()

        assert stats["status"] == "failed"
        assert S4 in stats["error"] and "2 of the 4" in stats["error"]
        assert S2 not in stats["error"] and S3 not in stats["error"]
        assert _history(dest, 1)[-1] == (S2, None, True, "new")
        assert _history(dest, 2)[-1] == (S3, None, True, "new")
        assert _history(dest, 3) == [(D1, None, False, "new")]
        assert _history(dest, 5) == [(D1, None, False, "new")]

    def test_two_key_tables_with_the_same_stamp_presence_wins(self, dest):
        keys = [{"pipeline": "orders_keys"}, {"pipeline": "orders_keys_recent"}]
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _sweep(dest, S1, [1, 2])
        _run(dest, deletion_keys=keys)
        _sweep(dest, S2, [1, 2])
        _sweep(dest, S2, [1], table=RECENT_KEYS_TABLE)

        _run(dest, deletion_keys=keys)

        assert _history(dest, 2) == [(D1, None, False, "new")]


class TestSharedStamp:
    def test_limit_of_one_entry_holds_for_a_stamp_two_entries_share(self, dest):
        keys = [
            {"pipeline": "orders_keys", "max_deleted_fraction": 0.4},
            {"pipeline": "orders_keys_recent"},
        ]
        _load(dest, D1, [(i, "new", D1) for i in range(1, 5)])
        _run(dest, deletion_keys=keys)
        _load(dest, D2, [(9, "new", D2)])
        _sweep(dest, S2, [1, 9])
        _sweep(dest, S2, [1, 9], table=RECENT_KEYS_TABLE)

        stats = _runner(dest, deletion_keys=keys).run()

        assert stats["status"] == "failed"
        assert "max_deleted_fraction" in stats["error"]
        assert _history(dest, 2) == [(D1, None, False, "new")]


class TestStateRead:
    def test_failed_read_of_the_applied_sweeps_fails_the_run(self, dest, monkeypatch):
        """Only a log table without the column is read without it."""
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest)
        runner = _runner(dest)
        read = runner.state_manager._read_pipeline_state

        def _fail_with_sweeps(pipeline_name, with_key_sweeps):
            if with_key_sweeps:
                raise RuntimeError("warehouse went away")
            return read(pipeline_name, with_key_sweeps)

        monkeypatch.setattr(
            runner.state_manager, "_read_pipeline_state", _fail_with_sweeps
        )

        stats = runner.run()

        assert stats["status"] == "failed"
        assert "warehouse went away" in stats["error"]


class TestDeliveriesCountAsPresence:
    def _absent_then_resent_unchanged(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _sweep(dest, S1, [1, 2])
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _load(dest, D3, [(1, "sent", D3), (2, "new", D1)])

    EXPECTED = [
        (D1, S2, False, "new"),
        (S2, D3, True, "new"),
        (D3, None, False, "new"),
    ]

    def test_resend_in_the_same_run_as_the_sweep_reopens_at_the_resend(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _sweep(dest, S1, [1, 2])
        _run(dest)
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _load(dest, D3, [(1, "sent", D3), (2, "new", D1)])

        _run(dest)

        assert _history(dest, 2) == self.EXPECTED

    def test_first_run_over_everything_gives_the_same_history(self, dest):
        self._absent_then_resent_unchanged(dest)
        _run(dest)
        assert _history(dest, 2) == self.EXPECTED

    def test_scd1_resend_in_the_same_run_as_the_sweep_is_live(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _sweep(dest, S1, [1, 2])
        _run(dest, strategy="scd1")
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _load(dest, D3, [(1, "sent", D3), (2, "new", D1)])

        _run(dest, strategy="scd1")

        assert _flags(dest) == {1: False, 2: False}


class TestIncompleteSweeps:
    """A stamp in the key table counts as a sweep only once its load completed."""

    def _two_loads(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest)
        _load(dest, D2, [(1, "paid", D2)])
        _run(dest)

    def test_sweep_without_a_recorded_load_is_not_applied(self, dest):
        self._two_loads(dest)
        _sweep(dest, S2, [1], recorded=False)

        stats = _run(dest)

        assert stats["deleted_rows"] == 0
        assert _history(dest, 2) == [(D1, None, False, "new")]

    def test_sweep_is_applied_once_its_load_is_recorded(self, dest):
        self._two_loads(dest)
        _sweep(dest, S2, [1], recorded=False)
        _run(dest)
        _record_load(dest, S2)

        stats = _run(dest)

        assert stats["deleted_rows"] == 1
        assert _history(dest, 2)[-1] == (S2, None, True, "new")

    def test_incomplete_sweep_between_completed_ones_is_left_out(self, dest):
        self._two_loads(dest)
        _sweep(dest, S2, [1, 2])
        _sweep(dest, S3, [1], recorded=False)
        _sweep(dest, S4, [1, 2])

        stats = _run(dest)

        assert stats["deleted_rows"] == 0
        assert _history(dest, 2) == [(D1, None, False, "new")]

    def test_load_record_of_another_pipeline_does_not_count(self, dest):
        self._two_loads(dest)
        _sweep(dest, S2, [1], recorded=False)
        _record_load(dest, S2, table=RECENT_KEYS_TABLE)

        assert _run(dest)["deleted_rows"] == 0


class TestInterruptedRuns:
    def test_failed_sweep_step_after_a_rollback_is_redone(self, dest, monkeypatch):
        """The run's own step removed sweep rows; they must be back after a retry."""
        early_d3 = "2026-03-03 05:00:00"
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _sweep(dest, S1, [1, 2])
        _run(dest)
        _sweep(dest, S3, [1])
        _run(dest)
        deleted = [(D1, S3, False, "new"), (S3, None, True, "new")]
        assert _history(dest, 2) == deleted

        _load(dest, early_d3, [(1, "paid", early_d3)])
        failing = _runner(dest)

        def _fail(*args, **kwargs):
            raise RuntimeError("warehouse went away")

        monkeypatch.setattr(failing, "_apply_key_sweeps", _fail)
        assert failing.run()["status"] == "failed"

        _run(dest)

        assert _history(dest, 2) == deleted

    def test_failed_sweep_step_after_a_partial_refresh_keeps_the_log(
        self, dest, monkeypatch
    ):
        """The refresh clears log entries only together with the one replacing them."""
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _run(dest)
        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _run(dest)
        logged = _completed_log_rows(dest)
        failing = _runner(dest, historize_from=D1)

        def _fail(*args, **kwargs):
            raise RuntimeError("warehouse went away")

        monkeypatch.setattr(failing, "_apply_key_sweeps", _fail)
        assert failing.run()["status"] == "failed"

        assert _completed_log_rows(dest) == logged
        assert _run(dest)["mode"] == "incremental"


class TestBookkeeping:
    def test_a_run_with_sweeps_writes_one_log_entry(self, dest):
        _load(dest, D1, [(1, "new", D1), (2, "new", D1)])
        _sweep(dest, S1, [1, 2])
        _run(dest)
        assert _completed_log_rows(dest) == 1

        _load(dest, D2, [(1, "paid", D2)])
        _sweep(dest, S2, [1])
        _run(dest)
        assert _completed_log_rows(dest) == 2

    def test_key_table_that_does_not_exist_yet_means_no_sweeps(self, dest):
        dest.execute_sql(f'DROP TABLE "{SCHEMA}"."{KEYS_TABLE}"', SCHEMA)
        _load(dest, D1, [(1, "new", D1)])

        _run(dest)

        assert _history(dest, 1) == [(D1, None, False, "new")]
