"""Unit tests for historize ``strategy: insert_only``: config, fingerprint and SQL shape."""

from datetime import date, datetime

import pytest

from dlt_saga.destinations.bigquery.destination import BigQueryDestination
from dlt_saga.destinations.databricks.destination import DatabricksDestination
from dlt_saga.destinations.duckdb.destination import DuckDBDestination
from dlt_saga.historize.config import HistorizeConfig
from dlt_saga.historize.sql import (
    HistorizeSqlBuilder,
    coalesce_day_ranges,
    coalesce_ranges,
)
from dlt_saga.historize.state import HistorizeStateManager
from tests.unit.test_historize_filters import _stub_destination


def _config(**historize):
    return HistorizeConfig.from_dict(
        {"strategy": "insert_only", **historize}, top_level_primary_key=["id"]
    )


def _builder(**historize):
    config = HistorizeConfig(
        strategy="insert_only",
        primary_key=["id"],
        snapshot_column="snapshot_date",
        **historize,
    )
    destination = _stub_destination()
    destination.temporal_literal_keyword.side_effect = object.__new__(
        BigQueryDestination
    ).temporal_literal_keyword
    return HistorizeSqlBuilder(
        config=config,
        destination=destination,
        source_table_id="proj.ds.src",
        target_table_id="proj.ds.tgt",
        primary_key=["id"],
        source_database="proj",
        source_schema="ds",
        source_table="src",
        target_table_name="tgt",
        target_schema="ds",
    )


@pytest.mark.unit
class TestInsertOnlyConfig:
    def test_shape_flags(self):
        config = _config()
        assert config.is_insert_only
        assert not config.is_scd1
        assert not config.has_validity_end
        assert config.track_deletions is False
        assert config.effective_order_by == []

    def test_batching_is_off_unless_set(self):
        assert _config().batch_max_rows is None
        assert _config(batch_max_rows=10).batch_max_rows == 10

    @pytest.mark.parametrize(
        "option",
        [
            {"order_by": ["event_time"]},
            {"track_columns": ["payload"]},
            {"ignore_columns": ["payload"]},
            {"track_deletions": True},
            {"merge_key": ["id"]},
            {"valid_to_column": "ended_at"},
            {"is_deleted_column": "gone"},
        ],
    )
    def test_options_without_meaning_rejected(self, option):
        key = next(iter(option))
        with pytest.raises(ValueError, match=f"historize.{key} is not supported"):
            _config(**option)

    def test_window_column_defaults_to_partition_column(self):
        assert (
            _config(dedup_window_days=1, partition_column="event_time").dedup_column
            == "event_time"
        )
        config = _config(
            dedup_window_days=1,
            partition_column="event_date",
            dedup_window_column="event_time",
        )
        assert config.dedup_column == "event_time"
        assert (
            _config(dedup_window_hours=1, dedup_window_column="event_time").dedup_column
            == "event_time"
        )

    def test_window_column_without_a_window_rejected(self):
        with pytest.raises(ValueError, match="no window is set"):
            _config(dedup_window_column="event_time")

    def test_window_requires_a_column(self):
        with pytest.raises(ValueError, match="dedup_window_column"):
            _config(dedup_window_days=1)
        assert (
            _config(
                dedup_window_days=0, partition_column="event_time"
            ).dedup_window_days
            == 0
        )

    def test_hour_window_requires_a_column(self):
        with pytest.raises(ValueError, match="dedup_window_column"):
            _config(dedup_window_hours=6)
        config = _config(dedup_window_hours=0, partition_column="event_time")
        assert config.dedup_window_key == "dedup_window_hours"

    def test_day_and_hour_window_together_rejected(self):
        with pytest.raises(ValueError, match="Set one of them"):
            _config(
                dedup_window_days=1,
                dedup_window_hours=6,
                partition_column="event_time",
            )

    @pytest.mark.parametrize(
        "option",
        [
            {"dedup_window_days": -1, "partition_column": "event_time"},
            {"dedup_window_days": True, "partition_column": "event_time"},
            {"dedup_window_hours": -1, "partition_column": "event_time"},
            {"dedup_window_hours": True, "partition_column": "event_time"},
            {"dedup_window_hours": 1.5, "partition_column": "event_time"},
            {"batch_max_rows": 0},
            {"batch_max_rows": "many"},
        ],
    )
    def test_invalid_numbers_rejected(self, option):
        with pytest.raises(ValueError, match="must be an integer of at least"):
            _config(**option)

    @pytest.mark.parametrize("strategy", ["scd1", "scd2"])
    @pytest.mark.parametrize(
        "option",
        [
            {"dedup_window_days": 1, "partition_column": "event_time"},
            {"dedup_window_hours": 1, "partition_column": "event_time"},
            {"dedup_window_column": "event_time"},
            {"batch_max_rows": 10},
        ],
    )
    def test_insert_only_options_rejected_elsewhere(self, strategy, option):
        with pytest.raises(ValueError, match="only applies to strategy: insert_only"):
            HistorizeConfig.from_dict(
                {"strategy": strategy, **option}, top_level_primary_key=["id"]
            )


def _configured_layout_warning(config):
    return config.dedup_window_layout_warning(
        config.partition_column, config.cluster_columns
    )


@pytest.mark.unit
class TestDedupWindowLayoutWarning:
    @pytest.mark.parametrize(
        "layout",
        [
            {"dedup_window_days": 1, "partition_column": "event_time"},
            {
                "dedup_window_days": 1,
                "dedup_window_column": "event_time",
                "cluster_columns": ["id", "Event_Time"],
            },
            {
                "dedup_window_hours": 6,
                "partition_column": "event_date",
                "dedup_window_column": "event_time",
                "cluster_columns": ["event_time"],
            },
            {},
        ],
    )
    def test_layout_the_window_prunes_by_is_silent(self, layout):
        assert _configured_layout_warning(_config(**layout)) is None

    def test_table_layout_decides_over_the_configured_one(self):
        config = _config(dedup_window_hours=6, dedup_window_column="event_time")

        assert config.dedup_window_layout_warning(None, ["event_time"]) is None
        assert "not clustered by" in config.dedup_window_layout_warning(
            "event_time", ["id"]
        )

    def test_day_window_on_a_column_outside_the_layout_warns(self):
        warning = _configured_layout_warning(
            _config(
                dedup_window_days=1,
                partition_column="event_date",
                dedup_window_column="event_time",
            )
        )

        assert "not partitioned or clustered by" in warning
        assert "reads the whole table" in warning

    def test_hour_window_on_a_partition_column_warns(self):
        warning = _configured_layout_warning(
            _config(dedup_window_hours=6, partition_column="event_time")
        )

        assert "not clustered by" in warning
        assert "reads whole days" in warning
        assert "or use dedup_window_days" in warning

    def test_hour_window_on_an_unclustered_column_warns(self):
        warning = _configured_layout_warning(
            _config(dedup_window_hours=6, dedup_window_column="event_time")
        )

        assert "reads the whole table" in warning
        assert "or use dedup_window_days" not in warning


@pytest.mark.unit
class TestInsertOnlyFingerprint:
    def _decoded(self, **historize):
        config = _config(**historize)
        return HistorizeStateManager.decode_fingerprint(
            HistorizeStateManager.compute_fingerprint(config)
        )

    def test_strategy_recorded_and_delivery_pinned(self):
        decoded = self._decoded(delivery="incremental")
        assert decoded["strategy"] == "insert_only"
        assert decoded["delivery"] == "full"

    def test_run_tuning_keys_not_fingerprinted(self):
        plain = self._decoded(partition_column="event_time")
        tuned = self._decoded(
            partition_column="event_time", dedup_window_days=3, batch_max_rows=5
        )
        assert plain == tuned
        assert plain == self._decoded(
            partition_column="event_time",
            dedup_window_column="received_at",
            dedup_window_hours=6,
        )


@pytest.mark.unit
class TestCoalesceDayRanges:
    def test_adjacent_days_merge(self):
        days = [date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3)]
        assert coalesce_day_ranges(days, 0) == [(date(2026, 1, 1), date(2026, 1, 4))]

    def test_window_widens_each_day_both_ways(self):
        assert coalesce_day_ranges([date(2026, 1, 10)], 2) == [
            (date(2026, 1, 8), date(2026, 1, 13))
        ]

    def test_distant_days_stay_separate(self):
        days = [date(2026, 1, 1), date(2026, 3, 1)]
        assert coalesce_day_ranges(days, 1) == [
            (date(2025, 12, 31), date(2026, 1, 3)),
            (date(2026, 2, 28), date(2026, 3, 3)),
        ]

    def test_cap_merges_the_closest_ranges(self):
        days = [date(2026, 1, 1), date(2026, 1, 5), date(2026, 6, 1)]
        assert coalesce_day_ranges(days, 0, max_ranges=2) == [
            (date(2026, 1, 1), date(2026, 1, 6)),
            (date(2026, 6, 1), date(2026, 6, 2)),
        ]

    def test_no_days_no_ranges(self):
        assert coalesce_day_ranges([], 3) == []


@pytest.mark.unit
class TestCoalesceRanges:
    def test_overlapping_timestamp_ranges_merge(self):
        ranges = [
            (datetime(2026, 1, 2, 0, 0), datetime(2026, 1, 2, 9, 0)),
            (datetime(2026, 1, 1, 20, 0), datetime(2026, 1, 2, 3, 0)),
            (datetime(2026, 1, 5, 10, 0), datetime(2026, 1, 5, 11, 0)),
        ]
        assert coalesce_ranges(ranges) == [
            (datetime(2026, 1, 1, 20, 0), datetime(2026, 1, 2, 9, 0)),
            (datetime(2026, 1, 5, 10, 0), datetime(2026, 1, 5, 11, 0)),
        ]


@pytest.mark.unit
class TestTemporalLiteralKeyword:
    @pytest.mark.parametrize(
        "destination_class, column_type, keyword",
        [
            (BigQueryDestination, "DATE", "DATE"),
            (BigQueryDestination, "DATETIME", "DATETIME"),
            (BigQueryDestination, "TIMESTAMP", "TIMESTAMP"),
            (BigQueryDestination, "STRING", None),
            (DatabricksDestination, "date", "DATE"),
            (DatabricksDestination, "timestamp", "TIMESTAMP"),
            (DatabricksDestination, "timestamp_ntz", "TIMESTAMP_NTZ"),
            (DatabricksDestination, "string", None),
            (DuckDBDestination, "DATE", "DATE"),
            (DuckDBDestination, "TIMESTAMP", "TIMESTAMP"),
            (DuckDBDestination, "TIMESTAMP_NS", "TIMESTAMP"),
            (DuckDBDestination, "TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ"),
            (DuckDBDestination, "VARCHAR", None),
        ],
    )
    def test_keyword_follows_the_column_type(
        self, destination_class, column_type, keyword
    ):
        destination = object.__new__(destination_class)

        assert destination.temporal_literal_keyword(column_type) == keyword


@pytest.mark.unit
class TestStoredScope:
    def test_ranges_are_constants_on_the_target_column(self):
        scope = _builder(
            partition_column="event_time", dedup_window_days=1
        ).build_stored_scope_sql(["2026-01-10"], "TIMESTAMP")

        assert scope == (
            "(t.`event_time` >= TIMESTAMP '2026-01-09' "
            "AND t.`event_time` < TIMESTAMP '2026-01-12')"
        )

    @pytest.mark.parametrize(
        "column_type, keyword",
        [
            ("DATE", "DATE"),
            ("DATETIME", "DATETIME"),
            ("TIMESTAMP", "TIMESTAMP"),
        ],
    )
    def test_literal_follows_the_column_type(self, column_type, keyword):
        scope = _builder(
            partition_column="event_time", dedup_window_days=0
        ).build_stored_scope_sql(["2026-01-10"], column_type)

        assert f">= {keyword} '2026-01-10'" in scope

    def test_window_column_is_bounded_instead_of_the_partition_column(self):
        builder = _builder(
            partition_column="event_date",
            dedup_window_column="event_time",
            dedup_window_days=0,
        )

        assert "CAST(`event_time` AS DATE)" in builder.build_batch_days_sql("1 = 1")
        scope = builder.build_stored_scope_sql(["2026-01-10"], "TIMESTAMP")
        assert scope.startswith("(t.`event_time` >= TIMESTAMP '2026-01-10'")

    def test_null_day_adds_the_null_rows(self):
        scope = _builder(
            partition_column="event_time", dedup_window_days=0
        ).build_stored_scope_sql(["2026-01-10", None], "TIMESTAMP")

        assert scope.endswith("OR t.`event_time` IS NULL")

    def test_empty_batch_has_no_scope(self):
        builder = _builder(partition_column="event_time", dedup_window_days=0)
        assert builder.build_stored_scope_sql([], "TIMESTAMP") is None

    def test_other_column_type_rejected(self):
        builder = _builder(partition_column="event_time", dedup_window_days=0)
        with pytest.raises(ValueError, match="date or timestamp"):
            builder.build_stored_scope_sql([], "STRING")


@pytest.mark.unit
class TestStoredSpanScope:
    def _builder(self, hours=6):
        return _builder(partition_column="event_time", dedup_window_hours=hours)

    def test_batch_spans_are_widened_per_hour_of_the_column(self):
        sql = self._builder().build_batch_spans_sql("snapshot_date = 1")

        assert "MIN(`event_time`) - INTERVAL 6 HOUR" in sql
        assert "MAX(`event_time`) + INTERVAL 6 HOUR" in sql
        assert sql.endswith(
            "GROUP BY CAST(`event_time` AS DATE), EXTRACT(HOUR FROM `event_time`)"
        )

    def test_spans_are_inclusive_constants_on_the_target_column(self):
        scope = self._builder().build_stored_span_scope_sql(
            [("2026-01-10 03:45:00+00", "2026-01-10 16:00:00.5+00")], "TIMESTAMP"
        )

        assert scope == (
            "(t.`event_time` >= TIMESTAMP '2026-01-10 03:45:00+00:00' "
            "AND t.`event_time` <= TIMESTAMP '2026-01-10 16:00:00.500000+00:00')"
        )

    def test_overlapping_spans_are_one_range(self):
        scope = self._builder().build_stored_span_scope_sql(
            [
                ("2026-01-10 18:00:00", "2026-01-11 05:59:00"),
                ("2026-01-09 17:50:00", "2026-01-10 05:59:00"),
                ("2026-01-10 02:00:00", "2026-01-10 03:00:00"),
            ],
            "DATETIME",
        )

        assert scope == (
            "(t.`event_time` >= DATETIME '2026-01-09 17:50:00' "
            "AND t.`event_time` <= DATETIME '2026-01-10 05:59:00') OR "
            "(t.`event_time` >= DATETIME '2026-01-10 18:00:00' "
            "AND t.`event_time` <= DATETIME '2026-01-11 05:59:00')"
        )

    def test_null_span_adds_the_null_rows(self):
        scope = self._builder().build_stored_span_scope_sql(
            [("2026-01-10 00:00:00", "2026-01-10 01:00:00"), (None, None)],
            "TIMESTAMP",
        )

        assert scope.endswith("OR t.`event_time` IS NULL")

    def test_empty_batch_has_no_scope(self):
        assert self._builder().build_stored_span_scope_sql([], "TIMESTAMP") is None

    @pytest.mark.parametrize("column_type", ["DATE", "STRING"])
    def test_column_without_a_time_of_day_rejected(self, column_type):
        with pytest.raises(ValueError, match="needs a timestamp column"):
            self._builder().stored_scope_literal_keyword(column_type)


@pytest.mark.unit
class TestInsertOnlySql:
    def test_key_check_reads_only_keys_and_never_updates(self):
        builder = _builder()
        sql = builder.build_insert_only_sql(
            ["payload"], builder.insert_only_source_filter(snapshots=["2026-01-01"])
        )

        assert "NOT EXISTS" in sql
        assert "t.`id` = r.`id`" in sql
        assert "MERGE" not in sql
        assert "UPDATE" not in sql

    def test_one_statement_so_the_batch_is_read_once(self):
        builder = _builder()
        sql = builder.build_insert_only_sql(
            ["payload"], builder.insert_only_source_filter(snapshots=["2026-01-01"])
        )

        assert "TEMP TABLE" not in sql
        assert sql.count("INSERT INTO") == 1
        assert sql.count("FROM proj.ds.src") == 1

    def test_stored_scope_is_added_to_the_key_check(self):
        builder = _builder(partition_column="event_time", dedup_window_days=0)
        scope = builder.build_stored_scope_sql(["2026-01-10"], "TIMESTAMP")
        sql = builder.build_insert_only_sql(
            ["event_time"],
            builder.insert_only_source_filter(snapshots=["2026-01-01"]),
            scope,
        )

        assert f"AND ({scope})" in sql

    def test_late_scope_replaces_the_snapshot_range(self):
        source_filter = _builder().insert_only_source_filter(scope_sql="late = 1")

        assert source_filter == "late = 1"
