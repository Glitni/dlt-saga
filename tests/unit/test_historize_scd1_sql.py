"""Unit tests for scd1 SQL shape that DuckDB integration tests can't catch."""

import pytest

from dlt_saga.historize.config import HistorizeConfig
from dlt_saga.historize.sql import HistorizeSqlBuilder
from tests.unit.test_historize_filters import _stub_destination


def _builder(**historize):
    config = HistorizeConfig(
        strategy="scd1",
        primary_key=["id"],
        snapshot_column="snapshot_date",
        **historize,
    )
    return HistorizeSqlBuilder(
        config=config,
        destination=_stub_destination(),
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
class TestScd1RankColumn:
    def test_batch_rank_column_reads_the_source_not_a_sibling_alias(self):
        # BigQuery can't reference an alias from the same SELECT (DuckDB can).
        sql = _builder(track_deletions=True).build_scd1_sql(["plan"])
        batch = sql[sql.index("batch AS (") : sql.index("FROM proj.ds.src")]

        assert "`snapshot_date` AS _saga_rank_at" in batch
        assert "`_dlt_valid_from` AS _saga_rank_at" not in batch

    def test_no_rank_column_without_deletions(self):
        sql = _builder().build_scd1_sql(["plan"])

        assert "_saga_rank_at" not in sql


@pytest.mark.unit
class TestScd1StatementShape:
    """The winners are staged only when the run has two counts to report."""

    def test_first_run_is_one_insert(self):
        builder = _builder()
        sql = builder.build_scd1_sql(["plan"], target_is_empty=True)

        assert not builder.scd1_reports_own_counts
        assert "TEMP TABLE" not in sql
        assert "INSERT INTO proj.ds.tgt (`id`, `plan`, `_dlt_valid_from`)\nWITH" in sql
        assert "MERGE" not in sql
        assert sql.rstrip().endswith("_saga_stretch_from_batch = 1")

    def test_later_runs_are_one_merge_reading_the_winners_inline(self):
        sql = _builder().build_scd1_sql(["plan"], snapshots=["2026-01-02"])

        assert "TEMP TABLE" not in sql
        assert "MERGE INTO proj.ds.tgt t\nUSING (\nWITH" in sql
        assert "_saga_stretch_from_batch = 1\n) n\nON t.`id` = n.`id`" in sql
        assert sql.count("MERGE INTO") == 1

    @pytest.mark.parametrize("target_is_empty", [True, False])
    def test_deletions_stage_the_winners_and_count_them(self, target_is_empty):
        builder = _builder(track_deletions=True)
        sql = builder.build_scd1_sql(["plan"], target_is_empty=target_is_empty)

        assert builder.scd1_reports_own_counts
        assert "CREATE OR REPLACE TEMP TABLE _historize_scd1 AS\nWITH" in sql
        assert "AS deleted_rows\nFROM _historize_scd1" in sql
        applied = (
            "FROM _historize_scd1;" if target_is_empty else "USING _historize_scd1 n"
        )
        assert applied in sql
