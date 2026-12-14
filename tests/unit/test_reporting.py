"""Unit tests for pipeline execution result reporting."""

import re

import pytest

from dlt_saga.utility.cli.reporting import (
    _setup_remainder,
    summarize_historize_run,
    summarize_load_info,
)


def _load_info(**overrides):
    """A load_info dict with the fields summarize_load_info reads."""
    base = {
        "pipeline": {"pipeline_name": "api__orders"},
        "destination_name": "bigquery",
        "dataset_name": "dlt_dev",
        "row_counts": {"orders": 100, "_dlt_loads": 1},
        "total_pipeline_duration": 63.6,
        "initialization_duration": 0.1,
        "actual_extract_duration": 8.7,
        "actual_normalize_duration": 2.7,
        "actual_load_duration": 25.4,
        "finalize_duration": 5.3,
    }
    base.update(overrides)
    return base


def _parse_phases(line: str) -> dict:
    """Extract the `phase: N.Ns` pairs from a summary line's breakdown."""
    return {k: float(v) for k, v in re.findall(r"(\w+): (\d+\.\d+)s", line)}


def _parse_total(line: str) -> float:
    """Extract the wall-clock total (formatted as `N.Ns total`)."""
    return float(re.search(r"(\d+\.\d+)s total", line).group(1))


@pytest.mark.unit
class TestSetupRemainder:
    def test_reconciles_to_total(self):
        # 10 - (1 + 2 + 3) == 4
        assert _setup_remainder(10.0, 1.0, 2.0, 3.0) == pytest.approx(4.0)

    def test_missing_phase_counts_as_zero(self):
        assert _setup_remainder(10.0, 1.0, None, 3.0) == pytest.approx(6.0)

    def test_floored_at_zero(self):
        # Trace timings can slightly exceed wall-clock; never go negative.
        assert _setup_remainder(5.0, 3.0, 3.0) == 0.0


@pytest.mark.unit
class TestSummarizeLoadInfo:
    def test_breakdown_includes_setup_and_no_init(self):
        line = summarize_load_info([_load_info()])
        assert "setup:" in line
        assert "init:" not in line

    def test_phases_sum_to_total(self):
        line = summarize_load_info([_load_info()])
        phases = _parse_phases(line)
        assert sum(phases.values()) == pytest.approx(_parse_total(line), abs=0.05)

    def test_setup_absorbs_the_gap(self):
        line = summarize_load_info([_load_info()])
        phases = _parse_phases(line)
        # 63.6 - 8.7 - 2.7 - 25.4 - 5.3 == 21.5 (init folded in)
        assert phases["setup"] == pytest.approx(21.5, abs=0.05)

    def test_legacy_format_without_normalize(self):
        line = summarize_load_info([_load_info(actual_normalize_duration=None)])
        assert "setup:" in line
        assert "normalize:" not in line
        phases = _parse_phases(line)
        assert sum(phases.values()) == pytest.approx(_parse_total(line), abs=0.05)

    def test_meta_tables_excluded_from_row_count(self):
        line = summarize_load_info([_load_info()])
        # 100 orders rows; _dlt_loads excluded.
        assert "100 rows" in line
        assert "(1 table)" in line

    def test_empty_list_returns_empty_string(self):
        assert summarize_load_info([]) == ""


@pytest.mark.unit
class TestSummarizeMultipleLoads:
    """A run loading several batches or resources returns one load_info per load."""

    def _batches(self):
        return [
            _load_info(
                row_counts={"orders": 100, "_dlt_loads": 1},
                total_pipeline_duration=60.0,
                actual_extract_duration=1.0,
                actual_normalize_duration=0.5,
                actual_load_duration=15.0,
                finalize_duration=5.0,
            ),
            _load_info(
                row_counts={"orders": 50, "_dlt_loads": 1},
                total_pipeline_duration=60.0,
                actual_extract_duration=2.0,
                actual_normalize_duration=0.5,
                actual_load_duration=17.0,
                finalize_duration=5.0,
            ),
        ]

    def test_one_line_per_run(self):
        summary = summarize_load_info(self._batches())
        assert len([line for line in summary.splitlines() if "total" in line]) == 1

    def test_rows_summed_per_table(self):
        summary = summarize_load_info(self._batches())
        assert "150 rows (1 table, 2 loads)" in summary
        assert "  - orders: 150 rows" in summary

    def test_phases_summed_across_loads(self):
        phases = _parse_phases(summarize_load_info(self._batches()))
        assert phases["extract"] == pytest.approx(3.0)
        assert phases["normalize"] == pytest.approx(1.0)
        assert phases["load"] == pytest.approx(32.0)
        assert phases["finalize"] == pytest.approx(5.0)
        # 60 - (3 + 1 + 32 + 5): the other loads' time is not counted as setup.
        assert phases["setup"] == pytest.approx(19.0)

    def test_run_level_fallback_counted_once(self):
        batches = [
            _load_info(
                actual_extract_duration=None,
                actual_load_duration=None,
                extraction_duration=4.0,
                load_duration=30.0,
            )
            for _ in range(2)
        ]
        phases = _parse_phases(summarize_load_info(batches))
        assert phases["extract"] == pytest.approx(4.0)
        assert phases["load"] == pytest.approx(30.0)


def _historize_stats(**overrides):
    """Stats of a completed historize run, as the runner returns them."""
    base = {
        "mode": "incremental",
        "snapshots_processed": 2,
        "new_or_changed_rows": 5,
        "deleted_rows": 0,
        "duration": 8.4,
        "timings": {"init": 2.5, "execute": 3.8},
    }
    base.update(overrides)
    return base


@pytest.mark.unit
class TestSummarizeHistorizeRun:
    def test_incremental_run(self):
        assert summarize_historize_run("api__orders", _historize_stats()) == (
            "api__orders: incremental (2 snapshot(s), 5 rows, "
            "8.4s [init: 2.5s, execute: 3.8s])"
        )

    def test_full_reprocess_names_no_snapshot_count(self):
        line = summarize_historize_run(
            "api__orders",
            _historize_stats(mode="full_reprocess", snapshots_processed="all"),
        )
        assert "(all snapshots, 5 rows, " in line

    def test_zero_rows_shown_when_snapshots_were_processed(self):
        line = summarize_historize_run(
            "api__orders", _historize_stats(new_or_changed_rows=0)
        )
        assert "2 snapshot(s), 0 rows, " in line

    def test_no_row_count_when_nothing_was_read(self):
        line = summarize_historize_run(
            "api__orders",
            _historize_stats(snapshots_processed=0, new_or_changed_rows=0),
        )
        assert "(0 snapshot(s), 8.4s" in line

    def test_lookback_run_without_new_snapshots_reports_its_rows(self):
        line = summarize_historize_run(
            "api__orders",
            _historize_stats(
                snapshots_processed=0,
                new_or_changed_rows=1,
                lookback_from="2026-01-01 00:00:00",
            ),
        )
        assert "(0 snapshot(s), re-read from 2026-01-01 00:00:00, 1 rows, " in line

    def test_deletions_listed(self):
        line = summarize_historize_run("api__orders", _historize_stats(deleted_rows=3))
        assert "5 rows, 3 deletions, " in line
