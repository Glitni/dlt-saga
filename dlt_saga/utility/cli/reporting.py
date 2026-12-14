"""Reporting utilities for pipeline execution results.

This module provides functions for formatting and summarizing pipeline
execution results for display.
"""

from typing import Any, Dict, List, Optional


def _setup_remainder(total: float, *phase_durations: Optional[float]) -> float:
    """Wall-clock time not attributed to any measured phase.

    The passed phase numbers are dlt trace timings (plus saga's finalize), which
    are subsets of the wall-clock `total`. This returns the leftover so the
    breakdown reconciles to `total`. A missing phase counts as 0; the result is
    floored at 0 to absorb sub-second skew between trace and wall-clock stamps.
    """
    return max(0.0, total - sum(d or 0.0 for d in phase_durations))


def _phase_duration(
    load_info_list: List[Dict[str, Any]], trace_key: str, run_key: Optional[str]
) -> Optional[float]:
    """A phase's duration over every load of one run.

    `trace_key` holds dlt's trace timing of a single load, so it is summed across
    loads. `run_key` holds saga's wrapper timing, stamped identically on every
    load, and is the fallback only when no load has a trace timing.
    """
    traced = [
        info[trace_key] for info in load_info_list if info.get(trace_key) is not None
    ]
    if traced:
        return sum(traced)
    if run_key is None:
        return None
    return load_info_list[0].get(run_key)


def _timing_info(load_info_list: List[Dict[str, Any]]) -> str:
    """The run's wall-clock total with its phase breakdown."""
    first = load_info_list[0]
    total_pipeline_duration = first.get("total_pipeline_duration")
    finalize_duration = first.get("finalize_duration")
    extraction_duration = _phase_duration(
        load_info_list, "actual_extract_duration", "extraction_duration"
    )
    normalize_duration = _phase_duration(
        load_info_list, "actual_normalize_duration", None
    )
    load_duration = _phase_duration(
        load_info_list, "actual_load_duration", "load_duration"
    )

    if total_pipeline_duration is None:
        return "?"

    if extraction_duration is None:
        started_at = first.get("started_at")
        finished_at = load_info_list[-1].get("finished_at")
        dlt_duration = (
            f"{((finished_at - started_at).total_seconds()):.1f}s"
            if started_at and finished_at
            else "?"
        )
        init_duration = first.get("initialization_duration")
        processing_duration = first.get("processing_duration")
        return f"total: {total_pipeline_duration:.1f}s (init: {init_duration:.1f}s, processing: {processing_duration:.1f}s, DLT: {dlt_duration})"

    # `setup` is the reconciling remainder: everything not spent in a measured
    # phase or finalize (constructor, destination client auth, dataset creation,
    # dlt state sync and schema migration, staging setup).
    phases = [extraction_duration, normalize_duration, load_duration, finalize_duration]
    setup_duration = _setup_remainder(total_pipeline_duration, *phases)
    if normalize_duration is None:
        return f"{total_pipeline_duration:.1f}s total (setup: {setup_duration:.1f}s, extract: {extraction_duration:.1f}s, load: {load_duration:.1f}s, finalize: {finalize_duration:.1f}s)"
    return f"{total_pipeline_duration:.1f}s total (setup: {setup_duration:.1f}s, extract: {extraction_duration:.1f}s, normalize: {normalize_duration:.1f}s, load: {load_duration:.1f}s, finalize: {finalize_duration:.1f}s)"


def summarize_load_info(load_info_list: List[Dict[str, Any]]) -> str:
    """Create a human-readable summary of one pipeline run's load information.

    A run that loads several resources or batches returns one load_info per
    load. The run-level fields (wall-clock total, finalize) are the same on
    each, so the run is summarized as one line: rows summed per table and dlt's
    per-load phase timings summed, which keeps the breakdown summing to the
    total.

    Args:
        load_info_list: Load info dictionaries returned by one pipeline run

    Returns:
        Formatted string summary of the run, or "" when nothing was loaded

    Example output:
        google_sheets__data → bigquery(dlt_dev): 1,234 rows (2 tables) in 68.3s total (setup: 15.2s, extract: 25.7s, normalize: 10.2s, load: 32.4s, finalize: 10.0s)
          - google_sheets__data: 1,000 rows
          - google_sheets__metadata: 234 rows
    """
    if not load_info_list:
        return ""

    first = load_info_list[0]
    pipeline_name = first.get("pipeline", {}).get("pipeline_name", "Unknown")
    destination = first.get("destination_name", "Unknown")
    dataset = first.get("dataset_name", "Unknown")

    tables: Dict[str, int] = {}
    for load_info in load_info_list:
        for table, rows in load_info.get("row_counts", {}).items():
            if not table.startswith("_dlt_"):
                tables[table] = tables.get(table, 0) + rows
    total_rows = sum(tables.values())

    details = []
    if tables:
        details.append(f"{len(tables)} table{'s' if len(tables) != 1 else ''}")
    if len(load_info_list) > 1:
        details.append(f"{len(load_info_list)} loads")
    detail_str = f"({', '.join(details)})" if details else ""

    summary_lines = [
        f"{pipeline_name} → {destination}({dataset}): {total_rows:,} rows {detail_str} in {_timing_info(load_info_list)}"
    ]
    summary_lines.extend(
        f"  - {table}: {rows:,} rows" for table, rows in tables.items()
    )
    return "\n".join(summary_lines)


def summarize_historize_run(pipeline_name: str, stats: Dict[str, Any]) -> str:
    """Create a one-line summary of a completed historize run.

    Args:
        pipeline_name: The pipeline the run belongs to
        stats: The stats ``HistorizeRunner.run`` returned for a completed run

    Returns:
        Formatted string summary of the run
    """
    mode = stats["mode"]
    detail = (
        "all snapshots"
        if mode == "full_reprocess"
        else f"{stats['snapshots_processed']} snapshot(s)"
    )
    lookback_from = stats.get("lookback_from")
    if lookback_from:
        detail += f", re-read from {lookback_from}"
    parts = [detail]
    # A run that read source rows reports its row count even when it is 0:
    # "nothing changed" is a result, not an absent one.
    if stats.get("snapshots_processed") or lookback_from:
        parts.append(f"{stats.get('new_or_changed_rows') or 0} rows")
    if stats.get("deleted_rows"):
        parts.append(f"{stats['deleted_rows']} deletions")
    timings = ", ".join(f"{k}: {v:.1f}s" for k, v in stats.get("timings", {}).items())
    parts.append(f"{stats.get('duration', 0):.1f}s [{timings}]")
    return f"{pipeline_name}: {mode} ({', '.join(parts)})"
