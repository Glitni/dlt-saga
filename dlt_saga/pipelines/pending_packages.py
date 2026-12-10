"""Loading what an earlier run left pending before a run extracts its own data.

dlt's ``pipeline.run(data)`` loads any pending load packages *instead of*
extracting ``data``, and returns as though it had loaded it. A run that loads
several resources (load batches, multi-resource adapters) would then skip one
of them and carry on with the next. :func:`finish_pending_packages` loads the
pending packages first, so ``run(data)`` is never reached with one pending.

A package is left pending by a run interrupted between extract and load, or by
a load that failed with an error dlt treats as retryable. A terminal failure is
already discarded by ``load.auto_abort_on_terminal_error`` and
:mod:`dlt_saga.pipelines.load_abort`.

When the package fails to load again, the pipeline's ``failed_pending_packages``
decides (``--discard-failed-pending`` sets ``discard`` for one run):

- ``discard_if_safe`` discards it unless part of it is already in an append
  table. Merge loads through a staging table and replace is rewritten by this
  run's own load, so only an append table keeps rows of a discarded package,
  and nothing tells them apart from the rest.
- ``fail`` never discards.
- ``discard`` always discards, naming any append table that keeps part of it.

A discarded package is rolled back in dlt's local state, so the run extracts
its data again.
"""

import logging
from typing import Any, List, Optional

from dlt_saga.pipelines.load_abort import (
    LoadAbandonedError,
    abort_after_terminal_load_failure,
    discard_pending_packages,
)

logger = logging.getLogger(__name__)

DISCARD_FLAG = "--discard-failed-pending"
DISCARD_IF_SAFE = "discard_if_safe"
FAIL = "fail"
DISCARD = "discard"
FAILED_PENDING_POLICIES = (DISCARD_IF_SAFE, FAIL, DISCARD)


class PendingPackageError(LoadAbandonedError):
    """A package an earlier run left pending kept this run from extracting.

    Re-running with ``--discard-failed-pending`` gets past it, which the CLI's
    end-of-run summary says.
    """


def pending_load_ids(pipeline: Any) -> List[str]:
    """Return the ids of *pipeline*'s pending load packages, oldest first.

    Best-effort: an introspection failure yields an empty list, which only
    costs the ids in log messages.
    """
    try:
        return sorted(
            set(pipeline.list_normalized_load_packages())
            | set(pipeline.list_extracted_load_packages())
        )
    except Exception:  # pragma: no cover - defensive; dlt API shape only
        logger.debug("Could not list pending load packages", exc_info=True)
        return []


def finish_pending_packages(pipeline: Any, policy: str) -> None:
    """Load *pipeline*'s pending packages, and apply *policy* if that fails.

    Args:
        pipeline: dlt Pipeline about to run.
        policy: One of :data:`FAILED_PENDING_POLICIES`.

    Raises:
        PendingPackageError: A pending package failed to load (or was still
            pending after loading) and *policy* kept it.
        LoadAbandonedError: The packages could not be discarded.
    """
    if not pipeline.has_pending_data:
        return

    load_ids = pending_load_ids(pipeline)
    logger.warning(
        "%s has %d load package(s) pending from an earlier run (%s); loading "
        "them before extracting.",
        pipeline.pipeline_name,
        len(load_ids),
        ", ".join(load_ids),
    )
    cause = None
    try:
        pipeline.run()
    except Exception as exc:
        abort_after_terminal_load_failure(pipeline, exc)
        if not pipeline.has_pending_data:
            # dlt (or load_abort) already discarded it: the error was terminal.
            logger.warning(
                "The load package(s) %s left pending by an earlier run of %s "
                "failed to load and were discarded: %s. This run extracts as usual.",
                ", ".join(load_ids),
                pipeline.pipeline_name,
                exc,
            )
            return
        cause = exc

    if not pipeline.has_pending_data:
        return
    load_ids = pending_load_ids(pipeline)
    outcome = "failed to load" if cause else "were still pending after loading"
    cause_text = f"\nCause: {cause}" if cause else ""

    if policy == FAIL:
        raise PendingPackageError(
            f"Load package(s) {', '.join(load_ids)} left pending by an earlier "
            f"run {outcome}, so nothing was extracted. Re-run with {DISCARD_FLAG} "
            f"to discard them.{cause_text}"
        ) from cause

    partly_loaded = _partly_loaded_append_tables(pipeline, load_ids)
    if policy == DISCARD_IF_SAFE and partly_loaded != []:
        where = (
            f"part of them is already in {', '.join(partly_loaded)} (append), "
            "which would keep those rows"
            if partly_loaded
            else "saga could not check whether part of them is already loaded"
        )
        raise PendingPackageError(
            f"Load package(s) {', '.join(load_ids)} left pending by an earlier "
            f"run {outcome}, and {where}, so they were not discarded and "
            f"nothing was extracted. Re-run with {DISCARD_FLAG} to discard them "
            f"anyway.{cause_text}"
        ) from cause
    _discard(pipeline, load_ids, partly_loaded or [], cause)


def discard_hint(pipeline_names: List[str]) -> str:
    """The closing line for pipelines a pending package kept from running."""
    return (
        f"Re-run with {DISCARD_FLAG} to discard the load package(s) that failed "
        f"to load for: {', '.join(pipeline_names)}"
    )


def _discard(
    pipeline: Any,
    load_ids: List[str],
    partly_loaded: List[str],
    cause: Optional[Exception],
) -> None:
    """Discard the pending packages, naming append tables they partly loaded."""
    name = pipeline.pipeline_name
    if not discard_pending_packages(pipeline, name) or pipeline.has_pending_data:
        raise LoadAbandonedError(
            f"Load package(s) {', '.join(load_ids)} left pending by an earlier run "
            "could not be discarded, so nothing was extracted."
            + (f"\nCause: {cause}" if cause else "")
        ) from cause
    logger.warning(
        "Discarded load package(s) %s that an earlier run of %s left pending: %s. "
        "This run extracts their data again.",
        ", ".join(load_ids),
        name,
        cause or "still pending after loading",
    )
    if partly_loaded:
        logger.warning(
            "Part of the discarded package(s) had already been loaded into %s "
            "(append) and stays there: expect duplicate or missing rows in it.",
            ", ".join(partly_loaded),
        )


def _partly_loaded_append_tables(
    pipeline: Any, load_ids: List[str]
) -> Optional[List[str]]:
    """Append tables that already received a completed job from *load_ids*.

    Returns:
        The tables, or None when a package could not be inspected.
    """
    from dlt.common.schema.utils import get_write_disposition

    if not load_ids:
        return None
    tables = set()
    for load_id in load_ids:
        try:
            info = pipeline.get_load_package_info(load_id)
            for job in info.jobs.get("completed_jobs", []):
                table = job.job_file_info.table_name
                if table.startswith("_dlt_"):
                    continue
                if get_write_disposition(info.schema.tables, table) == "append":
                    tables.add(table)
        except Exception:
            logger.debug("Could not inspect load package %s", load_id, exc_info=True)
            return None
    return sorted(tables)
