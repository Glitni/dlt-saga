"""Loading packages an earlier run left pending before a run extracts."""

import logging
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from dlt_saga.pipelines.load_abort import LoadAbandonedError
from dlt_saga.pipelines.pending_packages import (
    DISCARD,
    DISCARD_IF_SAFE,
    FAIL,
    PendingPackageError,
    discard_hint,
    finish_pending_packages,
)
from dlt_saga.utility.cli.context import execution_context_scope


def _pipeline(*, load_error=None, still_pending=False, dlt_discards=False):
    """dlt pipeline double with one pending package.

    Loading it succeeds, or raises *load_error*. *dlt_discards* stands for
    dlt's auto-abort having dropped the package during the failed load. The
    package has no completed jobs unless a test sets them.
    """
    pipeline = MagicMock()
    pipeline.pipeline_name = "group__events"
    pipeline.has_pending_data = True
    pipeline.list_normalized_load_packages.return_value = ["1700000000.1"]
    pipeline.list_extracted_load_packages.return_value = []
    pipeline.get_load_package_info.return_value = _package([], {})

    def _load(*args, **kwargs):
        if load_error is None or dlt_discards:
            pipeline.has_pending_data = still_pending
        if load_error is not None:
            raise load_error

    def _abort():
        pipeline.has_pending_data = False

    pipeline.run.side_effect = _load
    pipeline.abort_packages.side_effect = _abort
    return pipeline


def _package(completed_tables, dispositions):
    jobs = [
        SimpleNamespace(job_file_info=SimpleNamespace(table_name=table))
        for table in completed_tables
    ]
    tables = {
        name: {"name": name, "write_disposition": disposition}
        for name, disposition in dispositions.items()
    }
    return SimpleNamespace(
        jobs={"completed_jobs": jobs}, schema=SimpleNamespace(tables=tables)
    )


def _partly_loaded(pipeline):
    pipeline.get_load_package_info.return_value = _package(
        ["events", "orders", "_dlt_pipeline_state"],
        {"events": "append", "orders": "merge", "_dlt_pipeline_state": "append"},
    )
    return pipeline


@pytest.fixture(autouse=True)
def _no_terminal_abort():
    with patch("dlt_saga.pipelines.load_abort._auto_abort_enabled", return_value=False):
        yield


@pytest.mark.unit
class TestLoadingFirst:
    @pytest.mark.parametrize("policy", [DISCARD_IF_SAFE, FAIL, DISCARD])
    def test_nothing_pending_runs_nothing(self, policy):
        pipeline = MagicMock()
        pipeline.has_pending_data = False

        finish_pending_packages(pipeline, policy)

        pipeline.run.assert_not_called()
        pipeline.abort_packages.assert_not_called()

    @pytest.mark.parametrize("policy", [DISCARD_IF_SAFE, FAIL, DISCARD])
    def test_a_package_that_loads_is_never_discarded(self, policy):
        pipeline = _pipeline()

        finish_pending_packages(pipeline, policy)

        pipeline.run.assert_called_once_with()
        pipeline.abort_packages.assert_not_called()

    @pytest.mark.parametrize("policy", [DISCARD_IF_SAFE, FAIL, DISCARD])
    def test_package_dlt_already_discarded_lets_the_run_extract(self, policy, caplog):
        """A terminal error: dlt's auto-abort dropped it, nothing left to decide."""
        pipeline = _pipeline(load_error=RuntimeError("bad data"), dlt_discards=True)

        with caplog.at_level(logging.WARNING):
            finish_pending_packages(pipeline, policy)

        pipeline.abort_packages.assert_not_called()
        assert "were discarded" in caplog.text


@pytest.mark.unit
class TestDiscardIfSafe:
    def test_discards_a_package_that_reached_no_append_table(self, caplog):
        pipeline = _pipeline(load_error=RuntimeError("connection reset"))

        with caplog.at_level(logging.WARNING):
            finish_pending_packages(pipeline, DISCARD_IF_SAFE)

        pipeline.abort_packages.assert_called_once_with()
        assert "Discarded load package(s) 1700000000.1" in caplog.text

    def test_keeps_a_package_partly_loaded_into_an_append_table(self):
        pipeline = _partly_loaded(_pipeline(load_error=RuntimeError("reset")))

        with pytest.raises(PendingPackageError) as raised:
            finish_pending_packages(pipeline, DISCARD_IF_SAFE)

        message = str(raised.value)
        assert "events" in message
        assert "orders" not in message
        assert "--discard-failed-pending" in message
        pipeline.abort_packages.assert_not_called()

    def test_a_package_that_cannot_be_inspected_is_kept(self):
        pipeline = _pipeline(load_error=RuntimeError("connection reset"))
        pipeline.get_load_package_info.side_effect = OSError("unreadable")

        with pytest.raises(PendingPackageError, match="could not check"):
            finish_pending_packages(pipeline, DISCARD_IF_SAFE)

        pipeline.abort_packages.assert_not_called()

    def test_still_pending_after_loading_is_discarded(self):
        pipeline = _pipeline(still_pending=True)

        finish_pending_packages(pipeline, DISCARD_IF_SAFE)

        pipeline.abort_packages.assert_called_once_with()


@pytest.mark.unit
class TestFail:
    def test_failed_load_fails_the_run_and_keeps_the_package(self):
        pipeline = _pipeline(load_error=RuntimeError("connection reset"))

        with pytest.raises(PendingPackageError) as raised:
            finish_pending_packages(pipeline, FAIL)

        message = str(raised.value)
        assert "1700000000.1" in message
        assert "connection reset" in message
        pipeline.abort_packages.assert_not_called()

    def test_names_the_flag_before_the_cause(self):
        """dlt's error text runs long; the way past it must not trail behind it."""
        pipeline = _pipeline(load_error=RuntimeError("connection reset"))

        with pytest.raises(PendingPackageError) as raised:
            finish_pending_packages(pipeline, FAIL)

        message = str(raised.value)
        assert message.index("--discard-failed-pending") < message.index(
            "connection reset"
        )

    def test_still_pending_after_loading_fails_the_run(self):
        pipeline = _pipeline(still_pending=True)

        with pytest.raises(PendingPackageError, match="still pending"):
            finish_pending_packages(pipeline, FAIL)


@pytest.mark.unit
class TestDiscard:
    def test_discards_and_names_the_append_table_that_keeps_rows(self, caplog):
        pipeline = _partly_loaded(_pipeline(load_error=RuntimeError("reset")))

        with caplog.at_level(logging.WARNING):
            finish_pending_packages(pipeline, DISCARD)

        pipeline.abort_packages.assert_called_once_with()
        partly = [r.message for r in caplog.records if "stays there" in r.message]
        assert len(partly) == 1
        assert "events" in partly[0]
        assert "orders" not in partly[0]
        assert "_dlt_pipeline_state" not in partly[0]

    def test_discard_that_fails_fails_the_run(self):
        pipeline = _pipeline(load_error=RuntimeError("connection reset"))
        pipeline.abort_packages.side_effect = OSError("permission denied")

        with pytest.raises(
            LoadAbandonedError, match="could not be discarded"
        ) as raised:
            finish_pending_packages(pipeline, DISCARD)

        # The flag was already given, so the summary must not suggest it again.
        assert not isinstance(raised.value, PendingPackageError)


@pytest.mark.unit
class TestPipelinePolicy:
    """BasePipeline takes the pipeline's config value; the flag overrides it."""

    def _finish(self, policy, **context):
        from dlt_saga.pipelines.base_pipeline import BasePipeline

        pipeline = MagicMock()
        pipeline.target_writer.config.failed_pending_packages = policy
        with patch(
            "dlt_saga.pipelines.pending_packages.finish_pending_packages"
        ) as finish:
            with execution_context_scope(None, **context):
                BasePipeline._finish_pending_packages(pipeline)
        return finish.call_args.args[1]

    def test_config_value_is_used(self):
        assert self._finish(FAIL) == FAIL

    def test_flag_discards_whatever_the_config_says(self):
        assert self._finish(FAIL, discard_failed_pending=True) == DISCARD


@pytest.mark.unit
class TestTargetConfigKey:
    def test_defaults_to_discard_if_safe(self):
        from dlt_saga.pipelines.base_pipeline import build_target_config

        config = build_target_config({"write_disposition": "append"})
        assert config.failed_pending_packages == DISCARD_IF_SAFE

    def test_unknown_value_is_a_config_error(self):
        from dlt_saga.pipelines.base_pipeline import build_target_config

        with pytest.raises(ValueError, match="failed_pending_packages"):
            build_target_config(
                {"write_disposition": "append", "failed_pending_packages": "retry"}
            )


@pytest.mark.unit
class TestSummaryHint:
    def test_names_the_flag_and_only_the_blocked_pipelines(self):
        from dlt_saga.cli import _pending_package_hint
        from dlt_saga.session import PipelineResult, SessionResult

        result = SessionResult(
            pipeline_results=[
                PipelineResult("group__a", False, "x", blocked_by_pending_package=True),
                PipelineResult("group__b", False, "y"),
                PipelineResult("group__c", True),
            ]
        )

        hint = _pending_package_hint(result)
        assert hint == discard_hint(["group__a"])
        assert "--discard-failed-pending" in hint

    def test_no_hint_without_a_blocked_pipeline(self):
        from dlt_saga.cli import _pending_package_hint
        from dlt_saga.session import PipelineResult, SessionResult

        result = SessionResult(
            pipeline_results=[PipelineResult("group__b", False, "y")]
        )

        assert _pending_package_hint(result) is None
