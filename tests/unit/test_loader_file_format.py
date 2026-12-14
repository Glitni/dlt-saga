"""Unit tests for the loader_file_format config key and its failure handling."""

from unittest.mock import MagicMock

import pytest
from dlt.common.destination.exceptions import UnsupportedDataType
from dlt.pipeline.exceptions import PipelineStepFailed

from dlt_saga.pipelines.load_abort import LoadAbandonedError
from dlt_saga.pipelines.loader_file_format import (
    UnsupportedColumnTypeError,
    raise_on_unsupported_type,
    validate_loader_file_format,
)
from dlt_saga.pipelines.target.config import TargetConfig
from dlt_saga.pipelines.target.writer import TargetWriter


def _refusal(
    data_type="json",
    file_format="parquet",
    available=("model", "jsonl"),
    more_info="Enable the dlt setting",
):
    return UnsupportedDataType(
        "bigquery", "orders", "tags", data_type, file_format, list(available), more_info
    )


def _wrapped(refusal):
    """The refusal as dlt raises it: beneath the step failure."""
    pipeline = MagicMock()
    pipeline.pipeline_name = "orders"
    try:
        raise PipelineStepFailed(pipeline, "load", "1", refusal, None) from refusal
    except PipelineStepFailed as failed:
        return failed


@pytest.mark.unit
class TestValidate:
    @pytest.mark.parametrize("value", [None, "parquet", "jsonl"])
    def test_accepted(self, value):
        validate_loader_file_format(value)
        assert TargetConfig(loader_file_format=value).loader_file_format == value

    @pytest.mark.parametrize("value", ["csv", "json", "", True])
    def test_rejected(self, value):
        with pytest.raises(ValueError, match="loader_file_format"):
            TargetConfig(loader_file_format=value)


@pytest.mark.unit
class TestBuildTargetConfig:
    def test_key_reaches_the_target_config(self):
        from dlt_saga.pipelines.base_pipeline import build_target_config

        config = build_target_config(
            {"write_disposition": "append", "loader_file_format": "jsonl"}
        )
        assert config.loader_file_format == "jsonl"

    def test_unset_by_default(self):
        from dlt_saga.pipelines.base_pipeline import build_target_config

        config = build_target_config({"write_disposition": "append"})
        assert config.loader_file_format is None


@pytest.mark.unit
class TestConsoleFilter:
    def _record(self, name, message):
        import logging

        return logging.LogRecord(name, logging.ERROR, __file__, 1, message, None, None)

    def test_dlt_report_of_the_refusal_is_dropped(self):
        from dlt_saga.utility.cli.logging import _DltFileFormatFilter

        record = self._record("dlt", str(_refusal()))
        assert not _DltFileFormatFilter().filter(record)

    def test_dlt_writer_warning_is_dropped(self):
        from dlt_saga.utility.cli.logging import _DltFileFormatFilter

        record = self._record(
            "dlt",
            "For data items in `orders` yielded as arrow and job file format "
            "jsonl native writer could not be found. A ArrowToJsonlWriter "
            "writer is used that internally converts arrow.",
        )
        assert not _DltFileFormatFilter().filter(record)

    def test_other_records_pass(self):
        from dlt_saga.utility.cli.logging import _DltFileFormatFilter

        log_filter = _DltFileFormatFilter()
        assert log_filter.filter(self._record("dlt", "Load failed"))
        assert log_filter.filter(self._record("dlt_saga.cli", str(_refusal())))


@pytest.mark.unit
class TestTargetWriter:
    def test_format_is_applied_as_a_resource_hint(self):
        data = MagicMock()

        TargetWriter(TargetConfig(loader_file_format="jsonl")).apply_hints(data)

        data.apply_hints.assert_any_call(file_format="jsonl")

    def test_unset_leaves_the_destination_default(self):
        data = MagicMock()

        TargetWriter(TargetConfig()).apply_hints(data)

        data.apply_hints.assert_any_call(file_format=None)


@pytest.mark.unit
class TestRaiseOnUnsupportedType:
    def test_other_failures_pass_through(self):
        raise_on_unsupported_type(RuntimeError("load failed"))

    def test_names_the_column_and_the_key(self):
        with pytest.raises(UnsupportedColumnTypeError) as raised:
            raise_on_unsupported_type(_wrapped(_refusal()))

        message = str(raised.value)
        assert "column 'tags' of orders" in message
        assert "from parquet files" in message
        assert "nested values" in message
        assert "`loader_file_format: jsonl`" in message
        assert "Enable the dlt setting" not in message

    def test_is_a_recorded_run_failure(self):
        with pytest.raises(LoadAbandonedError):
            raise_on_unsupported_type(_wrapped(_refusal()))

    def test_suggests_the_format_that_takes_the_type(self):
        refusal = _refusal("timestamp", "jsonl", ("parquet",))

        with pytest.raises(UnsupportedColumnTypeError) as raised:
            raise_on_unsupported_type(_wrapped(refusal))

        message = str(raised.value)
        assert "`loader_file_format: parquet`" in message
        assert "nested values" not in message

    def test_without_a_usable_format_keeps_the_destination_advice(self):
        refusal = _refusal("time", "parquet", ("model",), "Convert the column")

        with pytest.raises(UnsupportedColumnTypeError) as raised:
            raise_on_unsupported_type(_wrapped(refusal))

        message = str(raised.value)
        assert "loader_file_format" not in message
        assert message.endswith("Convert the column")


@pytest.mark.unit
class TestExecuteDltRun:
    def test_refusal_is_raised_as_a_saga_error(self):
        from dlt_saga.destinations.duckdb.destination import DuckDBDestination

        pipeline = MagicMock()
        pipeline.has_pending_data = False
        exc = _wrapped(_refusal())
        pipeline.run.side_effect = exc

        with pytest.raises(UnsupportedColumnTypeError) as raised:
            DuckDBDestination.execute_dlt_run(MagicMock(), pipeline, data=[])

        assert raised.value.__cause__ is exc
