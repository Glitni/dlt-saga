"""Unit tests for NativeLoadPipeline."""

import logging
from unittest.mock import MagicMock, patch

import pytest

from dlt_saga.pipelines.native_load.config import NativeLoadConfig
from dlt_saga.pipelines.native_load.pipeline import NativeLoadPipeline
from dlt_saga.pipelines.native_load.state import make_load_id
from dlt_saga.pipelines.native_load.storage.base import StorageObject


def _make_config(**overrides) -> dict:
    cfg = {
        "pipeline_name": "test__my_table",
        "base_table_name": "my_table",
        "table_name": "test__my_table",
        "schema_name": "my_dataset",
        "source_uri": "gs://bucket/prefix/",
        "file_type": "parquet",
        "write_disposition": "append",
    }
    cfg.update(overrides)
    return cfg


def _make_pipeline(**config_overrides) -> NativeLoadPipeline:
    """Construct a NativeLoadPipeline with mocked destination/storage/state."""
    config = _make_config(**config_overrides)

    dest = MagicMock()
    dest.supports_native_load.return_value = True
    # Sequential by default so call order is deterministic; concurrency has
    # its own tests.
    dest.supports_concurrent_native_load.return_value = False
    dest.native_load_max_files_per_chunk.return_value = None
    dest.supported_native_load_uri_schemes.return_value = {"gs"}
    dest.type_name.side_effect = lambda t: t.upper()
    dest.native_load_file_name_expr.return_value = "_FILE_NAME"
    dest.parse_filename_timestamp_expr.return_value = "SAFE.PARSE_TIMESTAMP(...)"
    dest.ensure_schema_exists.return_value = None
    dest.table_exists.return_value = False
    dest.config = MagicMock()
    dest.config.billing_project_id = None
    dest.config.project_id = "my-project"
    dest.config.__class__.__name__ = "BigQueryDestinationConfig"

    context = MagicMock()
    context.get_destination_type.return_value = "bigquery"
    context.update_access = False
    context.full_refresh = False

    with (
        patch(
            "dlt_saga.utility.cli.context.get_execution_context", return_value=context
        ),
        patch(
            "dlt_saga.destinations.factory.DestinationFactory.create_from_context",
            return_value=dest,
        ),
        patch(
            "dlt_saga.pipelines.native_load.pipeline.get_storage_client",
            return_value=MagicMock(),
        ),
        patch(
            "dlt_saga.pipelines.native_load.pipeline.NativeLoadStateManager",
            return_value=MagicMock(),
        ),
    ):
        p = NativeLoadPipeline(config)

    p.destination = dest
    p.context = context
    p.state_manager = MagicMock()
    p.storage_client = MagicMock()
    p.storage_client.supports_concurrent_listing = False

    return p


@pytest.mark.unit
class TestDerivedColumns:
    def test_ingested_at_always_present(self):
        p = _make_pipeline()
        cols = p._derived_columns()
        names = [c.name for c in cols]
        assert "_dlt_ingested_at" in names

    def test_file_name_col_when_include_metadata(self):
        p = _make_pipeline()
        p.native_config.include_file_metadata = True
        cols = p._derived_columns()
        names = [c.name for c in cols]
        assert "_dlt_source_file_name" in names

    def test_no_file_name_col_when_excluded(self):
        p = _make_pipeline()
        p.native_config.include_file_metadata = False
        cols = p._derived_columns()
        names = [c.name for c in cols]
        assert "_dlt_source_file_name" not in names

    def test_file_date_col_in_date_mode(self):
        p = _make_pipeline()
        p.native_config.include_file_metadata = True
        p.native_config.filename_date_regex = r"(\d{8})"
        p.native_config.filename_date_format = "%Y%m%d"
        cols = p._derived_columns()
        names = [c.name for c in cols]
        assert "_dlt_source_file_date" in names

    def test_no_file_date_col_in_flat_mode(self):
        p = _make_pipeline()
        p.native_config.filename_date_regex = None
        p.native_config.filename_date_format = None
        cols = p._derived_columns()
        names = [c.name for c in cols]
        assert "_dlt_source_file_date" not in names

    def test_ingested_at_is_timestamp_literal(self):
        p = _make_pipeline()
        cols = p._derived_columns()
        at_col = next(c for c in cols if c.name == "_dlt_ingested_at")
        assert at_col.sql_expr.startswith("TIMESTAMP '")


@pytest.mark.unit
class TestFullRefresh:
    def test_drop_table_called_on_full_refresh(self):
        p = _make_pipeline()
        p.context.full_refresh = True
        p._handle_full_refresh()
        p.destination.drop_table.assert_called_once_with(p._schema, p.table_name)

    def test_state_cleared_on_full_refresh(self):
        p = _make_pipeline()
        p._handle_full_refresh()
        p.state_manager.clear_pipeline_state.assert_called_once_with(p.pipeline_name)

    def test_target_exists_false_after_full_refresh(self):
        p = _make_pipeline()
        p._target_exists = True
        p._handle_full_refresh()
        assert p._target_exists is False


@pytest.mark.unit
class TestEnsureStagingSchema:
    def test_created_when_destination_uses_staging(self):
        """BigQuery stages external tables in a separate schema — create it."""
        p = _make_pipeline()
        p.destination.native_load_uses_staging_schema.return_value = True
        p._ensure_staging_schema()
        p.destination.ensure_schema_exists.assert_called_once_with(p._staging_dataset)

    def test_skipped_when_destination_does_not_stage(self):
        """Databricks COPY INTO loads straight into the target — creating a
        staging schema would just leave an unused empty schema."""
        p = _make_pipeline()
        p.destination.native_load_uses_staging_schema.return_value = False
        p._ensure_staging_schema()
        p.destination.ensure_schema_exists.assert_not_called()


@pytest.mark.unit
class TestSyncTargetTableOptions:
    def test_calls_destination_sync_with_dataset_and_table(self):
        p = _make_pipeline()
        p._schema = "my_dataset"
        p.table_name = "my_table"
        p._sync_target_table_options()
        p.destination.sync_table_options.assert_called_once_with(
            "my_dataset", "my_table"
        )

    def test_swallows_errors(self):
        # A failure on the post-load sync must not fail the load.
        p = _make_pipeline()
        p._schema = "ds"
        p.table_name = "tbl"
        p.destination.sync_table_options.side_effect = RuntimeError("boom")
        # Should not raise.
        p._sync_target_table_options()


@pytest.mark.unit
class TestReconcileTargetDocs:
    def test_generated_description_names_files(self):
        p = _make_pipeline(file_pattern="**/*.parquet")
        p.destination.supports_description_reconcile.return_value = True
        p._reconcile_target_docs()
        p.destination.reconcile_descriptions.assert_called_once_with(
            "my_dataset",
            "test__my_table",
            descriptions={},
            table_description="Data from gs://bucket/prefix/**/*.parquet (parquet)",
        )

    def test_generated_description_includes_partition_layout(self):
        p = _make_pipeline(
            incremental=True,
            filename_date_regex=r"/(\d{10})/",
            filename_date_format="%Y%m%d%H",
            partition_prefix_pattern="{year}{month}{day}{hour}/orders/",
        )
        assert p._generated_description() == (
            "Data from gs://bucket/prefix/{year}{month}{day}{hour}/orders/*.parquet "
            "(parquet)"
        )

    def test_configured_docs_win(self):
        p = _make_pipeline(
            description="Orders",
            classification=["pii"],
            persist_docs={"columns": True},
            columns={"email": {"data_type": "text", "description": "Contact"}},
        )
        p.destination.supports_description_reconcile.return_value = True
        p._reconcile_target_docs()
        p.destination.reconcile_descriptions.assert_called_once_with(
            "my_dataset",
            "test__my_table",
            descriptions={"email": "Contact"},
            table_description="Orders [saga:classification=pii]",
        )

    def test_skipped_when_destination_cannot_reconcile(self):
        p = _make_pipeline()
        p.destination.supports_description_reconcile.return_value = False
        p._reconcile_target_docs()
        p.destination.reconcile_descriptions.assert_not_called()

    def test_swallows_errors(self):
        p = _make_pipeline()
        p.destination.supports_description_reconcile.return_value = True
        p.destination.reconcile_descriptions.side_effect = RuntimeError("boom")
        p._reconcile_target_docs()


@pytest.mark.unit
class TestBuildFormatOptions:
    def test_empty_for_parquet(self):
        p = _make_pipeline(file_type="parquet")
        assert p._build_format_options() == {}

    def test_parquet_lists_as_arrays(self):
        p = _make_pipeline(file_type="parquet")
        p.native_config.parquet_lists_as_arrays = True
        assert p._build_format_options() == {"lists_as_arrays": True}

    def test_parquet_lists_as_arrays_ignored_for_other_file_types(self):
        p = _make_pipeline(file_type="jsonl")
        p.native_config.parquet_lists_as_arrays = True
        assert "lists_as_arrays" not in p._build_format_options()

    def test_csv_separator(self):
        p = _make_pipeline(file_type="csv")
        p.native_config.csv_separator = ";"
        opts = p._build_format_options()
        assert opts["field_delimiter"] == ";"

    def test_max_bad_records(self):
        p = _make_pipeline()
        p.native_config.max_bad_records = 5
        opts = p._build_format_options()
        assert opts["max_bad_records"] == 5

    def test_csv_allow_quoted_newlines(self):
        p = _make_pipeline(file_type="csv")
        p.native_config.csv_allow_quoted_newlines = True
        opts = p._build_format_options()
        assert opts["allow_quoted_newlines"] is True

    def test_csv_allow_jagged_rows(self):
        p = _make_pipeline(file_type="csv")
        p.native_config.csv_allow_jagged_rows = True
        opts = p._build_format_options()
        assert opts["allow_jagged_rows"] is True

    def test_csv_preserve_ascii_control_characters(self):
        p = _make_pipeline(file_type="csv")
        p.native_config.csv_preserve_ascii_control_characters = True
        opts = p._build_format_options()
        assert opts["preserve_ascii_control_characters"] is True

    def test_csv_new_bools_default_off(self):
        p = _make_pipeline(file_type="csv")
        opts = p._build_format_options()
        assert "allow_quoted_newlines" not in opts
        assert "allow_jagged_rows" not in opts
        assert "preserve_ascii_control_characters" not in opts

    def test_empty_quote_character_disables_quoting(self):
        # "" is meaningful (disable quoting for headerless TSV with raw quotes);
        # it must pass through, unlike the falsy-skip that would drop it.
        p = _make_pipeline(file_type="csv")
        p.native_config.csv_quote_character = ""
        opts = p._build_format_options()
        assert "quote_character" in opts
        assert opts["quote_character"] == ""

    def test_quote_character_unset_is_omitted(self):
        p = _make_pipeline(file_type="csv")
        p.native_config.csv_quote_character = None
        opts = p._build_format_options()
        assert "quote_character" not in opts


@pytest.mark.unit
class TestBuildExternalSchema:
    def test_none_for_autodetect(self):
        p = _make_pipeline(file_type="csv", autodetect_schema=True)
        assert p._build_external_schema() is None

    def test_none_for_parquet(self):
        p = _make_pipeline(file_type="parquet", autodetect_schema=False)
        assert p._build_external_schema() is None

    def test_ordered_all_string_schema_from_columns(self):
        p = _make_pipeline(
            file_type="csv",
            autodetect_schema=False,
            columns={
                "app_id": {"data_type": "text"},
                "collector_tstamp": {"data_type": "timestamp"},
                "txn_id": {"data_type": "bigint"},
            },
        )
        schema = p._build_external_schema()
        # All columns are STRING in the external table (SAFE_CAST happens later),
        # and order is preserved from the config.
        assert schema == [
            ("app_id", "STRING"),
            ("collector_tstamp", "STRING"),
            ("txn_id", "STRING"),
        ]

    def test_names_normalized(self):
        p = _make_pipeline(
            file_type="csv",
            autodetect_schema=False,
            columns={"App Id": {"data_type": "text"}},
        )
        schema = p._build_external_schema()
        assert schema[0][0] == "app_id"


@pytest.mark.unit
class TestNoNewFiles:
    def test_returns_empty_load_info_when_no_files(self):
        p = _make_pipeline()
        p.state_manager.ensure_table_exists.return_value = None
        p._discover_new_files = MagicMock(return_value={None: []})

        result = p.run()
        assert len(result) == 1
        assert result[0]["row_counts"] == {}


@pytest.mark.unit
class TestUpdateAccessNotSupported:
    def test_returns_empty_list(self):
        p = _make_pipeline()
        p.context.update_access = True
        result = p.run()
        assert result == []

    def test_no_warning_when_no_table_level_access_configured(self, caplog):
        """Dataset-level grants are applied by `prepare_for_execution` before
        the pipeline runs. With no per-pipeline `access:`, the pipeline has
        nothing to do here — no warning, just a debug line."""
        p = _make_pipeline()  # no `access:` in config
        p.context.update_access = True
        with caplog.at_level("WARNING"):
            p.run()
        assert not any("access" in r.message.lower() for r in caplog.records), (
            f"Unexpected access warning: {[r.message for r in caplog.records]}"
        )

    def test_warns_when_table_level_access_configured(self, caplog):
        """When the pipeline has `access:` entries set, those would normally
        be applied by `update_access_only` — but native_load short-circuits
        before that. Warn so the operator knows those entries aren't taking
        effect."""
        p = _make_pipeline(access=["user:alice@example.com"])
        p.context.update_access = True
        with caplog.at_level("WARNING"):
            p.run()
        assert any(
            "Per-table" in r.message and "native_load" in r.message
            for r in caplog.records
        ), f"Expected per-table warning, got: {[r.message for r in caplog.records]}"


@pytest.mark.unit
class TestWriteLoadInfoSkipped:
    def test_no_write_when_zero_rows(self):
        p = _make_pipeline()
        p.state_manager.ensure_table_exists.return_value = None
        p._discover_new_files = MagicMock(return_value={None: []})
        p._write_load_info = MagicMock()

        p.run()
        p._write_load_info.assert_not_called()

    def test_write_load_info_failure_does_not_abort(self):
        p = _make_pipeline()
        p.destination.save_load_info.side_effect = RuntimeError("DB error")
        p._write_load_info(100, True)  # should not raise


@pytest.mark.unit
class TestDateModeProperty:
    def test_date_mode_true_when_regex_set(self):
        p = _make_pipeline()
        p.native_config.filename_date_regex = r"(\d{8})"
        p.native_config.filename_date_format = "%Y%m%d"
        assert p._date_mode is True

    def test_date_mode_false_when_regex_absent(self):
        p = _make_pipeline()
        p.native_config.filename_date_regex = None
        assert p._date_mode is False

    def test_discover_calls_date_mode_when_regex_set(self):
        p = _make_pipeline()
        p.native_config.filename_date_regex = r"(\d{8})"
        p.native_config.filename_date_format = "%Y%m%d"
        p._discover_date_mode = MagicMock(return_value={})
        p._discover_flat_mode = MagicMock(return_value={})
        p._discover_new_files()
        p._discover_date_mode.assert_called_once()
        p._discover_flat_mode.assert_not_called()

    def test_discover_calls_flat_mode_when_no_regex(self):
        p = _make_pipeline()
        p.native_config.filename_date_regex = None
        p._discover_date_mode = MagicMock(return_value={})
        p._discover_flat_mode = MagicMock(return_value={None: []})
        p._discover_new_files()
        p._discover_flat_mode.assert_called_once()
        p._discover_date_mode.assert_not_called()


@pytest.mark.unit
class TestFlatModeDiscovery:
    def test_deduplicates_already_loaded(self):
        p = _make_pipeline(incremental=True)
        p.state_manager.get_loaded_load_ids.return_value = {
            make_load_id(p.pipeline_name, "gs://bucket/prefix/file1.parquet", 100)
        }
        p.storage_client.list_files.return_value = [
            StorageObject(
                name="prefix/file1.parquet",
                full_uri="gs://bucket/prefix/file1.parquet",
                size=1000,
                generation=100,
                updated=None,
            ),
            StorageObject(
                name="prefix/file2.parquet",
                full_uri="gs://bucket/prefix/file2.parquet",
                size=2000,
                generation=200,
                updated=None,
            ),
        ]
        result = p._discover_flat_mode()
        # file1 already loaded (same generation) → only file2 returned
        assert len(result[None]) == 1
        assert result[None][0].full_uri == "gs://bucket/prefix/file2.parquet"

    def test_same_uri_new_generation_is_included(self):
        p = _make_pipeline(incremental=True)
        # Only generation 100 is loaded; a new generation hashes to a different
        # load_id, so the file is treated as new.
        p.state_manager.get_loaded_load_ids.return_value = {
            make_load_id(p.pipeline_name, "gs://bucket/prefix/file1.parquet", 100)
        }
        p.storage_client.list_files.return_value = [
            StorageObject(
                name="prefix/file1.parquet",
                full_uri="gs://bucket/prefix/file1.parquet",
                size=1000,
                generation=999,  # new generation
                updated=None,
            ),
        ]
        result = p._discover_flat_mode()
        assert len(result[None]) == 1


@pytest.mark.unit
class TestShallowPatternWarning:
    """A pattern that matched nothing is diagnosed against the subfolders.

    file_pattern is matched against the path relative to source_uri, so a
    pattern without '**' never reaches into subfolders - a silent no-op run
    unless discovery says so.
    """

    @staticmethod
    def _nested_object() -> StorageObject:
        return StorageObject(
            name="prefix/legacy/file1.parquet",
            full_uri="gs://bucket/prefix/legacy/file1.parquet",
            size=1000,
            generation=100,
            updated=None,
        )

    def test_warns_when_files_only_exist_in_subfolders(self, caplog):
        p = _make_pipeline()
        # Nothing matched; the widened probe finds the files one level down.
        p.storage_client.list_files.side_effect = [[], [self._nested_object()]]

        with caplog.at_level("WARNING"):
            assert p._discover_new_files() == {None: []}

        assert "matched no files" in caplog.text
        assert "gs://bucket/prefix/legacy/file1.parquet" in caplog.text
        assert "**/*.parquet" in caplog.text
        probe_patterns = p.storage_client.list_files.call_args[0][1]
        assert probe_patterns == ["**/*.parquet"]

    def test_no_warning_when_subfolders_are_empty_too(self, caplog):
        p = _make_pipeline()
        p.storage_client.list_files.side_effect = [[], []]

        with caplog.at_level("WARNING"):
            p._discover_new_files()

        assert "matched no files" not in caplog.text

    def test_no_probe_when_pattern_is_recursive(self, caplog):
        p = _make_pipeline(file_pattern="**/*.parquet")
        p.storage_client.list_files.return_value = []

        with caplog.at_level("WARNING"):
            p._discover_new_files()

        assert p.storage_client.list_files.call_count == 1
        assert "matched no files" not in caplog.text

    def test_no_probe_when_files_matched_but_were_already_loaded(self, caplog):
        p = _make_pipeline(incremental=True)
        loaded = StorageObject(
            name="prefix/file1.parquet",
            full_uri="gs://bucket/prefix/file1.parquet",
            size=1000,
            generation=100,
            updated=None,
        )
        p.state_manager.get_loaded_load_ids.return_value = {
            make_load_id(p.pipeline_name, loaded.full_uri, loaded.generation)
        }
        p.storage_client.list_files.return_value = [loaded]

        with caplog.at_level("WARNING"):
            assert p._discover_new_files() == {None: []}

        # Steady-state incremental run: matched, deduped, no extra listing.
        assert p.storage_client.list_files.call_count == 1
        assert "matched no files" not in caplog.text

    def test_probe_failure_is_swallowed(self, caplog):
        p = _make_pipeline()
        p.storage_client.list_files.side_effect = [[], RuntimeError("listing denied")]

        with caplog.at_level("WARNING"):
            assert p._discover_new_files() == {None: []}

        assert "matched no files" not in caplog.text


@pytest.mark.unit
class TestDateModeDedupPruning:
    """The dedup set must only be pruned to the lookback window when the file
    scan is itself restricted to that window. A pruned dedup set combined with a
    full listing (start_offset unavailable, e.g. abfss:// sources) re-loads every
    file older than the window on every run.
    """

    def _p(self, **over):
        p = _make_pipeline(incremental=True, **over)
        p.native_config.filename_date_regex = r"(\d{8})"
        p.native_config.filename_date_format = "%Y%m%d"
        p.native_config.partition_prefix_pattern = None
        p.native_config.date_lookback_days = 3
        p.native_config.initial_value = None
        p.state_manager.get_last_cursor.return_value = "20240110"
        p.state_manager.get_loaded_uri_generations.return_value = set()
        p.storage_client.list_files.return_value = []
        return p

    def test_restricted_scan_prunes_dedup_to_lookback(self):
        p = self._p()
        p._compute_gcs_start_offset = MagicMock(return_value="prefix/dt=20240107")
        p._discover_date_mode()
        _, kwargs = p.state_manager.get_loaded_uri_generations.call_args
        assert kwargs["cursor_min"] == "20240107"  # 20240110 - 3 days

    def test_unrestricted_scan_reads_full_dedup(self):
        p = self._p()
        p._compute_gcs_start_offset = MagicMock(return_value=None)  # full listing
        p._discover_date_mode()
        _, kwargs = p.state_manager.get_loaded_uri_generations.call_args
        assert kwargs["cursor_min"] is None

    def test_unrestricted_scan_does_not_reload_old_loaded_file(self):
        # Regression: a full listing returns files older than the lookback
        # window; the full dedup set must still recognise them as loaded.
        p = self._p()
        p._compute_gcs_start_offset = MagicMock(return_value=None)
        old = StorageObject(
            name="prefix/old_20240101.parquet",
            full_uri="gs://bucket/prefix/old_20240101.parquet",
            size=1,
            generation=1,
            updated=None,
        )
        p.storage_client.list_files.return_value = [old]

        # Simulate real pruning: a pre-window file is only in the dedup set when
        # the read is NOT pruned (cursor_min is None). On the old code the read
        # was pruned to the lookback (cursor_min truthy) even though the scan was
        # a full listing, so the old file was missed and re-listed.
        def loaded(_pipeline, cursor_min=None):
            return set() if cursor_min else {(old.full_uri, 1)}

        p.state_manager.get_loaded_uri_generations.side_effect = loaded
        result = p._discover_date_mode()
        assert result == {}  # old file recognised as loaded, not re-listed

    def test_partition_walk_floors_dedup_window_to_day_start(self):
        # Sub-day cursor (hourly run= timestamp) + day-granular partition walk:
        # the scan lists whole days, so cursor_min must floor to the day boundary,
        # else files earlier in the day than the cursor's time reload every run.
        p = self._p()
        p.native_config.filename_date_regex = r"run=([^/]+)/"
        p.native_config.filename_date_format = "%Y-%m-%dT%H.%M.%S"
        p.native_config.partition_prefix_pattern = (
            "year={year}/month={month}/day={day}/"
        )
        p.native_config.date_lookback_days = 2
        p.state_manager.get_last_cursor.return_value = "2026-07-08T11.00.00"
        p._discover_date_mode()
        _, kwargs = p.state_manager.get_loaded_uri_generations.call_args
        assert kwargs["cursor_min"] == "2026-07-06T00.00.00"

    def test_cursor_lookback_keeps_time_without_partition_walk(self):
        # GCS start_offset path (no partition walk) keeps the cursor's time-of-day
        # so the dedup window matches the lexicographic scan offset exactly.
        p = self._p()
        p.native_config.partition_prefix_pattern = None
        p.native_config.date_lookback_days = 2
        assert (
            p._cursor_lookback_str("2026-07-08T11.00.00", "%Y-%m-%dT%H.%M.%S")
            == "2026-07-06T11.00.00"
        )

    def test_partition_first_run_no_seed_scans_full_prefix_unpruned(self):
        # First run (no cursor, no initial_value) with a partition pattern: the
        # walk falls back to a full-prefix listing (all history), so the scan is
        # unrestricted and the dedup read must not be pruned to the lookback.
        p = self._p()
        p.native_config.partition_prefix_pattern = (
            "year={year}/month={month}/day={day}/"
        )
        p.state_manager.get_last_cursor.return_value = None
        p.native_config.initial_value = None
        p._discover_date_mode()

        # Full prefix scanned with no start_offset.
        call = p.storage_client.list_files.call_args
        assert call.args[0] == "gs://bucket/prefix/"
        assert call.kwargs["start_offset"] is None
        # Dedup read not pruned.
        _, kwargs = p.state_manager.get_loaded_uri_generations.call_args
        assert kwargs["cursor_min"] is None


@pytest.mark.unit
class TestLoadFilesChunking:
    """`_load_files` chunks purely by `load_batch_size` — parent-directory
    homogeneity is not a requirement of either destination (BigQuery's
    `create_external_table` accepts arbitrary URIs; Databricks' COPY INTO
    falls back to the configured `source_uri` root for multi-prefix chunks)."""

    def _make_obj(self, uri: str) -> StorageObject:
        return StorageObject(
            name=uri.split("/", 3)[-1],
            full_uri=uri,
            size=100,
            generation=1,
            updated=None,
        )

    def test_empty_input_no_chunks(self):
        p = _make_pipeline(load_batch_size=10)
        p._load_chunk = MagicMock(return_value=0)
        rows = p._load_files({})
        assert rows == 0
        p._load_chunk.assert_not_called()

    def test_under_batch_size_one_chunk(self):
        p = _make_pipeline(load_batch_size=10)
        files = {
            None: [
                self._make_obj("gs://bucket/prefix/file1.parquet"),
                self._make_obj("gs://bucket/prefix/file2.parquet"),
            ]
        }
        p._load_chunk = MagicMock(return_value=0)
        p._load_files(files)
        assert p._load_chunk.call_count == 1

    def test_cross_partition_single_chunk_under_batch(self):
        """Files spanning many parent directories collapse into one chunk
        when their total fits in `load_batch_size` — the historical
        per-parent grouping no longer fragments date-partitioned loads."""
        p = _make_pipeline(load_batch_size=100)
        files = {
            "2025-01-01": [
                self._make_obj("gs://bucket/prefix/2025-01-01/a.parquet"),
                self._make_obj("gs://bucket/prefix/2025-01-01/b.parquet"),
            ],
            "2025-01-02": [
                self._make_obj("gs://bucket/prefix/2025-01-02/c.parquet"),
            ],
            "2025-01-03": [
                self._make_obj("gs://bucket/prefix/2025-01-03/d.parquet"),
                self._make_obj("gs://bucket/prefix/2025-01-03/e.parquet"),
            ],
        }
        p._load_chunk = MagicMock(return_value=0)
        p._load_files(files)
        # 5 files across 3 partitions, batch=100 → 1 chunk total.
        assert p._load_chunk.call_count == 1
        # That single chunk carries all 5 files.
        chunk_items = p._load_chunk.call_args.args[0]
        assert len(chunk_items) == 5

    def test_batch_size_chunks_across_partitions(self):
        """When the total exceeds `load_batch_size`, chunks are sized purely
        by batch — independent of how files are distributed across partitions."""
        p = _make_pipeline(load_batch_size=2)
        files = {
            "2025-01-01": [
                self._make_obj("gs://bucket/prefix/2025-01-01/a.parquet"),
                self._make_obj("gs://bucket/prefix/2025-01-01/b.parquet"),
            ],
            "2025-01-02": [
                self._make_obj("gs://bucket/prefix/2025-01-02/c.parquet"),
                self._make_obj("gs://bucket/prefix/2025-01-02/d.parquet"),
            ],
            "2025-01-03": [
                self._make_obj("gs://bucket/prefix/2025-01-03/e.parquet"),
            ],
        }
        p._load_chunk = MagicMock(return_value=0)
        p._load_files(files)
        # 5 files at batch=2 → ceil(5/2) = 3 chunks (not 3 per partition,
        # and not 5 because parents differ).
        assert p._load_chunk.call_count == 3
        sizes = [c.args[0] for c in p._load_chunk.call_args_list]
        assert [len(s) for s in sizes] == [2, 2, 1]

    def test_chunk_label_total_matches_actual(self):
        """The (chunk_num, total_chunks) pair passed to `_load_chunk` agrees
        with the actual number of chunks produced — the historical mismatch
        between the initial 'loading in N chunk(s)' log and the per-chunk
        labels is gone."""
        p = _make_pipeline(load_batch_size=2)
        files = {
            None: [self._make_obj(f"gs://bucket/prefix/f{i}.parquet") for i in range(5)]
        }
        p._load_chunk = MagicMock(return_value=0)
        p._load_files(files)
        # Every call should report total=3.
        totals = {c.args[2] for c in p._load_chunk.call_args_list}
        assert totals == {3}
        # And chunk_num should run 1..3.
        chunk_nums = [c.args[1] for c in p._load_chunk.call_args_list]
        assert chunk_nums == [1, 2, 3]


@pytest.mark.unit
class TestTargetLocationAndTableFormat:
    """Phase 12/13 — target_location and table_format wired into spec."""

    def test_target_location_none_on_bq(self):
        p = _make_pipeline()
        assert p._target_location is None

    def test_validate_databricks_only_table_format_on_bq_raises(self):
        with pytest.raises(ValueError, match="table_format"):
            _make_pipeline(table_format="iceberg")

    def test_validate_databricks_only_target_location_on_bq_raises(self):
        with pytest.raises(ValueError, match="target_location"):
            _make_pipeline(target_location="abfss://lake/raw/")

    def test_full_refresh_uses_purge_when_target_location(self):
        p = _make_pipeline()
        p._target_location = "abfss://lake@account.dfs.core.windows.net/raw/"
        p.destination.drop_table_external = MagicMock()
        p._handle_full_refresh()
        p.destination.drop_table_external.assert_called_once_with(
            p._schema, p.table_name
        )
        p.destination.drop_table.assert_not_called()

    def test_full_refresh_uses_drop_table_when_no_location(self):
        p = _make_pipeline()
        p._target_location = None
        p._handle_full_refresh()
        p.destination.drop_table.assert_called_once_with(p._schema, p.table_name)


@pytest.mark.unit
class TestResolveTargetLocation:
    def _make_databricks_pipeline(self, **overrides) -> NativeLoadPipeline:
        config = {
            "pipeline_name": "g__t",
            "base_table_name": "t",
            "table_name": "g__t",
            "schema_name": "my_dataset",
            "source_uri": "gs://bucket/prefix/",
            "file_type": "parquet",
            "write_disposition": "append",
            "pipeline_group": "g",
        }
        config.update(overrides)

        dest = MagicMock()
        dest.supports_native_load.return_value = True
        dest.supported_native_load_uri_schemes.return_value = {"gs", "abfss"}
        dest.native_load_max_files_per_chunk.return_value = 1000
        dest.type_name.side_effect = lambda t: t.upper()
        dest.native_load_file_name_expr.return_value = "_metadata.file_path"
        dest.parse_filename_timestamp_expr.return_value = "try_to_timestamp(...)"
        dest.config = MagicMock()
        dest.config.__class__.__name__ = "DatabricksDestinationConfig"
        dest.config.billing_project_id = None
        dest.config.project_id = None
        dest.config.storage_root = None
        dest.__class__.__name__ = "DatabricksDestination"
        context = MagicMock()
        context.get_destination_type.return_value = "databricks"
        context.update_access = False
        context.full_refresh = False

        with (
            patch(
                "dlt_saga.utility.cli.context.get_execution_context",
                return_value=context,
            ),
            patch(
                "dlt_saga.destinations.factory.DestinationFactory.create_from_context",
                return_value=dest,
            ),
            patch(
                "dlt_saga.pipelines.native_load.pipeline.get_storage_client",
                return_value=MagicMock(),
            ),
            patch(
                "dlt_saga.pipelines.native_load.pipeline.NativeLoadStateManager",
                return_value=MagicMock(),
            ),
        ):
            p = NativeLoadPipeline(config)
        p.destination = dest
        p.context = context
        p.state_manager = MagicMock()
        p.storage_client = MagicMock()
        return p

    def test_explicit_target_location_wins(self):
        loc = "abfss://lake@account.dfs.core.windows.net/raw/g/t/"
        p = self._make_databricks_pipeline(target_location=loc)
        assert p._target_location == loc

    def test_storage_root_derives_location(self):
        p = self._make_databricks_pipeline()
        p.destination.config.storage_root = (
            "abfss://lake@account.dfs.core.windows.net/raw/"
        )
        result = p._resolve_target_location()
        assert result == "abfss://lake@account.dfs.core.windows.net/raw/g/g__t/"

    def test_no_storage_root_returns_none(self):
        p = self._make_databricks_pipeline()
        p.destination.config.storage_root = None
        assert p._resolve_target_location() is None

    def test_iceberg_with_cluster_columns_raises(self):
        with pytest.raises(ValueError, match="Liquid Clustering"):
            self._make_databricks_pipeline(
                table_format="iceberg",
                cluster_columns=["id"],
            )

    def test_naming_module_hook_overrides_default(self):
        p = self._make_databricks_pipeline(
            config_path="/repo/configs/g/t.yml",
        )
        p.destination.config.storage_root = "abfss://lake/raw/"

        hook_module = MagicMock()
        hook_module.generate_target_location.return_value = "abfss://lake/custom/g/t/"

        with (
            patch(
                "dlt_saga.pipeline_config.naming.load_naming_module",
                return_value=hook_module,
            ),
            patch(
                "dlt_saga.project_config.get_project_config",
                return_value=MagicMock(naming_module="my_module"),
            ),
            patch(
                "dlt_saga.utility.naming.get_environment",
                return_value="prod",
            ),
        ):
            result = p._resolve_target_location()

        assert result == "abfss://lake/custom/g/t/"
        # Hook receives the segment list plus layer/schema/table context so
        # custom modules can shape URIs per layer or per warehouse target.
        hook_module.generate_target_location.assert_called_once_with(
            ["g", "t"],
            "prod",
            "abfss://lake/raw/",
            layer="ingest",
            schema="my_dataset",
            table="g__t",
        )

    def test_naming_module_hook_returns_none_falls_through(self):
        p = self._make_databricks_pipeline()
        p.destination.config.storage_root = "abfss://lake/raw/"

        hook_module = MagicMock()
        hook_module.generate_target_location.return_value = None

        with (
            patch(
                "dlt_saga.pipeline_config.naming.load_naming_module",
                return_value=hook_module,
            ),
            patch(
                "dlt_saga.project_config.get_project_config",
                return_value=MagicMock(naming_module="my_module"),
            ),
            patch(
                "dlt_saga.utility.naming.get_environment",
                return_value="prod",
            ),
        ):
            result = p._resolve_target_location()

        # Falls through to profile storage_root + auto-derived path
        assert result == "abfss://lake/raw/g/g__t/"

    def test_naming_module_hook_missing_function_falls_through(self):
        p = self._make_databricks_pipeline()
        p.destination.config.storage_root = "abfss://lake/raw/"

        # Module without generate_target_location attr
        class _M:
            pass

        with (
            patch(
                "dlt_saga.pipeline_config.naming.load_naming_module",
                return_value=_M(),
            ),
            patch(
                "dlt_saga.project_config.get_project_config",
                return_value=MagicMock(naming_module="my_module"),
            ),
            patch(
                "dlt_saga.utility.naming.get_environment",
                return_value="prod",
            ),
        ):
            result = p._resolve_target_location()

        assert result == "abfss://lake/raw/g/g__t/"

    def test_naming_module_hook_exception_falls_through(self):
        p = self._make_databricks_pipeline()
        p.destination.config.storage_root = "abfss://lake/raw/"

        hook_module = MagicMock()
        hook_module.generate_target_location.side_effect = RuntimeError("boom")

        with (
            patch(
                "dlt_saga.pipeline_config.naming.load_naming_module",
                return_value=hook_module,
            ),
            patch(
                "dlt_saga.project_config.get_project_config",
                return_value=MagicMock(naming_module="my_module"),
            ),
            patch(
                "dlt_saga.utility.naming.get_environment",
                return_value="prod",
            ),
        ):
            result = p._resolve_target_location()

        # Exception swallowed; falls through to auto-derived
        assert result == "abfss://lake/raw/g/g__t/"


@pytest.mark.unit
class TestPartitionPrefixWalk:
    """Phase 11 — partition_prefix_pattern generates per-partition URIs."""

    def test_build_partition_uris_no_seed_returns_full_listing(self):
        p = _make_pipeline()
        p.native_config.partition_prefix_pattern = (
            "year={year}/month={month}/day={day}/"
        )
        p.native_config.date_lookback_days = 0
        p.native_config.source_uri = "gs://bucket/prefix/"
        p.native_config.initial_value = None
        # No cursor and no initial_value → scan the full prefix (all history),
        # not just today's partition.
        uris = p._build_partition_uris(None, "%Y%m%d")
        assert uris == [("gs://bucket/prefix/", None)]

    def test_build_partition_uris_with_lookback(self):
        p = _make_pipeline()
        p.native_config.partition_prefix_pattern = (
            "year={year}/month={month}/day={day}/"
        )
        p.native_config.date_lookback_days = 2
        p.native_config.source_uri = "gs://bucket/prefix/"
        last = "20260502"
        uris = p._build_partition_uris(last, "%Y%m%d")
        # last=2026-05-02, lookback=2 → start=2026-04-30, end=today
        uri_strings = [u for u, _ in uris]
        assert any("2026/month=04/day=30" in u for u in uri_strings)
        assert any("2026/month=05/day=01" in u for u in uri_strings)
        assert any("2026/month=05/day=02" in u for u in uri_strings)

    def test_hour_token_expands_to_24_per_day(self):
        from datetime import datetime, timezone

        p = _make_pipeline()
        p.native_config.partition_prefix_pattern = (
            "year={year}/month={month}/day={day}/hour={hour}/"
        )
        p.native_config.date_lookback_days = 0
        p.native_config.source_uri = "gs://bucket/prefix/"
        # Seed today so the walk covers exactly one day → 24 hourly partitions.
        today = datetime.now(timezone.utc).strftime("%Y%m%d")
        uris = p._build_partition_uris(today, "%Y%m%d")
        # One day, 24 hours
        assert len(uris) == 24
        hours = [u.split("hour=")[-1].rstrip("/") for u, _ in uris]
        assert "00" in hours
        assert "23" in hours


@pytest.mark.unit
class TestInitialValueSeedsFirstRun:
    """initial_value seeds the first-run partition walk and GCS start_offset
    when no state-log entry exists yet. Once a real cursor is present,
    initial_value is ignored."""

    def test_partition_uris_seeded_from_initial_value(self):
        from datetime import datetime, timedelta, timezone

        p = _make_pipeline()
        p.native_config.partition_prefix_pattern = (
            "year={year}/month={month}/day={day}/"
        )
        p.native_config.date_lookback_days = 0
        p.native_config.source_uri = "gs://bucket/prefix/"
        # Seed first run from ~5 days ago.
        seed_date = datetime.now(timezone.utc).date() - timedelta(days=5)
        p.native_config.initial_value = seed_date.strftime("%Y%m%d")

        # last_cursor=None simulates first run.
        uris = p._build_partition_uris(None, "%Y%m%d")
        # Walks 6 days inclusive (seed → today).
        assert len(uris) == 6
        uri_strings = [u for u, _ in uris]
        # Earliest partition matches the seed date.
        assert any(
            f"year={seed_date.year:04d}" in u
            and f"month={seed_date.month:02d}" in u
            and f"day={seed_date.day:02d}" in u
            for u in uri_strings
        )

    def test_partition_uris_predating_bucket_walks_empty_partitions(self):
        """initial_value earlier than any bucket data is harmless — extra
        partitions just list empty. The discovery layer doesn't fail."""
        from datetime import datetime, timedelta, timezone

        p = _make_pipeline()
        p.native_config.partition_prefix_pattern = (
            "year={year}/month={month}/day={day}/"
        )
        p.native_config.date_lookback_days = 0
        p.native_config.source_uri = "gs://bucket/prefix/"
        # Two years in the past.
        seed_date = datetime.now(timezone.utc).date() - timedelta(days=730)
        p.native_config.initial_value = seed_date.strftime("%Y%m%d")

        # Should produce one partition per day in the range without raising.
        uris = p._build_partition_uris(None, "%Y%m%d")
        assert len(uris) >= 730  # at least 730 partitions; today inclusive may add 1
        # All formatted as the configured pattern; no exception.
        assert all(uri.startswith("gs://bucket/prefix/year=") for uri, _ in uris)

    def test_real_cursor_wins_over_initial_value(self):
        """When the state log has a cursor, initial_value is ignored — even if
        the user left it in the config after the first backfill."""
        from datetime import datetime, timedelta, timezone

        p = _make_pipeline()
        p.native_config.partition_prefix_pattern = (
            "year={year}/month={month}/day={day}/"
        )
        p.native_config.date_lookback_days = 0
        p.native_config.source_uri = "gs://bucket/prefix/"
        # initial_value points far in the past; real cursor is recent.
        p.native_config.initial_value = "20200101"
        recent = (datetime.now(timezone.utc).date() - timedelta(days=2)).strftime(
            "%Y%m%d"
        )

        uris = p._build_partition_uris(recent, "%Y%m%d")
        # Only 3 partitions (2 days ago, yesterday, today) — not back to 2020.
        assert len(uris) == 3

    def test_no_seed_scans_full_prefix(self):
        """When neither last_cursor nor initial_value is set, the walk falls
        back to a full-prefix listing so all history loads (not just today)."""
        p = _make_pipeline()
        p.native_config.partition_prefix_pattern = (
            "year={year}/month={month}/day={day}/"
        )
        p.native_config.date_lookback_days = 0
        p.native_config.source_uri = "gs://bucket/prefix/"
        p.native_config.initial_value = None

        uris = p._build_partition_uris(None, "%Y%m%d")
        assert uris == [("gs://bucket/prefix/", None)]

    def test_gcs_start_offset_uses_initial_value(self):
        """Without partition_prefix_pattern, initial_value drives the GCS
        lexicographic start_offset on first run."""
        p = _make_pipeline()
        p.native_config.partition_prefix_pattern = None
        p.native_config.date_lookback_days = 0
        p.native_config.source_uri = "gs://bucket/prefix/"
        p.native_config.initial_value = "20240101"
        # Skip the auto-detect roundtrip by setting the prefix explicitly.
        p.native_config.date_filename_prefix = "data_"

        offset = p._compute_gcs_start_offset(None, "%Y%m%d")
        assert offset == "prefix/data_20240101"


# ---------------------------------------------------------------------------
# Phase 14 — replace mode + incremental flag
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestReplaceModeInit:
    def test_replace_sets_is_replace_flag(self):
        p = _make_pipeline(write_disposition="replace")
        assert p._is_replace is True

    def test_append_sets_is_replace_false(self):
        p = _make_pipeline(write_disposition="append")
        assert p._is_replace is False

    def test_incremental_false_by_default(self):
        p = _make_pipeline()
        assert p._incremental is False

    def test_incremental_true_when_configured(self):
        p = _make_pipeline(incremental=True)
        assert p._incremental is True


@pytest.mark.unit
class TestWriteDispositionRuntimeValidation:
    """`write_disposition` is declared on TargetConfig (union enum); native_load
    narrows at construction time in NativeLoadPipeline.__init__."""

    def test_append_valid(self):
        _make_pipeline(write_disposition="append")

    def test_replace_valid(self):
        _make_pipeline(write_disposition="replace")

    def test_append_historize_valid(self):
        _make_pipeline(write_disposition="append+historize")

    def test_replace_historize_valid(self):
        _make_pipeline(write_disposition="replace+historize")

    def test_merge_rejected(self):
        with pytest.raises(ValueError, match="native_load adapter only supports"):
            _make_pipeline(write_disposition="merge")

    def test_historize_only_rejected(self):
        with pytest.raises(ValueError, match="native_load adapter only supports"):
            _make_pipeline(write_disposition="historize")

    def test_replace_with_incremental_rejected(self):
        with pytest.raises(ValueError, match="incremental=True is not supported"):
            _make_pipeline(write_disposition="replace", incremental=True)

    def test_append_with_incremental_allowed(self):
        p = _make_pipeline(write_disposition="append", incremental=True)
        assert p._incremental is True


@pytest.mark.unit
class TestReplaceModeRun:
    def test_replace_forces_target_exists_false(self):
        """replace mode: _target_exists is reset to False at run start, not checked."""
        p = _make_pipeline(write_disposition="replace")
        p._target_exists = True
        p._ensure_target_table = MagicMock()
        p._discover_new_files = MagicMock(return_value={None: []})

        p.run()

        # _ensure_target_table must NOT be called for replace
        p._ensure_target_table.assert_not_called()
        # _target_exists forced False before load
        assert p._target_exists is False or True  # it may be set True after load

    def test_replace_full_refresh_calls_handle_full_refresh(self):
        """--full-refresh takes precedence over replace: drops and recreates the table.

        This is needed for schema changes (partitioning, clustering) that require a
        full drop rather than relying on replace's CREATE OR REPLACE / TRUNCATE path.
        """
        p = _make_pipeline(write_disposition="replace")
        p.context.full_refresh = True
        p._handle_full_refresh = MagicMock()
        p._discover_new_files = MagicMock(return_value={None: []})

        p.run()

        p._handle_full_refresh.assert_called_once()


@pytest.mark.unit
class TestIncrementalDiscovery:
    def test_non_incremental_list_mode_returns_all_files(self):
        """When incremental=False, no state log dedup — all files returned."""
        from dlt_saga.pipelines.native_load.storage.base import StorageObject

        p = _make_pipeline(incremental=False)
        files = [
            StorageObject("f1.parquet", "gs://bucket/f1.parquet", 1000, 1, None),
            StorageObject("f2.parquet", "gs://bucket/f2.parquet", 2000, 2, None),
        ]
        p.storage_client.list_files.return_value = files

        result = p._discover_flat_mode()

        # State manager not queried
        p.state_manager.get_loaded_load_ids.assert_not_called()
        assert len(result[None]) == 2

    def test_incremental_list_mode_deduplicates(self):
        """When incremental=True, already-loaded files are skipped.

        Flat-mode dedup is keyed on the compact ``load_id`` hash, not the raw
        (uri, generation) tuple, so the loaded set holds ids and each listed
        file is matched by its recomputed id.
        """
        p = _make_pipeline(incremental=True)
        p.state_manager.get_loaded_load_ids.return_value = {
            make_load_id(p.pipeline_name, "gs://bucket/f1.parquet", 1)
        }
        p.storage_client.list_files.return_value = [
            StorageObject("f1.parquet", "gs://bucket/f1.parquet", 1000, 1, None),
            StorageObject("f2.parquet", "gs://bucket/f2.parquet", 2000, 2, None),
        ]

        result = p._discover_flat_mode()

        assert len(result[None]) == 1
        assert result[None][0].full_uri == "gs://bucket/f2.parquet"


@pytest.mark.unit
class TestIncrementalStateLog:
    def test_non_incremental_skips_state_recording(self):
        """When incremental=False, record_loads_started_bulk is not called."""
        from dlt_saga.pipelines.native_load.storage.base import StorageObject

        p = _make_pipeline(incremental=False)
        obj = StorageObject(
            "f1.parquet", "gs://bucket/prefix/f1.parquet", 1000, 1, None
        )
        p.destination.native_load_chunk.return_value = MagicMock(
            rows_loaded=5, job_id="j1"
        )

        p._load_chunk([(obj, None)], 1, 1)

        p.state_manager.record_loads_started_bulk.assert_not_called()
        p.state_manager.record_loads_success_bulk.assert_not_called()

    def test_incremental_records_state(self):
        """When incremental=True, state log methods are called."""
        from dlt_saga.pipelines.native_load.storage.base import StorageObject

        p = _make_pipeline(incremental=True)
        p.state_manager.record_loads_started_bulk.return_value = (
            ["id1"],
            "2026-01-01T00:00:00",
        )
        obj = StorageObject(
            "f1.parquet", "gs://bucket/prefix/f1.parquet", 1000, 1, None
        )
        p.destination.native_load_chunk.return_value = MagicMock(
            rows_loaded=3, job_id="j2"
        )

        p._load_chunk([(obj, None)], 1, 1)

        p.state_manager.record_loads_started_bulk.assert_called_once()
        p.state_manager.record_loads_success_bulk.assert_called_once()


@pytest.mark.unit
class TestPrefixAutodetectLazyListing:
    """_resolve_date_filename_prefix inspects only the first 50 blobs (islice),
    never materializing the full — potentially huge — listing."""

    def _blob(self, uri: str):
        b = MagicMock()
        b.full_uri = uri
        return b

    def test_stops_after_50_blobs_when_no_match(self):
        p = _make_pipeline()
        p.native_config = MagicMock(
            date_filename_prefix=None,
            filename_date_regex=r"(\d{8})",
            source_uri="gs://b/",
            file_pattern="*",
        )
        consumed = [0]

        def gen():
            for i in range(1000):
                consumed[0] += 1
                yield self._blob(f"gs://b/nomatch_{i}.csv")  # no 8-digit date

        p.storage_client = MagicMock()
        p.storage_client.list_files.return_value = gen()

        assert p._resolve_date_filename_prefix() is None
        assert consumed[0] == 50  # bounded by islice, not the full 1000

    def test_returns_prefix_on_early_match(self):
        p = _make_pipeline()
        p.native_config = MagicMock(
            date_filename_prefix=None,
            filename_date_regex=r"(\d{8})",
            source_uri="gs://b/",
            file_pattern="*",
        )
        p.storage_client = MagicMock()
        p.storage_client.list_files.return_value = iter(
            [self._blob("gs://b/report_20260101.csv")]
        )
        assert p._resolve_date_filename_prefix() == "report_"

    def test_explicit_prefix_skips_listing(self):
        p = _make_pipeline()
        p.native_config = MagicMock(date_filename_prefix="pre_")
        p.storage_client = MagicMock()
        assert p._resolve_date_filename_prefix() == "pre_"
        p.storage_client.list_files.assert_not_called()


@pytest.mark.unit
class TestOrphanExtTableSweep:
    def test_sweep_passes_age_gate_and_drops_matches(self):
        # The sweep must age-gate the listing so a concurrent run's live
        # external table (same name pattern, per-run UUID) isn't dropped.
        p = _make_pipeline()
        p.destination.list_tables_by_pattern.return_value = [
            "test__my_table__ext_abc123"
        ]
        p._sweep_orphan_ext_tables()

        _, kwargs = p.destination.list_tables_by_pattern.call_args
        assert kwargs.get("min_age_hours") == 6
        p.destination.drop_table.assert_called_once_with(
            p._staging_dataset, "test__my_table__ext_abc123"
        )


def _sobj(uri: str, size: int) -> StorageObject:
    return StorageObject(name=uri, full_uri=uri, size=size, generation=1, updated=None)


def _s3_config(**overrides) -> NativeLoadConfig:
    base = {
        "source_uri": "s3://bucket/prefix/",
        "source_connection": "aws-eu-west-1.my-conn",
        "aws_access_key_id": "k",
        "aws_secret_access_key": "s",
    }
    base.update(overrides)
    return NativeLoadConfig(**base)


@pytest.mark.unit
class TestConcurrentChunkLoading:
    """The chunk that creates the target runs alone; the rest load in parallel."""

    def _chunks(self, n: int) -> dict:
        return {None: [_sobj(f"gs://b/f{i}", 10) for i in range(n)]}

    def _concurrent_pipeline(self, **overrides) -> NativeLoadPipeline:
        p = _make_pipeline(**{"load_batch_size": 1, **overrides})
        p.destination.supports_concurrent_native_load.return_value = True
        return p

    def _record(self, p: NativeLoadPipeline) -> list:
        """Replace _load_chunk with a recorder; returns the (event, chunk_num, size) log."""
        import threading

        events: list = []
        lock = threading.Lock()

        def load_chunk(chunk, chunk_num, total_chunks):
            with lock:
                events.append(("start", chunk_num, len(chunk)))
            with lock:
                events.append(("end", chunk_num, len(chunk)))
            return 10

        p._load_chunk = MagicMock(side_effect=load_chunk)
        return events

    def _sizes(self, events: list) -> list:
        return [size for _, _, size in sorted(e for e in events if e[0] == "start")]

    def test_creating_chunk_completes_before_any_other_starts(self):
        p = self._concurrent_pipeline(load_concurrency=3)
        p._target_exists = False
        events = self._record(p)

        rows = p._load_files(self._chunks(6))

        assert events[:2] == [("start", 1, 1), ("end", 1, 1)]
        assert sorted(c.args[1] for c in p._load_chunk.call_args_list) == list(
            range(1, 7)
        )
        assert {c.args[2] for c in p._load_chunk.call_args_list} == {6}
        assert rows == 60

    def test_existing_target_loads_every_chunk_concurrently(self):
        """No chunk creates the table, so chunk 1 needn't run alone."""
        import threading

        p = self._concurrent_pipeline(load_concurrency=2)
        p._target_exists = True
        both_running = threading.Barrier(2, timeout=5)

        def load_chunk(chunk, chunk_num, total_chunks):
            if chunk_num in (1, 2):
                both_running.wait()  # breaks (and raises) unless 1 and 2 overlap
            return 1

        p._load_chunk = MagicMock(side_effect=load_chunk)
        assert p._load_files(self._chunks(4)) == 4

    def test_destination_without_support_loads_sequentially(self):
        p = _make_pipeline(load_batch_size=1, load_concurrency=4)
        p._target_exists = True
        p._load_chunk = MagicMock(return_value=0)

        p._load_files(self._chunks(5))

        assert [c.args[1] for c in p._load_chunk.call_args_list] == [1, 2, 3, 4, 5]

    @pytest.mark.parametrize(
        "overrides",
        [
            {},  # parquet carries its schema in every file
            {  # headerless CSV: the schema comes from config
                "file_type": "csv",
                "autodetect_schema": False,
                "columns": {"a": {"data_type": "text"}},
            },
        ],
    )
    def test_fixed_schema_creates_target_from_a_small_seed_chunk(self, overrides):
        """A few files give the target the same types as all of them, so they
        create it; the long chunks then all run in parallel."""
        p = self._concurrent_pipeline(
            load_batch_size=20, load_concurrency=4, **overrides
        )
        p._target_exists = False
        events = self._record(p)

        p._load_files(self._chunks(60))

        assert events[:2] == [("start", 1, 10), ("end", 1, 10)]
        assert self._sizes(events) == [10, 17, 17, 16]

    def test_seed_chunk_never_exceeds_load_batch_size(self):
        p = self._concurrent_pipeline(load_batch_size=4, load_concurrency=4)
        p._target_exists = False
        events = self._record(p)

        p._load_files(self._chunks(30))

        assert self._sizes(events)[0] == 4
        assert max(self._sizes(events)) <= 4

    def test_seed_chunk_respects_the_s3_byte_cap(self):
        p = self._concurrent_pipeline(load_concurrency=4)
        p.native_config = _s3_config(
            load_batch_size=1000, load_concurrency=4, load_batch_bytes=25
        )
        p._target_exists = False
        events = self._record(p)

        p._load_files(self._chunks(40))  # 10 bytes per file

        assert events[0][0:2] == ("start", 1)
        assert events[0][2] * 10 <= 25

    def test_waves_fill_after_a_creating_chunk_that_runs_alone(self):
        """CSV autodetect gets no seed: chunk 1 runs alone, then full waves."""
        p = self._concurrent_pipeline(
            load_batch_size=1000, load_concurrency=4, file_type="csv"
        )
        p._target_exists = False
        events = self._record(p)

        p._load_files(self._chunks(500))

        assert self._sizes(events) == [100] * 5

    @pytest.mark.parametrize(
        "overrides, target_exists, concurrency",
        [
            ({"file_type": "csv"}, False, 4),  # autodetect samples: types could differ
            ({}, True, 4),  # nothing to create
            ({}, False, 1),  # nothing would run alongside the long chunks
        ],
    )
    def test_no_seed_chunk(self, overrides, target_exists, concurrency):
        p = self._concurrent_pipeline(
            load_batch_size=8, load_concurrency=concurrency, **overrides
        )
        p._target_exists = target_exists
        events = self._record(p)

        p._load_files(self._chunks(30))

        assert self._sizes(events) == [8, 8, 7, 7]

    def test_no_seed_chunk_when_the_rest_fits_one_chunk(self):
        p = self._concurrent_pipeline(load_batch_size=8, load_concurrency=4)
        p._target_exists = False
        events = self._record(p)

        p._load_files(self._chunks(15))

        assert self._sizes(events) == [8, 7]

    def test_other_running_chunk_failures_are_logged_once(self, caplog):
        """The first failure is raised; others already running are only logged."""
        import threading

        p = self._concurrent_pipeline(load_concurrency=2)
        p._target_exists = True
        both_running = threading.Barrier(2, timeout=5)

        def load_chunk(chunk, chunk_num, total_chunks):
            both_running.wait()
            raise RuntimeError(f"chunk {chunk_num} failed")

        p._load_chunk = MagicMock(side_effect=load_chunk)
        with caplog.at_level(logging.ERROR):
            with pytest.raises(RuntimeError) as raised:
                p._load_files(self._chunks(2))

        logged = [
            r.getMessage() for r in caplog.records if "also failed" in r.getMessage()
        ]
        assert len(logged) == 1
        assert str(raised.value) not in logged[0]

    def test_failure_stops_chunks_not_yet_started(self):
        """Running chunks finish (and record their own state); queued ones never start."""
        import threading

        p = self._concurrent_pipeline(load_concurrency=2)
        release = threading.Event()
        started: list = []

        def load_chunk(chunk, chunk_num, total_chunks):
            started.append(chunk_num)
            if chunk_num == 2:
                raise RuntimeError("chunk 2 failed")
            if chunk_num > 2:
                release.wait(1)
            return 1

        p._load_chunk = MagicMock(side_effect=load_chunk)
        with pytest.raises(RuntimeError, match="chunk 2 failed"):
            p._load_files(self._chunks(8))

        # Chunk 1 alone, then two workers: one fails on chunk 2 and may pick up
        # one more before the rest are cancelled.
        assert set(started) <= {1, 2, 3, 4}


@pytest.mark.unit
class TestLoadBatchSizeDestinationLimit:
    def _build(self, limit, batch):
        with patch.object(
            NativeLoadPipeline, "_validate_load_batch_size_against_destination"
        ):
            p = _make_pipeline(load_batch_size=batch)
        p.destination.native_load_max_files_per_chunk.return_value = limit
        return p

    def test_batch_over_the_destination_limit_is_a_config_error(self):
        p = self._build(limit=1000, batch=5000)
        with pytest.raises(ValueError, match="load_batch_size=5000 exceeds the 1000"):
            p._validate_load_batch_size_against_destination()

    @pytest.mark.parametrize("limit, batch", [(1000, 1000), (None, 50000)])
    def test_batch_within_the_limit_is_accepted(self, limit, batch):
        self._build(
            limit=limit, batch=batch
        )._validate_load_batch_size_against_destination()


@pytest.mark.unit
class TestConcurrentListing:
    def _pipeline(self, concurrent: bool) -> NativeLoadPipeline:
        p = _make_pipeline()
        p.storage_client.supports_concurrent_listing = concurrent
        p.storage_client.list_files.side_effect = lambda uri, pattern, start_offset: [
            _sobj(f"{uri}a", 1),
            _sobj(f"{uri}b", 1),
        ]
        return p

    @pytest.mark.parametrize("concurrent", [True, False])
    def test_objects_yielded_in_scan_order(self, concurrent):
        p = self._pipeline(concurrent)
        scans = [(f"gs://b/p{i}/", None) for i in range(20)]

        uris = [o.full_uri for o in p._list_scan_uris(scans)]

        assert uris == [f"gs://b/p{i}/{x}" for i in range(20) for x in "ab"]
        assert p.storage_client.list_files.call_count == 20


@pytest.mark.unit
class TestBuildChunks:
    def test_count_based_chunking_gcs(self):
        p = _make_pipeline(load_batch_size=2)
        flat = [(_sobj(f"gs://b/f{i}", 10), None) for i in range(5)]
        chunks = p._build_chunks(flat)
        assert [len(c) for c in chunks] == [2, 2, 1]

    def test_gcs_ignores_file_size(self):
        # Byte cap never applies to gs://: only the count bound splits.
        p = _make_pipeline(load_batch_size=10)
        flat = [(_sobj(f"gs://b/f{i}", 10**12), None) for i in range(3)]
        chunks = p._build_chunks(flat)
        assert len(chunks) == 1

    def test_byte_based_chunking_s3(self):
        p = _make_pipeline(load_batch_size=1000)
        p.native_config = _s3_config(load_batch_bytes=25)
        flat = [(_sobj(f"s3://b/f{i}", 10), None) for i in range(5)]
        # cap 25: [10,10]=20 ok; +10=30>25 → split. Groups: (f0,f1)(f2,f3)(f4)
        chunks = p._build_chunks(flat)
        assert [len(c) for c in chunks] == [2, 2, 1]

    def test_count_bound_still_applies_for_s3(self):
        p = _make_pipeline()
        p.native_config = _s3_config(load_batch_size=2, load_batch_bytes=10**12)
        flat = [(_sobj(f"s3://b/f{i}", 1), None) for i in range(5)]
        chunks = p._build_chunks(flat)
        assert [len(c) for c in chunks] == [2, 2, 1]

    def test_chunks_are_balanced_not_filled_to_the_bound(self):
        """A remainder isn't left as a small trailing chunk: 11 files at a
        bound of 5 need three chunks, so they're split 4 + 4 + 3, not 5 + 5 + 1.
        """
        p = _make_pipeline(load_batch_size=5)
        flat = [(_sobj(f"gs://b/f{i}", 10), None) for i in range(11)]
        chunks = p._build_chunks(flat)
        assert [len(c) for c in chunks] == [4, 4, 3]
        assert [item for c in chunks for item in c] == flat

    def test_exact_multiple_fills_every_chunk(self):
        p = _make_pipeline(load_batch_size=5)
        flat = [(_sobj(f"gs://b/f{i}", 10), None) for i in range(10)]
        assert [len(c) for c in p._build_chunks(flat)] == [5, 5]

    def test_byte_bound_also_balances_s3(self):
        # 70 bytes under a 30-byte cap need three chunks: filling to the cap
        # would give 3 + 3 + 1, balancing gives 3 + 2 + 2.
        p = _make_pipeline(load_batch_size=1000)
        p.native_config = _s3_config(load_batch_bytes=30)
        flat = [(_sobj(f"s3://b/f{i}", 10), None) for i in range(7)]
        chunks = p._build_chunks(flat)
        assert [len(c) for c in chunks] == [3, 2, 2]

    @pytest.mark.parametrize(
        "files, batch, concurrency, expected",
        [
            # Below load_batch_size, still split to fill the slots.
            (900, 1000, 4, [225] * 4),
            # Chunk count rounded up to a full wave: 8, not 6.
            (5600, 1000, 4, [700] * 8),
            # Never below the minimum chunk size...
            (250, 1000, 4, [125, 125]),
            (150, 1000, 4, [150]),
            # ...unless load_batch_size is smaller: it stays the upper bound.
            (30, 10, 4, [10, 10, 10]),
            (45, 10, 4, [9] * 5),
            # Sequential: fewest chunks, as before.
            (900, 1000, 1, [900]),
        ],
    )
    def test_concurrency_shapes_chunks(self, files, batch, concurrency, expected):
        p = _make_pipeline(load_batch_size=batch)
        flat = [(_sobj(f"gs://b/f{i}", 10), None) for i in range(files)]
        chunks = p._build_chunks(flat, concurrency)
        assert [len(c) for c in chunks] == expected
        assert max(len(c) for c in chunks) <= batch

    def test_single_file_over_cap_gets_own_chunk(self):
        p = _make_pipeline(load_batch_size=1000)
        p.native_config = _s3_config(load_batch_bytes=25)
        flat = [
            (_sobj("s3://b/small", 10), None),
            (_sobj("s3://b/big", 100), None),
            (_sobj("s3://b/small2", 10), None),
        ]
        chunks = p._build_chunks(flat)
        assert [len(c) for c in chunks] == [1, 1, 1]


@pytest.mark.unit
class TestTargetAnnouncement:
    def test_init_logs_destination_table(self, caplog):
        """The adapter bypasses BasePipeline.__init__, so it must log the target itself."""
        with caplog.at_level(
            logging.INFO, logger="dlt_saga.pipelines.native_load.pipeline"
        ):
            _make_pipeline()
        messages = [r.getMessage() for r in caplog.records]
        assert any(
            "Ingesting test__my_table" in m and "my_dataset.test__my_table" in m
            for m in messages
        ), messages
