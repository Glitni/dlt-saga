"""Unit tests for the schema contract config key and its failure handling."""

from unittest.mock import MagicMock

import pytest
from dlt.common.schema.exceptions import DataValidationError

from dlt_saga.pipeline_config.base_config import PipelineConfig
from dlt_saga.pipelines.load_abort import LoadAbandonedError
from dlt_saga.pipelines.schema_contract import (
    SchemaContractError,
    contract_modes,
    prepare_run,
    raise_on_violation,
    restricts_schema,
    unenforced_warning,
    validate_schema_contract,
)
from dlt_saga.pipelines.target.config import TargetConfig
from dlt_saga.pipelines.target.writer import TargetWriter
from dlt_saga.validate import validate_pipeline_config


def _violation(entity="columns", column="extra"):
    return DataValidationError(
        "schema",
        "orders",
        column,
        entity,
        "freeze",
        None,
        {"tables": "evolve", "columns": "freeze", "data_type": "freeze"},
        {"secret_value": 1},
        f"Can't add table column `{column}` to table `orders`.",
    )


def _wrapped(violation):
    """The violation as dlt raises it: beneath the step failure."""
    try:
        try:
            raise violation
        except DataValidationError as inner:
            raise RuntimeError("step failed") from inner
    except RuntimeError as outer:
        return outer


@pytest.mark.unit
class TestValidateSchemaContract:
    @pytest.mark.parametrize(
        "value",
        [
            None,
            "freeze",
            "evolve",
            "discard_row",
            "discard_value",
            {"columns": "freeze"},
            {"tables": "evolve", "columns": "discard_value", "data_type": "freeze"},
        ],
    )
    def test_accepts(self, value):
        validate_schema_contract(value)

    @pytest.mark.parametrize(
        "value, match",
        [
            ("frozen", "must be one of"),
            ({"column": "freeze"}, "unknown key"),
            ({"columns": "strict"}, "schema_contract.columns"),
            ({"columns": True}, "schema_contract.columns"),
            (["freeze"], "must be a mode or a mapping"),
            (True, "must be a mode or a mapping"),
        ],
    )
    def test_rejects(self, value, match):
        with pytest.raises(ValueError, match=match):
            validate_schema_contract(value)

    def test_target_config_validates_it(self):
        with pytest.raises(ValueError, match="schema_contract"):
            TargetConfig(schema_contract="frozen")


@pytest.mark.unit
class TestContractModes:
    def test_unset_evolves_everything(self):
        assert set(contract_modes(None).values()) == {"evolve"}
        assert not restricts_schema(None)

    def test_a_single_mode_covers_every_entity(self):
        assert set(contract_modes("freeze").values()) == {"freeze"}

    def test_an_entity_left_out_evolves(self):
        assert contract_modes({"data_type": "freeze"}) == {
            "tables": "evolve",
            "columns": "evolve",
            "data_type": "freeze",
        }

    def test_all_evolve_does_not_restrict(self):
        assert not restricts_schema("evolve")
        assert not restricts_schema({"columns": "evolve"})
        assert restricts_schema({"columns": "discard_value"})


@pytest.mark.unit
class TestUnenforcedWarning:
    def test_names_the_reason_for_a_restricting_contract(self):
        assert "because reasons" in unenforced_warning("freeze", "because reasons")

    @pytest.mark.parametrize("value", [None, "evolve", {"columns": "evolve"}])
    def test_none_while_everything_evolves(self, value):
        assert unenforced_warning(value, "because reasons") is None


@pytest.mark.unit
class TestTargetWriter:
    def test_contract_is_applied_as_a_resource_hint(self):
        data = MagicMock()
        contract = {"columns": "freeze"}

        TargetWriter(TargetConfig(schema_contract=contract)).apply_hints(data)

        data.apply_hints.assert_any_call(schema_contract=contract)


@pytest.mark.unit
class TestRaiseOnViolation:
    def test_other_failures_pass_through(self):
        pipeline = MagicMock()

        raise_on_violation(pipeline, RuntimeError("load failed"))

        pipeline.abort_packages.assert_not_called()

    def test_violation_discards_the_pending_package(self):
        pipeline = MagicMock(has_pending_data=True)

        with pytest.raises(SchemaContractError) as exc:
            raise_on_violation(pipeline, _wrapped(_violation()))

        pipeline.abort_packages.assert_called_once()
        assert "extra" in str(exc.value)
        assert "could not be deleted" not in str(exc.value)

    def test_nothing_to_discard_when_refused_during_extract(self):
        pipeline = MagicMock(has_pending_data=False)

        with pytest.raises(SchemaContractError):
            raise_on_violation(pipeline, _wrapped(_violation()))

        pipeline.abort_packages.assert_not_called()

    def test_failed_discard_is_named_in_the_error(self):
        pipeline = MagicMock(has_pending_data=True)
        pipeline.abort_packages.side_effect = OSError("permission denied")

        with pytest.raises(SchemaContractError, match="could not be deleted"):
            raise_on_violation(pipeline, _wrapped(_violation()))

    def test_message_leaves_out_the_data_item(self):
        with pytest.raises(SchemaContractError) as exc:
            raise_on_violation(MagicMock(), _wrapped(_violation()))

        assert "secret_value" not in str(exc.value)

    @pytest.mark.parametrize(
        "entity, remedy",
        [
            ("columns", "declare it under `columns:`"),
            ("data_type", "`data_type: evolve` under `schema_contract`"),
            ("tables", "`tables: evolve` under `schema_contract`"),
        ],
    )
    def test_message_says_how_to_accept_the_change(self, entity, remedy):
        with pytest.raises(SchemaContractError, match=remedy):
            raise_on_violation(MagicMock(), _wrapped(_violation(entity)))

    def test_is_an_abandoned_load(self):
        assert issubclass(SchemaContractError, LoadAbandonedError)


@pytest.mark.unit
class TestPrepareRun:
    def _resource(self, contract, columns=None):
        resource = MagicMock(schema_contract=contract)
        resource.compute_table_schema.return_value = {
            "name": "orders",
            "columns": columns or {},
        }
        return resource

    @pytest.mark.parametrize("contract", [None, "evolve", {"data_type": "freeze"}])
    def test_leaves_the_pipeline_alone_while_tables_and_columns_evolve(self, contract):
        pipeline = MagicMock()

        prepare_run(pipeline, self._resource(contract))

        pipeline.sync_destination.assert_not_called()

    def test_first_load_may_create_the_table(self):
        pipeline = MagicMock(default_schema_name=None)
        resource = self._resource("freeze")

        prepare_run(pipeline, resource)

        resource.apply_hints.assert_called_once_with(
            schema_contract={
                "tables": "evolve",
                "columns": "freeze",
                "data_type": "freeze",
            }
        )

    def test_contract_is_kept_once_the_table_exists(self):
        pipeline = MagicMock()
        pipeline.default_schema.is_new_table.return_value = False
        resource = self._resource("freeze")

        schema = prepare_run(pipeline, resource)

        resource.apply_hints.assert_not_called()
        assert schema is None

    def test_schema_is_restored_once_per_pipeline(self):
        pipeline = MagicMock(dev_mode=False)
        pipeline.default_schema.is_new_table.return_value = False

        prepare_run(pipeline, self._resource("freeze"))
        prepare_run(pipeline, self._resource("freeze"))

        pipeline.sync_destination.assert_called_once()


def _pipeline_config(config_dict, adapter=None, pipeline_group="api"):
    return PipelineConfig(
        pipeline_group=pipeline_group,
        pipeline_name=f"{pipeline_group}__test",
        table_name=f"{pipeline_group}__test",
        identifier=f"configs/{pipeline_group}/test.yml",
        config_dict={"base_table_name": "test", **config_dict},
        enabled=True,
        tags=[],
        adapter=adapter,
    )


@pytest.mark.unit
class TestValidate:
    def _findings(self, config):
        result = validate_pipeline_config(config)
        contract = [e for e in result.errors if "schema_contract" in e]
        warnings = [w for w in result.warnings if "schema_contract" in w]
        return contract, warnings

    def test_invalid_value_is_an_error(self):
        errors, _ = self._findings(
            _pipeline_config({"write_disposition": "append", "schema_contract": "nope"})
        )
        assert errors

    def test_discard_modes_warn(self):
        errors, warnings = self._findings(
            _pipeline_config(
                {
                    "write_disposition": "append",
                    "schema_contract": {
                        "columns": "discard_value",
                        "data_type": "freeze",
                    },
                }
            )
        )
        assert not errors
        assert len(warnings) == 1
        assert "schema_contract.columns" in warnings[0]

    def test_freeze_does_not_warn(self):
        errors, warnings = self._findings(
            _pipeline_config(
                {"write_disposition": "append", "schema_contract": "freeze"}
            )
        )
        assert not errors
        assert not warnings

    _HISTORIZE_ONLY = {
        "write_disposition": "historize",
        "primary_key": ["id"],
        "source_schema": "raw",
        "source_table": "orders",
    }
    _NATIVE_LOAD = {
        "write_disposition": "append",
        "source_uri": "gs://bucket/path/",
        "file_type": "parquet",
    }

    def _native_load(self, config_dict):
        return _pipeline_config(
            {**self._NATIVE_LOAD, **config_dict},
            adapter="dlt_saga.native_load",
            pipeline_group="native_load",
        )

    def _own_file(self, tmp_path, text):
        path = tmp_path / "test.yml"
        path.write_text(text, encoding="utf-8")
        return str(path)

    def test_historize_only_warns_about_a_contract_in_its_own_file(self, tmp_path):
        path = self._own_file(tmp_path, "schema_contract: discard_row\n")

        errors, warnings = self._findings(
            _pipeline_config(
                {
                    **self._HISTORIZE_ONLY,
                    "schema_contract": "discard_row",
                    "config_path": path,
                }
            )
        )

        assert not errors
        assert len(warnings) == 1 and "historize-only" in warnings[0]

    def test_native_load_warns_about_a_contract_in_its_own_file(self, tmp_path):
        path = self._own_file(tmp_path, "schema_contract: {columns: freeze}\n")

        errors, warnings = self._findings(
            self._native_load(
                {"schema_contract": {"columns": "freeze"}, "config_path": path}
            )
        )

        assert not errors
        assert len(warnings) == 1 and "native_load" in warnings[0]

    def test_an_inherited_contract_is_ignored_silently(self, tmp_path):
        path = self._own_file(tmp_path, "file_type: parquet\n")

        for config in (
            self._native_load({"schema_contract": "freeze", "config_path": path}),
            _pipeline_config(
                {
                    **self._HISTORIZE_ONLY,
                    "schema_contract": "freeze",
                    "config_path": path,
                }
            ),
        ):
            errors, warnings = self._findings(config)
            assert not errors and not warnings

    def test_evolve_in_its_own_file_does_not_warn(self, tmp_path):
        path = self._own_file(tmp_path, "schema_contract: evolve\n")

        errors, warnings = self._findings(
            self._native_load({"schema_contract": "evolve", "config_path": path})
        )

        assert not errors and not warnings
