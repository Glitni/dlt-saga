"""Unit tests for the cross-pipeline rules of ``historize.deletion_keys``."""

from types import SimpleNamespace

import pytest

from dlt_saga.utility.deletion_keys import (
    deletion_key_pipelines,
    deletion_key_problems,
    key_pipeline_problems,
    merge_key_pipeline_units,
)
from dlt_saga.utility.orchestration.execution_plan import _group_into_task_units

pytestmark = pytest.mark.unit


def _config(name, *, keys=None, disposition="append", task_group=None, **extra):
    config_dict = dict(extra)
    if keys is not None:
        config_dict["historize"] = {
            "deletion_keys": [{"pipeline": key} for key in keys]
        }
    if task_group is not None:
        config_dict["task_group"] = task_group
    base = disposition.replace("+historize", "")
    return SimpleNamespace(
        pipeline_name=name,
        config_dict=config_dict,
        raw_write_disposition=disposition,
        dlt_write_disposition=base,
        ingest_enabled=base in ("append", "replace", "merge"),
    )


class _FakeSource:
    def __init__(self, configs):
        self._configs = configs

    def discover(self):
        return {"group": self._configs}, {}


class TestDeletionKeyPipelines:
    def test_none_without_the_key(self):
        assert deletion_key_pipelines(_config("orders")) == []

    def test_names_in_config_order(self):
        config = _config("orders", keys=["keys_recent", "keys_all"])
        assert deletion_key_pipelines(config) == ["keys_recent", "keys_all"]

    @pytest.mark.parametrize(
        "historize",
        [None, "x", {"deletion_keys": "keys"}, {"deletion_keys": ["keys", {}]}],
    )
    def test_malformed_block_names_nothing(self, historize):
        config = SimpleNamespace(
            pipeline_name="orders", config_dict={"historize": historize}
        )
        assert deletion_key_pipelines(config) == []


class TestKeyPipelineProblems:
    @pytest.mark.parametrize("disposition", ["append", "replace", "append+historize"])
    def test_sweep_dispositions_accepted(self, disposition):
        assert key_pipeline_problems(_config("keys", disposition=disposition)) == []

    @pytest.mark.parametrize("disposition", ["merge", "historize"])
    def test_other_dispositions_rejected(self, disposition):
        problems = key_pipeline_problems(_config("keys", disposition=disposition))
        assert len(problems) == 1
        assert "append or replace" in problems[0]

    def test_load_batch_days_rejected(self):
        problems = key_pipeline_problems(_config("keys", load_batch_days=30))
        assert len(problems) == 1
        assert "load_batch_days" in problems[0]


class TestDeletionKeyProblems:
    def test_clean_reference(self):
        orders, keys = _config("orders", keys=["keys"]), _config("keys")
        assert deletion_key_problems([orders], _FakeSource([orders, keys])) == {}

    def test_key_pipeline_outside_the_selection_is_found(self):
        orders = _config("orders", keys=["keys"])
        keys = _config("keys", disposition="merge")
        problems = deletion_key_problems([orders], _FakeSource([orders, keys]))
        assert list(problems) == ["orders"]

    def test_unknown_pipeline(self):
        orders = _config("orders", keys=["nope"])
        problems = deletion_key_problems([orders], _FakeSource([orders]))
        assert "not an enabled pipeline" in problems["orders"][0]

    def test_self_reference(self):
        orders = _config("orders", keys=["orders"])
        problems = deletion_key_problems([orders], _FakeSource([orders]))
        assert "the pipeline itself" in problems["orders"][0]


class TestTaskUnits:
    def _names(self, units):
        return [[config.pipeline_name for config in unit] for unit in units]

    def test_key_pipeline_joins_the_unit(self):
        configs = [_config("keys"), _config("other"), _config("orders", keys=["keys"])]
        assert self._names(_group_into_task_units(configs)) == [
            ["other"],
            ["orders", "keys"],
        ]

    def test_key_pipeline_joins_a_task_group(self):
        configs = [
            _config("orders", keys=["keys"], task_group="erp"),
            _config("customers", task_group="erp"),
            _config("keys"),
        ]
        assert self._names(_group_into_task_units(configs)) == [
            ["orders", "customers", "keys"]
        ]

    def test_two_task_groups_become_one_unit(self):
        configs = [
            _config("orders", keys=["keys"], task_group="erp"),
            _config("keys", task_group="sweeps"),
            _config("more_keys", task_group="sweeps"),
        ]
        assert self._names(_group_into_task_units(configs)) == [
            ["orders", "keys", "more_keys"]
        ]

    def test_key_pipeline_outside_the_plan_is_not_pulled_in(self):
        configs = [_config("orders", keys=["keys"]), _config("other")]
        assert self._names(_group_into_task_units(configs)) == [["orders"], ["other"]]

    def test_units_without_deletion_keys_unchanged(self):
        units = [[_config("a")], [_config("b"), _config("c")]]
        assert self._names(merge_key_pipeline_units(units)) == [["a"], ["b", "c"]]
