"""Unit tests for resolving the config class a pipeline builds."""

import sys
import types
from dataclasses import dataclass

import pytest

from dlt_saga.pipeline_config.base_config import PipelineConfig
from dlt_saga.pipelines.api.base import BaseApiPipeline
from dlt_saga.pipelines.api.config import ApiConfig
from dlt_saga.pipelines.api.date_window.config import DateWindowApiConfig
from dlt_saga.pipelines.api.date_window.pipeline import DateWindowApiPipeline
from dlt_saga.pipelines.base_config import BaseConfig
from dlt_saga.pipelines.base_pipeline import BasePipeline
from dlt_saga.pipelines.config_class import (
    config_declaration,
    resolve_config_class,
    undeclared_config_class,
)
from dlt_saga.validate import validate_pipeline_config


@dataclass
class _ExtendedApiConfig(ApiConfig):
    region: str = ""

    def __post_init__(self):
        super().__post_init__()
        if not self.region:
            raise ValueError("region is required")


_API_KEYS = {"base_url": "https://api.example.com", "endpoint": "/items"}


def _build_api_config(pipeline_cls, config_dict):
    """Build a pipeline's api_config without running BasePipeline.__init__."""
    pipeline = pipeline_cls.__new__(pipeline_cls)
    return pipeline._create_api_config(config_dict)


@pytest.fixture
def adapter_package():
    """Register a throwaway adapter package with a config.py and a pipeline.py."""
    created = []

    def _make(name, config_classes, pipeline_cls):
        package = types.ModuleType(name)
        package.__path__ = []
        config_module = types.ModuleType(f"{name}.config")
        pipeline_module = types.ModuleType(f"{name}.pipeline")
        for cls in config_classes:
            cls.__module__ = config_module.__name__
            setattr(config_module, cls.__name__, cls)
        pipeline_cls.__module__ = pipeline_module.__name__
        setattr(pipeline_module, pipeline_cls.__name__, pipeline_cls)
        for module in (package, config_module, pipeline_module):
            sys.modules[module.__name__] = module
            created.append(module.__name__)
        return pipeline_cls

    yield _make
    for module_name in created:
        sys.modules.pop(module_name, None)


@pytest.mark.unit
class TestFromDict:
    def test_ignores_keys_the_config_does_not_declare(self):
        config = ApiConfig.from_dict({**_API_KEYS, "schema_name": "dlt_api"})

        assert config.endpoint == "/items"
        assert not hasattr(config, "schema_name")

    def test_builds_the_class_it_is_called_on(self):
        config = _ExtendedApiConfig.from_dict({**_API_KEYS, "region": "eu"})

        assert type(config) is _ExtendedApiConfig
        assert config.region == "eu"


@pytest.mark.unit
class TestApiConfigClass:
    def test_base_builds_api_config(self):
        assert type(_build_api_config(BaseApiPipeline, _API_KEYS)) is ApiConfig

    def test_date_window_builds_its_own_config(self):
        config = _build_api_config(
            DateWindowApiPipeline, {**_API_KEYS, "incremental_column": "created_at"}
        )

        assert type(config) is DateWindowApiConfig

    def test_subclass_declares_its_config(self):
        class Declared(BaseApiPipeline):
            config_class = _ExtendedApiConfig

        config = _build_api_config(Declared, {**_API_KEYS, "region": "eu"})

        assert type(config) is _ExtendedApiConfig

    def test_declared_config_validation_runs(self):
        class Declared(BaseApiPipeline):
            config_class = _ExtendedApiConfig

        with pytest.raises(ValueError, match="region is required"):
            _build_api_config(Declared, _API_KEYS)


@pytest.mark.unit
class TestConfigDeclaration:
    def test_none_without_a_declaration(self):
        class Plain(BasePipeline):
            pass

        assert config_declaration(Plain) is None

    def test_inherited_declaration_names_its_class(self):
        class Child(DateWindowApiPipeline):
            pass

        declaration = config_declaration(Child)

        assert declaration.config_class is DateWindowApiConfig
        assert declaration.declared_by is DateWindowApiPipeline
        assert not declaration.builds_own

    def test_own_builder_below_the_declaration_is_flagged(self):
        class Child(BaseApiPipeline):
            def _create_api_config(self, config_dict):
                return _ExtendedApiConfig.from_dict(config_dict)

        assert config_declaration(Child).builds_own

    def test_builder_on_the_declaring_class_is_not_flagged(self):
        class Child(BaseApiPipeline):
            config_class = _ExtendedApiConfig

            def __init__(self, config, log_prefix=None):
                super().__init__(config, log_prefix)

        assert not config_declaration(Child).builds_own


@pytest.mark.unit
class TestResolveConfigClass:
    def test_undeclared_pipeline_uses_the_discovered_class(self):
        class Plain(BasePipeline):
            pass

        assert resolve_config_class(Plain, _ExtendedApiConfig) is _ExtendedApiConfig
        assert resolve_config_class(Plain, None) is None

    def test_declaration_wins_over_the_discovered_class(self):
        class Child(BaseApiPipeline):
            pass

        assert resolve_config_class(Child, _ExtendedApiConfig) is ApiConfig

    def test_declaration_is_used_when_nothing_is_discovered(self):
        class Child(DateWindowApiPipeline):
            pass

        assert resolve_config_class(Child, None) is DateWindowApiConfig

    def test_own_builder_keeps_the_discovered_subclass(self):
        class Child(BaseApiPipeline):
            def _create_api_config(self, config_dict):
                return _ExtendedApiConfig.from_dict(config_dict)

        assert resolve_config_class(Child, _ExtendedApiConfig) is _ExtendedApiConfig

    def test_own_builder_keeps_whatever_was_discovered(self):
        class Child(BaseApiPipeline):
            def _create_api_config(self, config_dict):
                return ApiConfig.from_dict(config_dict)

        assert resolve_config_class(Child, BaseConfig) is BaseConfig
        assert resolve_config_class(Child, None) is None


@pytest.mark.unit
class TestUndeclaredConfigClass:
    def test_reports_a_config_subclass_the_pipeline_never_builds(self, adapter_package):
        @dataclass
        class ForgottenConfig(ApiConfig):
            region: str = ""

        class ForgottenPipeline(BaseApiPipeline):
            pass

        pipeline_cls = adapter_package(
            "saga_test_forgotten", [ForgottenConfig], ForgottenPipeline
        )

        assert undeclared_config_class(pipeline_cls, ForgottenConfig) is ForgottenConfig

    def test_reports_a_config_found_in_a_parent_package(self, adapter_package):
        @dataclass
        class SharedConfig(ApiConfig):
            region: str = ""

        class NestedPipeline(BaseApiPipeline):
            pass

        adapter_package("saga_test_shared", [SharedConfig], NestedPipeline)
        NestedPipeline.__module__ = "saga_test_shared.nested.pipeline"

        assert undeclared_config_class(NestedPipeline, SharedConfig) is SharedConfig

    def test_declared_pipeline_is_not_reported(self, adapter_package):
        @dataclass
        class DeclaredConfig(ApiConfig):
            region: str = ""

        class DeclaredPipeline(BaseApiPipeline):
            config_class = DeclaredConfig

        pipeline_cls = adapter_package(
            "saga_test_declared", [DeclaredConfig], DeclaredPipeline
        )

        assert undeclared_config_class(pipeline_cls, DeclaredConfig) is None

    def test_declaring_the_inherited_class_in_the_package_is_a_decision(
        self, adapter_package
    ):
        @dataclass
        class UnusedConfig(ApiConfig):
            region: str = ""

        class SharedBase(BaseApiPipeline):
            config_class = ApiConfig

        class LeafPipeline(SharedBase):
            pass

        adapter_package("saga_test_decided", [UnusedConfig], LeafPipeline)
        SharedBase.__module__ = "saga_test_decided.shared_base"
        LeafPipeline.__module__ = "saga_test_decided.leaf.pipeline"

        assert undeclared_config_class(LeafPipeline, UnusedConfig) is None

    def test_pipeline_building_its_own_config_is_not_reported(self, adapter_package):
        @dataclass
        class OwnConfig(ApiConfig):
            region: str = ""

        class OwnPipeline(BaseApiPipeline):
            def _create_api_config(self, config_dict):
                return OwnConfig.from_dict(config_dict)

        pipeline_cls = adapter_package("saga_test_own", [OwnConfig], OwnPipeline)

        assert undeclared_config_class(pipeline_cls, OwnConfig) is None

    def test_nothing_discovered_is_not_reported(self):
        class Child(BaseApiPipeline):
            pass

        assert undeclared_config_class(Child, None) is None

    def test_built_in_adapters_are_not_reported(self):
        from dlt_saga.pipelines.api.pipeline import ApiPipeline

        assert undeclared_config_class(ApiPipeline, ApiConfig) is None
        assert (
            undeclared_config_class(DateWindowApiPipeline, DateWindowApiConfig) is None
        )


@pytest.mark.unit
class TestValidateSourceConfigClass:
    @staticmethod
    def _validate(monkeypatch, pipeline_cls, config_dict):
        monkeypatch.setattr(
            "dlt_saga.pipelines.registry.get_pipeline_class",
            lambda **kwargs: pipeline_cls,
        )
        config = PipelineConfig(
            pipeline_group="api",
            pipeline_name="api__items",
            table_name="api__items",
            identifier="configs/api/items.yml",
            config_dict={
                "base_table_name": "items",
                "write_disposition": "append",
                **config_dict,
            },
            enabled=True,
            tags=[],
            adapter="local.api.items",
        )
        return validate_pipeline_config(config)

    def test_undeclared_config_subclass_is_an_error(self, monkeypatch, adapter_package):
        @dataclass
        class ForgottenConfig(ApiConfig):
            region: str = ""

        class ForgottenPipeline(BaseApiPipeline):
            pass

        pipeline_cls = adapter_package(
            "saga_test_validate_forgotten", [ForgottenConfig], ForgottenPipeline
        )

        result = self._validate(monkeypatch, pipeline_cls, _API_KEYS)

        assert any("config_class = ForgottenConfig" in e for e in result.errors)

    def test_declared_config_is_the_one_validated(self, monkeypatch, adapter_package):
        @dataclass
        class StrictConfig(ApiConfig):
            region: str = ""

            def __post_init__(self):
                super().__post_init__()
                if not self.region:
                    raise ValueError("region is required")

        class StrictPipeline(BaseApiPipeline):
            config_class = StrictConfig

        pipeline_cls = adapter_package(
            "saga_test_validate_declared", [StrictConfig], StrictPipeline
        )

        invalid = self._validate(monkeypatch, pipeline_cls, _API_KEYS)
        valid = self._validate(monkeypatch, pipeline_cls, {**_API_KEYS, "region": "eu"})

        assert any("region is required" in e for e in invalid.errors)
        assert valid.is_valid
