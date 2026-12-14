"""Unit tests for generate_schemas pure-function helpers."""

import importlib
import json
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional

import pytest


@pytest.mark.unit
class TestExtractEnumValues:
    def test_string_enum_returns_values(self):
        from dlt_saga.utility.generate_schemas import extract_enum_values

        class Color(Enum):
            RED = "red"
            GREEN = "green"
            BLUE = "blue"

        assert sorted(extract_enum_values(Color)) == ["blue", "green", "red"]

    def test_non_enum_class_returns_empty(self):
        from dlt_saga.utility.generate_schemas import extract_enum_values

        assert extract_enum_values(str) == []
        assert extract_enum_values(int) == []

    def test_non_type_returns_empty(self):
        from dlt_saga.utility.generate_schemas import extract_enum_values

        assert extract_enum_values("not a type") == []  # type: ignore[arg-type]


@pytest.mark.unit
class TestDataclassToJsonSchema:
    def test_primitive_fields(self):
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema

        @dataclass
        class Primitive:
            name: str = ""
            count: int = 0
            active: bool = True
            ratio: float = 0.0

        schema = dataclass_to_json_schema(Primitive)
        assert schema["type"] == "object"
        props = schema["properties"]
        assert props["name"]["type"] == "string"
        assert props["count"]["type"] == "integer"
        assert props["active"]["type"] == "boolean"
        assert props["ratio"]["type"] == "number"

    def test_required_fields_captured(self):
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema

        @dataclass
        class HasRequired:
            required_name: str  # no default → required
            optional_count: int = 0

        schema = dataclass_to_json_schema(HasRequired)
        assert "required" in schema
        assert "required_name" in schema["required"]
        assert "optional_count" not in schema.get("required", [])

    def test_optional_field_unwrapped(self):
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema

        @dataclass
        class WithOptional:
            maybe: Optional[str] = None

        schema = dataclass_to_json_schema(WithOptional)
        assert schema["properties"]["maybe"]["type"] == "string"

    def test_list_of_strings(self):
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema

        @dataclass
        class WithList:
            tags: List[str] = field(default_factory=list)

        schema = dataclass_to_json_schema(WithList)
        tags_schema = schema["properties"]["tags"]
        assert tags_schema["type"] == "array"
        assert tags_schema["items"]["type"] == "string"

    def test_private_fields_excluded(self):
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema

        @dataclass
        class WithPrivate:
            public_name: str = ""
            _private: str = ""

        schema = dataclass_to_json_schema(WithPrivate)
        assert "public_name" in schema["properties"]
        assert "_private" not in schema["properties"]

    def test_non_dataclass_returns_empty(self):
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema

        assert dataclass_to_json_schema(str) == {}
        assert dataclass_to_json_schema(dict) == {}

    def test_default_value_included(self):
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema

        @dataclass
        class WithDefault:
            mode: str = "append"

        schema = dataclass_to_json_schema(WithDefault)
        assert schema["properties"]["mode"].get("default") == "append"


@pytest.mark.unit
class TestCollectConfigFieldUnion:
    def test_merges_disjoint_fields(self):
        from dlt_saga.utility.generate_schemas import _collect_config_field_union

        schemas = {
            "a": {"properties": {"foo": {"type": "string"}}},
            "b": {"properties": {"bar": {"type": "integer"}}},
        }
        union = _collect_config_field_union(schemas)
        assert union == {"foo": {"type": "string"}, "bar": {"type": "integer"}}

    def test_identical_fields_kept(self):
        from dlt_saga.utility.generate_schemas import _collect_config_field_union

        schemas = {
            "a": {"properties": {"foo": {"type": "string"}}},
            "b": {"properties": {"foo": {"type": "string"}}},
        }
        union = _collect_config_field_union(schemas)
        assert union["foo"] == {"type": "string"}

    def test_conflicting_fields_widened_to_any(self):
        from dlt_saga.utility.generate_schemas import _collect_config_field_union

        schemas = {
            "a": {"properties": {"foo": {"type": "string"}}},
            "b": {"properties": {"foo": {"type": "integer"}}},
        }
        union = _collect_config_field_union(schemas)
        assert union["foo"] == {}

    def test_ignores_schemas_without_properties(self):
        from dlt_saga.utility.generate_schemas import _collect_config_field_union

        schemas = {"defs_only": {"$defs": {"x": {}}}}
        assert _collect_config_field_union(schemas) == {}


@pytest.mark.unit
class TestWithInheritAliases:
    def test_adds_plus_prefixed_alias(self):
        from dlt_saga.utility.generate_schemas import _with_inherit_aliases

        out = _with_inherit_aliases({"tags": {"type": "array"}})
        assert out["tags"] == {"type": "array"}
        assert out["+tags"] == {"type": "array"}

    def test_empty_input(self):
        from dlt_saga.utility.generate_schemas import _with_inherit_aliases

        assert _with_inherit_aliases({}) == {}


@pytest.mark.unit
class TestSharedPropsViaDefs:
    def test_field_defined_once_and_referenced(self):
        from dlt_saga.utility.generate_schemas import _shared_props_via_defs

        field_defs, shared = _shared_props_via_defs({"foo": {"type": "string"}})

        # The full schema lives once in $defs ...
        assert field_defs == {"config_field_foo": {"type": "string"}}
        # ... and both the plain and +merge forms are thin refs to it.
        ref = {"$ref": "#/$defs/config_field_foo"}
        assert shared["foo"] == ref
        assert shared["+foo"] == ref

    def test_none_input(self):
        from dlt_saga.utility.generate_schemas import _shared_props_via_defs

        assert _shared_props_via_defs(None) == ({}, {})


@pytest.mark.unit
class TestSchemaFilenameForConfigClass:
    def test_builtin_classes_unprefixed(self):
        from dlt_saga.pipelines.api.config import ApiConfig
        from dlt_saga.pipelines.native_load.config import NativeLoadConfig
        from dlt_saga.utility.generate_schemas import schema_filename_for_config_class

        assert (
            schema_filename_for_config_class(NativeLoadConfig)
            == "native_load_config.json"
        )
        assert schema_filename_for_config_class(ApiConfig) == "api_config.json"

    def test_package_classes_prefixed_with_namespace(self, tmp_path, monkeypatch):
        from dlt_saga.utility.generate_schemas import schema_filename_for_config_class

        base_a, base_b = _make_packages(
            tmp_path,
            monkeypatch,
            {
                "a": {"api/gam": _GAM_CONFIG},
                "b": {"api/gam/rest": _GAM_CONFIG},
            },
        )
        cls_a = importlib.import_module(f"{base_a}.api.gam.config")
        cls_b = importlib.import_module(f"{base_b}.api.gam.rest.config")

        assert (
            schema_filename_for_config_class(cls_a.GoogleAdManagerConfig)
            == "a__google_ad_manager_config.json"
        )
        assert (
            schema_filename_for_config_class(cls_b.GoogleAdManagerConfig)
            == "b__google_ad_manager_config.json"
        )


_GAM_CONFIG = """
from dataclasses import dataclass


@dataclass
class GoogleAdManagerConfig:
    network_code: str = ""
"""


def _make_packages(tmp_path, monkeypatch, packages):
    """Create importable packages under *tmp_path* and register them as namespaces.

    *packages* maps namespace -> {relative package dir: config.py source}.
    Returns the generated base module names, in order.
    """
    from dlt_saga.pipelines import registry

    monkeypatch.syspath_prepend(str(tmp_path))
    bases = []
    for namespace, modules in packages.items():
        base = f"pkg_{namespace}_{uuid.uuid4().hex[:8]}"
        root = tmp_path / base
        root.mkdir()
        (root / "__init__.py").write_text("")
        for rel_dir, source in modules.items():
            pkg_dir = root
            for part in rel_dir.split("/"):
                pkg_dir = pkg_dir / part
                pkg_dir.mkdir(exist_ok=True)
                (pkg_dir / "__init__.py").write_text("")
            (pkg_dir / "config.py").write_text(source)
        monkeypatch.setitem(registry._NAMESPACE_REGISTRY, namespace, base)
        bases.append(base)
    return bases


@pytest.mark.unit
class TestNamespaceSchemaCollisions:
    def test_same_class_name_in_two_packages_gets_two_files(
        self, tmp_path, monkeypatch
    ):
        from dlt_saga.utility.generate_schemas import _discover_namespace_schemas

        base_a, base_b = _make_packages(
            tmp_path,
            monkeypatch,
            {"a": {"api/gam": _GAM_CONFIG}, "b": {"api/gam/rest": _GAM_CONFIG}},
        )

        schemas, had_error = _discover_namespace_schemas({"a": base_a, "b": base_b})

        assert not had_error
        assert {
            "a__google_ad_manager_config.json",
            "b__google_ad_manager_config.json",
        } <= set(schemas)

    def test_clash_within_namespace_is_an_error_not_an_overwrite(
        self, tmp_path, monkeypatch
    ):
        from dlt_saga.utility.generate_schemas import _discover_namespace_schemas

        (base,) = _make_packages(
            tmp_path,
            monkeypatch,
            {"a": {"api/gam/rest": _GAM_CONFIG, "api/gam/soap": _GAM_CONFIG}},
        )

        schemas, had_error = _discover_namespace_schemas({"a": base})

        assert had_error
        assert list(schemas) == ["a__google_ad_manager_config.json"]


@pytest.mark.unit
class TestSchemaFilenameForAdapter:
    """Resolves a config file's adapter to its generated schema filename —
    must match what generation actually writes for each built-in adapter."""

    @pytest.mark.parametrize(
        "adapter,expected",
        [
            ("dlt_saga.native_load", "native_load_config.json"),
            ("dlt_saga.filesystem", "filesystem_config.json"),
            ("dlt_saga.database", "database_config.json"),
            ("dlt_saga.google_sheets", "g_sheets_config.json"),
            ("dlt_saga.api", "api_config.json"),
            ("dlt_saga.sharepoint", "share_point_config.json"),
        ],
    )
    def test_builtin_adapters_resolve(self, adapter, expected):
        from dlt_saga.utility.generate_schemas import schema_filename_for_adapter

        assert schema_filename_for_adapter(adapter) == expected

    def test_unresolvable_adapter_returns_none(self):
        from dlt_saga.utility.generate_schemas import schema_filename_for_adapter

        assert schema_filename_for_adapter("bogus.does_not_exist") is None

    def test_resolved_filename_actually_generated(self, tmp_path):
        """The filename the linker would reference must be a file generation
        actually produces — guards against drift between the two code paths."""
        from dlt_saga.utility.generate_schemas import (
            generate_schemas,
            schema_filename_for_adapter,
        )

        generate_schemas(tmp_path)
        for adapter in ("dlt_saga.filesystem", "dlt_saga.native_load", "dlt_saga.api"):
            filename = schema_filename_for_adapter(adapter)
            assert filename and (tmp_path / filename).exists(), (
                f"{adapter} -> {filename} was not generated"
            )

    def test_historize_only_config_resolves_without_an_adapter(self):
        from dlt_saga.utility.generate_schemas import schema_filename_for_config

        filename = schema_filename_for_config({"write_disposition": "historize"}, None)

        assert filename == "historize_only_config.json"

    def test_historize_only_wins_over_an_adapter_the_folder_implies(self):
        from dlt_saga.utility.generate_schemas import schema_filename_for_config

        filename = schema_filename_for_config(
            {"write_disposition": "historize"}, None, pipeline_group="filesystem"
        )

        assert filename == "historize_only_config.json"

    def test_ingesting_config_resolves_by_adapter(self):
        from dlt_saga.utility.generate_schemas import schema_filename_for_config

        filename = schema_filename_for_config(
            {"write_disposition": "append+historize"}, "dlt_saga.api"
        )

        assert filename == "api_config.json"

    def test_historize_only_schema_is_generated(self, tmp_path):
        import json

        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        schema = json.loads(
            (tmp_path / "historize_only_config.json").read_text(encoding="utf-8")
        )

        for key in (
            "source_database",
            "source_schema",
            "source_table",
            "write_disposition",
            "primary_key",
            "historize",
            "tags",
        ):
            assert key in schema["properties"]
        assert "source_table" in schema["properties"]["dev"]["properties"]


@pytest.mark.unit
class TestGenerateSchemasOutput:
    def test_sync_deletes_stale_json_only(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        (tmp_path / "stale_config.json").write_text("{}")
        (tmp_path / "notes.md").write_text("keep")

        assert generate_schemas(tmp_path, sync=True) == 0
        assert not (tmp_path / "stale_config.json").exists()
        assert (tmp_path / "notes.md").exists()
        assert (tmp_path / "api_config.json").exists()

    def test_stale_json_kept_without_sync(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        (tmp_path / "stale_config.json").write_text("{}")

        generate_schemas(tmp_path)
        assert (tmp_path / "stale_config.json").exists()

    def test_sync_skipped_after_errors(self, tmp_path, monkeypatch):
        from dlt_saga.utility import generate_schemas as gs

        original = gs._discover_namespace_schemas
        monkeypatch.setattr(
            gs,
            "_discover_namespace_schemas",
            lambda registry: (original(registry)[0], True),
        )
        (tmp_path / "stale_config.json").write_text("{}")

        assert gs.generate_schemas(tmp_path, sync=True) == 1
        assert (tmp_path / "stale_config.json").exists()

    def test_creates_json_files(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        exit_code = generate_schemas(tmp_path)
        json_files = list(tmp_path.glob("*.json"))
        assert len(json_files) > 0, "Expected at least one JSON schema file"
        # 0 = all OK, 1 = partial errors are acceptable during dev
        assert exit_code in (0, 1)

    def test_output_files_are_valid_json(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        for json_file in tmp_path.glob("*.json"):
            content = json_file.read_text(encoding="utf-8")
            parsed = json.loads(content)
            assert isinstance(parsed, dict), f"{json_file.name} is not a JSON object"
            assert "$schema" in parsed, f"{json_file.name} missing $schema key"

    def test_output_files_use_lf_line_endings(self, tmp_path):
        from dlt_saga.utility.generate_schemas import _write_schemas

        _write_schemas({"sample_config.json": {"a": {"b": 1}}}, tmp_path)

        raw = (tmp_path / "sample_config.json").read_bytes()
        assert b"\r" not in raw
        assert raw.endswith(b"}\n")

    def test_project_level_schemas_generated(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        file_names = {f.name for f in tmp_path.glob("*.json")}
        assert "profiles_config.json" in file_names
        assert "saga_project_config.json" in file_names
        assert "packages_config.json" in file_names

    def test_adapter_examples_scoped_to_own_schema(self, tmp_path):
        """A new adapter must not rewrite every other adapter's schema file."""
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        api = json.loads((tmp_path / "api_config.json").read_text(encoding="utf-8"))
        assert api["properties"]["adapter"]["examples"] == ["dlt_saga.api"]

        project = json.loads(
            (tmp_path / "saga_project_config.json").read_text(encoding="utf-8")
        )
        project_examples = json.dumps(project)
        assert "dlt_saga.api.date_window" in project_examples
        assert "dlt_saga.sharepoint" in project_examples

    def test_partition_expiration_days_in_pipeline_schemas(self, tmp_path):
        """Pipeline-level override surfaces on every per-pipeline schema (mirrors
        partition_column / cluster_columns, which also live on TargetConfig)."""
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        for schema_path in tmp_path.glob("*_config.json"):
            # Skip the static base and the project-level schemas; only check
            # source-pipeline schemas (which include TargetConfig fields).
            if schema_path.name in {
                "dlt_common.json",
                "profiles_config.json",
                "saga_project_config.json",
                "packages_config.json",
            }:
                continue
            data = json.loads(schema_path.read_text(encoding="utf-8"))
            props = data.get("properties", {})
            assert "partition_expiration_days" in props, (
                f"{schema_path.name} missing partition_expiration_days "
                f"(should be inherited from TargetConfig)"
            )
            # Fields are defined once under $defs and referenced, so resolve the
            # $ref to reach the field's schema.
            ref = props["partition_expiration_days"]["$ref"]
            assert ref.startswith("#/$defs/")
            field = data["$defs"][ref.split("/")[-1]]
            assert field.get("type") == "integer"
            assert field.get("minimum") == 1
            assert "BigQuery" in field.get("description", "")

    def test_dev_override_block_in_pipeline_schemas(self, tmp_path):
        """Every per-pipeline schema allows a `dev:` override block that mirrors
        the config keys, requires nothing, and rejects typos."""
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        project_level = {
            "dlt_common.json",
            "profiles_config.json",
            "saga_project_config.json",
            "packages_config.json",
        }
        checked = 0
        for schema_path in tmp_path.glob("*_config.json"):
            if schema_path.name in project_level:
                continue
            data = json.loads(schema_path.read_text(encoding="utf-8"))
            props = data.get("properties", {})
            assert "dev" in props, f"{schema_path.name} missing dev override block"
            dev = props["dev"]
            assert dev["type"] == "object"
            # Mirrors config keys (so values validate/autocomplete)...
            assert "initial_value" in dev["properties"]
            # ...but does not nest, requires nothing, and still catches typos.
            assert "dev" not in dev["properties"]
            assert "required" not in dev
            assert dev["additionalProperties"] is False
            checked += 1
        assert checked > 0

    def test_inherit_merge_aliases_in_pipeline_schemas(self, tmp_path):
        """Per-pipeline schemas accept the `+key:` merge form for config keys.

        Regression: with `additionalProperties: false` and no `+name` aliases, a
        leaf config using `+tags:` / `+columns:` to merge with inherited group/
        project defaults was flagged as invalid by the YAML language server.
        """
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        project_level = {
            "dlt_common.json",
            "profiles_config.json",
            "saga_project_config.json",
            "packages_config.json",
        }
        checked = 0
        for schema_path in tmp_path.glob("*_config.json"):
            if schema_path.name in project_level:
                continue
            data = json.loads(schema_path.read_text(encoding="utf-8"))
            props = data.get("properties", {})
            # A `+name` alias exists for each config key and mirrors its schema.
            assert "+partition_expiration_days" in props, (
                f"{schema_path.name} missing +partition_expiration_days merge alias"
            )
            assert (
                props["+partition_expiration_days"]
                == props["partition_expiration_days"]
            )
            # `dev` itself is not a mergeable field — no `+dev` alias.
            assert "+dev" not in props
            # The dev override block accepts the merge form too.
            assert "+initial_value" in props["dev"]["properties"]
            checked += 1
        assert checked > 0

    def test_shared_adapter_keys_valid_in_pipelines_section(self, tmp_path):
        """Adapter config keys shared across a group via saga_project.yml must
        validate as typed properties (both the plain and `+merge` forms),
        rather than falling through to the nested-entry schema."""
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        data = json.loads(
            (tmp_path / "saga_project_config.json").read_text(encoding="utf-8")
        )
        group = data["properties"]["pipelines"]["additionalProperties"]
        group_props = group["properties"]
        entry_props = group["additionalProperties"]["properties"]

        # A TargetConfig field shared at group level
        assert "partition_column" in group_props
        assert "+partition_column" in group_props
        # Available at the individual-pipeline level too
        assert "write_disposition" in entry_props

        # Explicit keys still win over the injected union
        assert (
            group_props["schema_access"]["$ref"]
            == "dlt_common.json#/$defs/schema_access_list"
        )
        assert "examples" in group_props["adapter"]

    def test_shared_fields_are_deduplicated_via_defs(self, tmp_path):
        """The config-field union is defined once under $defs and referenced,
        not inlined six times (3 levels x plain/+merge). Guards against the
        project schema ballooning as more adapters contribute fields."""
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        raw = (tmp_path / "saga_project_config.json").read_text(encoding="utf-8")
        data = json.loads(raw)

        defs = data.get("$defs", {})
        assert defs, "expected a $defs block with field definitions"

        group = data["properties"]["pipelines"]["additionalProperties"]
        group_props = group["properties"]

        # A union field resolves to a $ref into $defs, and both forms point
        # to the same definition.
        ref = group_props["partition_column"]["$ref"]
        assert ref.startswith("#/$defs/")
        assert group_props["+partition_column"]["$ref"] == ref
        assert ref.split("/")[-1] in defs

        # Dedup proof: a field's (non-trivial) description text appears exactly
        # once in the whole file — in its definition, not at each ref site.
        desc = defs[ref.split("/")[-1]].get("description")
        assert desc and raw.count(desc) == 1

    def test_project_schema_size_is_bounded(self, tmp_path):
        """With $defs dedup the project schema stays modest even with every
        built-in adapter's fields. A generous ceiling catches a regression that
        re-inlines the union (which previously tripled the file)."""
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        size = (tmp_path / "saga_project_config.json").stat().st_size
        assert size < 200_000, (
            f"saga_project_config.json is {size} bytes — expected < 200KB. "
            "A jump likely means the config-field union is being inlined "
            "instead of referenced via $defs."
        )

    def test_partition_expiration_days_in_profile_target(self, tmp_path):
        """Profile-level default surfaces under each target's properties."""
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        data = json.loads(
            (tmp_path / "profiles_config.json").read_text(encoding="utf-8")
        )
        target_props = data["additionalProperties"]["properties"]["outputs"][
            "additionalProperties"
        ]["properties"]
        assert "partition_expiration_days" in target_props
        field = target_props["partition_expiration_days"]
        assert field["type"] == "integer"
        assert field["minimum"] == 1
        assert "BigQuery" in field["description"]

    def test_storage_root_in_profile_target(self, tmp_path):
        """Databricks storage_root surfaces under each target's properties."""
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        data = json.loads(
            (tmp_path / "profiles_config.json").read_text(encoding="utf-8")
        )
        target_props = data["additionalProperties"]["properties"]["outputs"][
            "additionalProperties"
        ]["properties"]
        assert "storage_root" in target_props
        field = target_props["storage_root"]
        assert field["type"] == "string"
        assert "Databricks" in field["description"]

    def _profile_target(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        data = json.loads(
            (tmp_path / "profiles_config.json").read_text(encoding="utf-8")
        )
        return data["additionalProperties"]["properties"]["outputs"][
            "additionalProperties"
        ]

    def test_destination_keys_use_yaml_names_not_dataclass_fields(self, tmp_path):
        """Introspection maps field aliases to YAML keys (billing_project_id → billing_project)."""
        props = self._profile_target(tmp_path)["properties"]
        assert "billing_project" in props
        # Raw dataclass field names must not leak into the profile schema.
        assert "billing_project_id" not in props
        assert "dataset_name" not in props

    def test_generic_keys_allowed_on_every_destination(self, tmp_path):
        """Canonical keys + the cross-destination `destination_type` synonym apply
        on every destination, so they validate on any target."""
        generic = ("database", "schema", "type", "destination_type")
        target = self._profile_target(tmp_path)
        by_type = {
            b["if"]["properties"]["type"]["const"]: b["then"]["properties"]
            for b in target["allOf"]
        }
        for dtype, then_props in by_type.items():
            for alias in generic:
                assert alias in then_props, f"{alias} not allowed on {dtype} target"

    def test_idiomatic_aliases_are_per_destination(self, tmp_path):
        """Destination-idiomatic aliases are scoped to their destination and
        flagged on the wrong target: project_id/project/dataset on BigQuery,
        catalog on Databricks."""
        by_type = {
            b["if"]["properties"]["type"]["const"]: b["then"]["properties"]
            for b in self._profile_target(tmp_path)["allOf"]
        }
        # BigQuery: database aliases + dataset (BigQuery's word for schema).
        assert {"project_id", "project", "dataset"}.issubset(by_type["bigquery"])
        assert "catalog" not in by_type["bigquery"]
        # Databricks: catalog only; not BigQuery's aliases.
        assert "catalog" in by_type["databricks"]
        assert "project_id" not in by_type["databricks"]
        assert "dataset" not in by_type["databricks"]
        # DuckDB: only the canonical keys.
        assert "database" in by_type["duckdb"]
        assert "dataset" not in by_type["duckdb"]
        assert "catalog" not in by_type["duckdb"]

    def test_profile_target_has_conditional_blocks(self, tmp_path):
        """Each registered destination gets an if/then block with closed props."""
        target = self._profile_target(tmp_path)
        blocks = target["allOf"]
        types = {b["if"]["properties"]["type"]["const"] for b in blocks}
        assert {"bigquery", "databricks", "duckdb"}.issubset(types)
        for b in blocks:
            assert b["then"]["additionalProperties"] is False

    def test_conditional_blocks_partition_keys_by_destination(self, tmp_path):
        """A destination's keys appear only in its own block, plus generic keys."""
        target = self._profile_target(tmp_path)
        by_type = {
            b["if"]["properties"]["type"]["const"]: b["then"]["properties"]
            for b in target["allOf"]
        }
        # BigQuery has its own key, not Databricks'.
        assert "billing_project" in by_type["bigquery"]
        assert "staging_volume_name" not in by_type["bigquery"]
        # Databricks has its own key, not BigQuery's.
        assert "staging_volume_name" in by_type["databricks"]
        assert "billing_project" not in by_type["databricks"]
        assert "partition_expiration_days" not in by_type["databricks"]
        # DuckDB only its own.
        assert "database_path" in by_type["duckdb"]
        assert "billing_project" not in by_type["duckdb"]
        # Generic keys are allowed in every block (so they aren't rejected).
        for props in by_type.values():
            assert "database" in props
            assert "schema" in props
            assert "historize" in props


@pytest.mark.unit
class TestColumnHintDataType:
    """The static dlt_common.json column_hint enum tracks dlt's logical types."""

    def test_data_type_enum_matches_dlt(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        data = json.loads((tmp_path / "dlt_common.json").read_text(encoding="utf-8"))
        enum = set(data["$defs"]["column_hint"]["properties"]["data_type"]["enum"])
        # 'complex' was renamed to 'json' in dlt 1.0.
        assert "json" in enum
        assert "complex" not in enum


@pytest.mark.unit
class TestJsonColumnDefinition:
    """The static json_column definition tracks what the parser accepts."""

    def _defs(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        data = json.loads((tmp_path / "dlt_common.json").read_text(encoding="utf-8"))
        return data["$defs"]

    def test_every_accepted_key_is_described(self, tmp_path):
        from dlt_saga.historize.config import _JSON_COLUMN_KEYS, JSON_COLUMN_TYPES

        properties = self._defs(tmp_path)["json_column"]["properties"]
        assert set(properties) == _JSON_COLUMN_KEYS
        assert properties["data_type"]["enum"] == list(JSON_COLUMN_TYPES)

    def test_a_condition_is_a_filter_entry(self, tmp_path):
        from dlt_saga.utility.filters import FILTER_ENTRY_SCHEMA

        assert self._defs(tmp_path)["filter_entry"] == FILTER_ENTRY_SCHEMA


@pytest.mark.unit
class TestWriteDispositionEnum:
    """The generated write_disposition enum tracks the canonical disposition set,
    so it can't drift from `saga validate` / the docs (regression for #444: the
    enum omitted `merge+historize` after #425/#430 fixed only validate + docs)."""

    def test_enum_matches_canonical_set(self, tmp_path):
        from dlt_saga.pipeline_config.base_config import VALID_WRITE_DISPOSITIONS
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        checked = 0
        for schema_path in tmp_path.glob("*_config.json"):
            data = json.loads(schema_path.read_text(encoding="utf-8"))
            wd = data.get("$defs", {}).get("config_field_write_disposition")
            if wd is None:
                continue
            assert set(wd["enum"]) == set(VALID_WRITE_DISPOSITIONS), (
                f"{schema_path.name} write_disposition enum drifted from "
                "VALID_WRITE_DISPOSITIONS"
            )
            assert "merge+historize" in wd["enum"]
            checked += 1
        assert checked > 0


@pytest.mark.unit
class TestMetaProperty:
    """A first-class, permissive `meta:` block for user documentation metadata.

    Custom doc keys (data_owner, source_system, historization_type, ...) used to
    trip validation: `additionalProperties: false` on per-config files, and at
    the group level the schema models any unknown key as a nested pipeline entry
    (must be an object, so scalars are rejected). A sanctioned `meta` block —
    inherited from BaseConfig, mirroring dbt — gives users one permissive home.
    """

    _PROJECT_LEVEL = {
        "dlt_common.json",
        "profiles_config.json",
        "saga_project_config.json",
        "packages_config.json",
    }

    def _meta_def(self, data):
        """Resolve the (possibly $ref'd) meta schema in a generated document."""
        meta = data["properties"]["meta"]
        if set(meta) == {"$ref"}:
            meta = data["$defs"][meta["$ref"].split("/")[-1]]
        return meta

    def test_meta_permissive_in_every_pipeline_schema(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        checked = 0
        for schema_path in tmp_path.glob("*_config.json"):
            if schema_path.name in self._PROJECT_LEVEL:
                continue
            data = json.loads(schema_path.read_text(encoding="utf-8"))
            props = data.get("properties", {})
            # Present with a `+meta:` merge alias, despite additionalProperties: false.
            assert "meta" in props, f"{schema_path.name} missing meta"
            assert "+meta" in props, f"{schema_path.name} missing +meta merge alias"
            # Permissive object: arbitrary nested keys allowed.
            meta = self._meta_def(data)
            assert meta["type"] == "object"
            assert meta["additionalProperties"] is True
            checked += 1
        assert checked > 0

    def test_meta_recognized_at_all_project_levels(self, tmp_path):
        from dlt_saga.utility.generate_schemas import generate_schemas

        generate_schemas(tmp_path)
        data = json.loads(
            (tmp_path / "saga_project_config.json").read_text(encoding="utf-8")
        )
        pipelines = data["properties"]["pipelines"]
        group = pipelines["additionalProperties"]
        # Project-wide, group, and individual-pipeline levels all accept meta,
        # so a scalar doc key under `meta:` is no longer read as a pipeline entry.
        assert "meta" in pipelines["properties"]
        assert "meta" in group["properties"]
        assert "+meta" in group["properties"]
        assert "meta" in group["additionalProperties"]["properties"]

    def test_meta_is_a_base_config_field(self):
        """Recognized at runtime (stored, not silently dropped) — not just schema."""
        from dataclasses import fields

        from dlt_saga.pipelines.base_config import BaseConfig

        assert "meta" in {f.name for f in fields(BaseConfig)}


@pytest.mark.unit
class TestSecretSupportNote:
    """Fields that resolve secret references are documented uniformly."""

    def _schema(self):
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema
        from dlt_saga.utility.secrets.secret_str import SecretStr

        @dataclass
        class WithSecrets:
            token: Optional[SecretStr] = field(
                default=None, metadata={"description": "API token"}
            )
            client_id: str = field(
                default="",
                metadata={"description": "Client ID", "secret": True},
            )
            region: str = field(default="", metadata={"description": "Region"})

        return dataclass_to_json_schema(WithSecrets)

    def test_secretstr_field_gets_note(self):
        desc = self._schema()["properties"]["token"]["description"]
        assert desc.startswith("API token")
        assert "secret URI" in desc
        assert "azurekeyvault::" in desc

    def test_note_separated_from_description_by_period(self):
        # A description without terminal punctuation gets a period before the note.
        desc = self._schema()["properties"]["token"]["description"]
        assert "API token. Accepts a secret URI" in desc

    def test_existing_terminal_punctuation_not_doubled(self):
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema
        from dlt_saga.utility.secrets.secret_str import SecretStr

        @dataclass
        class Ends:
            token: Optional[SecretStr] = field(
                default=None, metadata={"description": "Token value."}
            )

        desc = dataclass_to_json_schema(Ends)["properties"]["token"]["description"]
        assert "Token value. Accepts" in desc
        assert "value.. Accepts" not in desc

    def test_marked_plain_field_gets_note(self):
        desc = self._schema()["properties"]["client_id"]["description"]
        assert desc.startswith("Client ID")
        assert "secret URI" in desc

    def test_note_omits_env_var_templating(self):
        # {{ env_var() }} is universal Jinja, not a per-field capability.
        desc = self._schema()["properties"]["token"]["description"]
        assert "${ENV_VAR}" not in desc
        assert "env_var" not in desc

    def test_non_secret_field_has_no_note(self):
        desc = self._schema()["properties"]["region"]["description"]
        assert desc == "Region"

    def test_secret_marker_not_emitted_as_schema_key(self):
        # The marker drives the note; it must not leak into the JSON schema.
        assert "secret" not in self._schema()["properties"]["client_id"]

    def test_sharepoint_config_documents_resolvable_identifiers(self):
        from dlt_saga.pipelines.sharepoint.config import SharePointConfig
        from dlt_saga.utility.generate_schemas import dataclass_to_json_schema

        props = dataclass_to_json_schema(SharePointConfig)["properties"]
        # Plain-str identifier that is resolved at runtime.
        assert "secret URI" in props["client_id"]["description"]
        # SecretStr credential.
        assert "secret URI" in props["certificate"]["description"]
        # Non-secret field untouched.
        assert "secret URI" not in props["file_type"]["description"]


@pytest.mark.unit
class TestDestinationProfileProps:
    def test_dict_profile_field_becomes_object(self):
        from typing import Dict

        from dlt_saga.utility.generate_schemas import _destination_profile_props

        @dataclass
        class Config:
            plain: Optional[int] = field(
                default=None, metadata={"profile_field": True, "minimum": 1}
            )
            labels: Dict[str, str] = field(
                default_factory=dict,
                metadata={"profile_field": True, "description": "labels"},
            )
            internal: str = ""

        props = _destination_profile_props(Config)
        assert props["plain"] == {"type": "integer", "minimum": 1}
        assert props["labels"] == {
            "type": "object",
            "additionalProperties": {"type": "string"},
            "description": "labels",
        }
        assert "internal" not in props

    def test_bigquery_job_labels_in_profile_schema(self):
        from dlt_saga.destinations.bigquery.config import BigQueryDestinationConfig
        from dlt_saga.utility.generate_schemas import _destination_profile_props

        props = _destination_profile_props(BigQueryDestinationConfig)
        assert props["job_labels"]["type"] == "object"
        assert props["job_labels"]["additionalProperties"] == {"type": "string"}
        assert props["dataset_labels"]["type"] == "object"
        assert props["dataset_labels"]["additionalProperties"] == {"type": "string"}
