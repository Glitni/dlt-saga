"""Unit tests for the generated config reference."""

import typing
from dataclasses import fields

import pytest

from dlt_saga.historize.config import HistorizeConfig
from dlt_saga.historize.historize_only import HistorizeOnlyConfig
from dlt_saga.packages import PackagesConfig
from dlt_saga.pipelines.base_config import BaseConfig
from dlt_saga.pipelines.registry import discover_implementations
from dlt_saga.pipelines.target.config import TargetConfig
from dlt_saga.project_config import SagaProjectConfig
from dlt_saga.utility.config_reference import (
    _nested_config_class,
    render_config_reference,
)
from dlt_saga.utility.generate_schemas import config_class_for_adapter


@pytest.fixture(scope="module")
def reference():
    return render_config_reference()


def _section(reference, heading):
    """The text of one ``## heading`` section."""
    start = reference.index(f"## {heading}\n")
    end = reference.find("\n## ", start + 1)
    return reference[start : end if end != -1 else len(reference)]


def _undescribed(config_class, prefix=""):
    """Public fields of a config dataclass, nested blocks included, with no description."""
    hints = typing.get_type_hints(config_class)
    missing = []
    for field in fields(config_class):
        if field.name.startswith("_"):
            continue
        if not str(field.metadata.get("description", "")).strip():
            missing.append(f"{prefix}{field.name}")
        nested = _nested_config_class(hints.get(field.name, field.type))
        if nested is not None:
            missing.extend(_undescribed(nested, f"{prefix}{field.name}."))
    return missing


@pytest.mark.unit
class TestConfigReference:
    def test_is_the_same_on_every_render(self, reference):
        assert render_config_reference() == reference

    def test_lists_every_adapter(self, reference):
        overview = _section(reference, "Adapters")
        for impl in discover_implementations():
            assert f"- `{impl['adapter']}`" in overview
            assert f"## `{impl['adapter']}`\n" in reference

    def test_shared_keys_are_listed_once(self, reference):
        assert reference.count("\n- `tags`") == 1
        assert reference.count("\n- `write_disposition`") == 1
        assert "- `tags`" in _section(reference, "Keys every pipeline config accepts")
        assert "- `write_disposition`" in _section(
            reference, "Load and table keys (every adapter)"
        )

    def test_historize_only_keys_are_listed(self, reference):
        section = _section(
            reference, "Historize-only configs (`write_disposition: historize`)"
        )

        for key in ("source_database", "source_schema", "source_table"):
            assert f"- `{key}`: " in section
        assert "- `tags`" not in section  # shared, listed once above

    def test_adapter_lists_its_own_keys_with_details(self, reference):
        api = _section(reference, "`dlt_saga.api`")

        assert "- `base_url` (required): " in api
        assert "- `timeout` (default `30`): " in api
        assert "one of `none`, `api_key`, `bearer`, `basic`, `token_request`" in api
        assert "- `incremental_column`" not in api  # shared, listed once above

    def test_extending_adapter_lists_only_what_it_adds(self, reference):
        date_window = _section(reference, "`dlt_saga.api.date_window`")

        assert "All keys of `dlt_saga.api`, plus:" in date_window
        assert "- `load_batch_days`" in date_window
        assert "- `base_url`" not in date_window

    def test_nested_blocks_are_expanded(self, reference):
        api = _section(reference, "`dlt_saga.api`")
        load_keys = _section(reference, "Load and table keys (every adapter)")

        assert "\n  - `token_path` (default `access_token`): " in api
        assert "\n  - `strategy` (default `scd2`" in load_keys

    def test_secret_fields_say_they_accept_a_secret_uri(self, reference):
        api = _section(reference, "`dlt_saga.api`")
        auth_token = next(
            line for line in api.splitlines() if line.startswith("- `auth_token`")
        )

        assert "Accepts a secret URI resolved at runtime" in auth_token

    def test_adapter_without_a_config_class_says_so(self, monkeypatch):
        monkeypatch.setattr(
            "dlt_saga.utility.config_reference.config_class_for_adapter",
            lambda adapter: None,
        )

        reference = render_config_reference()

        assert "No config class found: only the shared keys apply." in reference

    def test_adapter_that_cannot_be_imported_is_named(self, monkeypatch):
        def discover(unimportable=None):
            unimportable.append(
                ("local.api.reports", "ModuleNotFoundError: No module named 'sdk'")
            )
            return discover_implementations()

        monkeypatch.setattr(
            "dlt_saga.pipelines.registry.discover_implementations", discover
        )

        overview = _section(render_config_reference(), "Adapters")

        assert "could not be imported" in overview
        assert (
            "- `local.api.reports` (ModuleNotFoundError: No module named 'sdk')"
            in overview
        )

    def test_adapters_sharing_a_config_class_refer_to_the_first(self, monkeypatch):
        from dlt_saga.pipelines.api.config import ApiConfig

        monkeypatch.setattr(
            "dlt_saga.utility.config_reference.config_class_for_adapter",
            lambda adapter: ApiConfig,
        )

        reference = render_config_reference()

        assert "- `base_url`" in _section(reference, "`dlt_saga.api`")
        assert "Same keys as `dlt_saga.api`." in _section(
            reference, "`dlt_saga.database`"
        )


def _make_unimportable(monkeypatch, *adapters):
    """Discover as an environment would where *adapters* fail to import."""

    def discover(unimportable=None):
        if unimportable is not None:
            unimportable.extend(
                (adapter, "ModuleNotFoundError: No module named 'sdk'")
                for adapter in adapters
            )
        return [i for i in discover_implementations() if i["adapter"] not in adapters]

    monkeypatch.setattr(
        "dlt_saga.pipelines.registry.discover_implementations", discover
    )


@pytest.mark.unit
class TestReferenceAcrossEnvironments:
    """The file must not depend on which machine generated it last."""

    def test_adapter_that_cannot_be_imported_here_is_kept(self, reference, monkeypatch):
        _make_unimportable(monkeypatch, "dlt_saga.sharepoint")

        assert render_config_reference(reference) == reference

    def test_section_referring_to_such_an_adapter_is_kept(self, reference, monkeypatch):
        _make_unimportable(monkeypatch, "dlt_saga.api")

        assert render_config_reference(reference) == reference

    def test_first_generation_names_what_it_could_not_read(self, monkeypatch):
        _make_unimportable(monkeypatch, "dlt_saga.sharepoint")

        generated = render_config_reference()

        assert "## `dlt_saga.sharepoint`" not in generated
        assert "- `dlt_saga.sharepoint` (ModuleNotFoundError" in generated

    def test_environment_that_can_read_it_fills_it_in(self, reference, monkeypatch):
        with monkeypatch.context() as limited:
            _make_unimportable(limited, "dlt_saga.sharepoint")
            incomplete = render_config_reference()

        assert render_config_reference(incomplete) == reference

    def test_changed_keys_are_still_detected_where_an_adapter_is_missing(
        self, reference, monkeypatch
    ):
        outdated = reference.replace("- `timeout` (default `30`)", "- `timeout`")
        assert outdated != reference
        _make_unimportable(monkeypatch, "dlt_saga.sharepoint")

        assert render_config_reference(outdated) == reference

    def test_adapter_no_longer_in_the_project_is_dropped(self, reference):
        with_removed = (
            reference.replace(
                "- `dlt_saga.api`:",
                "- `local.api.gone`: Removed adapter\n- `dlt_saga.api`:",
            )
            + "\n## `local.api.gone`\n\n- `old_key`: No longer exists\n"
        )

        assert render_config_reference(with_removed) == reference


def _commands(group=None, prefix="saga"):
    """Every visible command in the CLI, as ``(full name, click command)``."""
    import typer

    from dlt_saga.cli import app

    group = group or typer.main.get_command(app)
    found = []
    for name, command in getattr(group, "commands", {}).items():
        if getattr(command, "hidden", False):
            continue
        found.append((f"{prefix} {name}", command))
        found.extend(_commands(command, f"{prefix} {name}"))
    return found


@pytest.mark.unit
class TestProjectFilesAndCommands:
    def test_project_config_keys_are_listed_with_nested_blocks(self, reference):
        project = _section(reference, "saga_project.yml keys")

        assert "\n- `naming_module`: " in project
        assert "\n- `historize`: " in project
        assert "\n  - `placement`" in project
        assert "\n    - `webhook_url`: " in project  # notifications > slack

    def test_packages_keys_describe_each_entry(self, reference):
        packages = _section(reference, "packages.yml keys")

        assert "\n- `packages`: " in packages
        assert "\n  - `namespace`: " in packages

    def test_profile_keys_use_their_yaml_names(self, reference):
        profiles = _section(reference, "profiles.yml keys")

        assert "\n- `target`: " in profiles
        assert "\n- `outputs`: " in profiles
        assert "\n- `type` (one of " in profiles
        assert "`default_target`" not in profiles

    def test_destination_keys_are_listed_under_their_type_only(self, reference):
        profiles = _section(reference, "profiles.yml keys")
        bigquery, databricks, duckdb = (
            profiles.split(f"### Target keys for `type: {name}`")[1].split("\n### ")[0]
            for name in ("bigquery", "databricks", "duckdb")
        )

        assert "- `billing_project`: " in bigquery
        assert "- `http_path`: " in databricks
        assert "- `database_path`: " in duckdb
        assert "`billing_project`" not in databricks + duckdb

    def test_every_command_is_listed(self, reference):
        commands = _section(reference, "CLI commands")

        names = [name for name, _ in _commands()]
        assert "saga ingest" in names
        for name in names:
            assert f"\n- `{name}`" in commands

    def test_command_options_are_listed_with_their_short_form(self, reference):
        commands = _section(reference, "CLI commands")
        ingest = commands.split("\n- `saga ingest`")[1].split("\n- `saga ")[0]

        assert "\n  - `--select`, `-s`: " in ingest
        assert "\n  - `--target`: " in ingest
        assert "--help" not in commands


@pytest.mark.unit
class TestEveryConfigKeyIsDescribed:
    """The reference is only complete if every key says what it does."""

    @pytest.mark.parametrize(
        "config_class",
        [
            BaseConfig,
            TargetConfig,
            HistorizeConfig,
            HistorizeOnlyConfig,
            SagaProjectConfig,
            PackagesConfig,
        ],
    )
    def test_shared_config_classes(self, config_class):
        assert _undescribed(config_class) == []

    def test_every_command_and_option_has_help(self):
        missing = []
        for name, command in _commands():
            if not (command.help or "").strip():
                missing.append(name)
            for param in command.params:
                if param.param_type_name == "option" and not (param.help or "").strip():
                    missing.append(f"{name} {param.opts[0]}")

        assert missing == []

    def test_built_in_adapter_config_classes(self):
        missing = {}
        for impl in discover_implementations():
            if impl["source"] != "built-in":
                continue
            config_class = config_class_for_adapter(impl["adapter"])
            undescribed = _undescribed(config_class)
            if undescribed:
                missing[impl["adapter"]] = undescribed

        assert missing == {}
