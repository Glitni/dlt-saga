"""Unit tests for describing where the running code came from."""

import json
import shutil
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest

from dlt_saga.utility import provenance

pytestmark = pytest.mark.unit


class _FakeDistribution:
    def __init__(self, version: str, direct_url: dict | None):
        self.version = version
        self._direct_url = direct_url

    def read_text(self, name: str):
        if name == "direct_url.json" and self._direct_url is not None:
            return json.dumps(self._direct_url)
        return None


def _describe(direct_url: dict | None) -> str:
    with patch.object(
        provenance, "distribution", return_value=_FakeDistribution("1.2.3", direct_url)
    ):
        return provenance.describe_distribution("some-dist")


@pytest.fixture(autouse=True)
def _clear_caches():
    provenance.describe_git_checkout.cache_clear()
    yield
    provenance.describe_git_checkout.cache_clear()


class TestDescribeDistribution:
    def test_index_install_is_its_version(self):
        assert _describe(None) == "1.2.3"

    def test_git_install_names_the_commit_not_the_url(self):
        described = _describe(
            {
                "url": "https://token@example.com/org/repo.git",
                "vcs_info": {"vcs": "git", "commit_id": "0123456789abcdef0123"},
            }
        )
        assert described == "1.2.3, git 0123456789ab"
        assert "token" not in described

    def test_editable_install_adds_the_checkout(self, tmp_path):
        with patch.object(
            provenance, "describe_git_checkout", return_value="git abc"
        ) as git:
            described = _describe(
                {"url": tmp_path.as_uri(), "dir_info": {"editable": True}}
            )
        assert described == "1.2.3, editable, git abc"
        assert git.call_args.args[0] == tmp_path

    def test_non_editable_directory_build_is_not_described_by_git(self, tmp_path):
        with patch.object(provenance, "describe_git_checkout") as git:
            described = _describe({"url": tmp_path.as_uri(), "dir_info": {}})
        assert described == "1.2.3, local directory"
        git.assert_not_called()

    def test_missing_distribution(self):
        assert provenance.describe_distribution("no-such-dist-xyz") == "not installed"


@pytest.mark.skipif(shutil.which("git") is None, reason="git not available")
class TestDescribeGitCheckout:
    @staticmethod
    def _git(path: Path, *args: str) -> None:
        subprocess.run(
            ["git", "-C", str(path), *args],
            check=True,
            capture_output=True,
        )

    def _commit_repo(self, path: Path) -> None:
        self._git(path, "init", "-q")
        (path / "pkg").mkdir()
        (path / "pkg" / "pipeline.py").write_text("x = 1\n")
        (path / "other.txt").write_text("a\n")
        self._git(path, "add", ".")
        self._git(
            path,
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "commit",
            "-qm",
            "init",
        )

    def test_clean_and_changed(self, tmp_path):
        self._commit_repo(tmp_path)
        clean = provenance.describe_git_checkout(tmp_path / "pkg")
        assert clean is not None and clean.startswith("git ")
        assert "uncommitted" not in clean

        provenance.describe_git_checkout.cache_clear()
        (tmp_path / "pkg" / "pipeline.py").write_text("x = 2\n")
        assert provenance.describe_git_checkout(tmp_path / "pkg") == (
            f"{clean} with uncommitted changes"
        )

    def test_changes_outside_the_path_are_not_counted(self, tmp_path):
        self._commit_repo(tmp_path)
        (tmp_path / "other.txt").write_text("b\n")
        described = provenance.describe_git_checkout(tmp_path / "pkg")
        assert described is not None and "uncommitted" not in described

    def test_outside_a_checkout(self, tmp_path):
        assert provenance.describe_git_checkout(tmp_path) is None


def test_log_header_names_the_command_and_build(monkeypatch, caplog):
    from dlt_saga import cli
    from dlt_saga.utility.cli.logging import FILE_ONLY

    monkeypatch.setattr(
        "sys.argv", ["saga.exe", "ingest", "--select", "tag:daily group:x"]
    )
    with (
        patch.object(provenance, "describe_distribution", return_value="1.2.3"),
        caplog.at_level("INFO", logger="dlt_saga.cli"),
    ):
        cli._log_invocation()

    command, build = caplog.records
    assert command.getMessage() == "Command: saga ingest --select 'tag:daily group:x'"
    assert build.getMessage() == "dlt-saga 1.2.3"
    assert all(r.file_only == FILE_ONLY["file_only"] for r in caplog.records)


class TestEntryPointSource:
    def test_names_the_distribution(self, caplog):
        from types import SimpleNamespace

        from dlt_saga.pipelines import registry

        ep = SimpleNamespace(dist=SimpleNamespace(name="acme-saga"))
        with (
            caplog.at_level("DEBUG", logger="dlt_saga.pipelines.registry"),
            patch.object(provenance, "describe_installed", return_value="2.0.0"),
        ):
            assert registry._entry_point_source(ep) == " (acme-saga 2.0.0)"

    def test_skipped_without_debug_logging(self, caplog):
        from types import SimpleNamespace

        from dlt_saga.pipelines import registry

        ep = SimpleNamespace(dist=SimpleNamespace(name="acme-saga"))
        with (
            caplog.at_level("INFO", logger="dlt_saga.pipelines.registry"),
            patch.object(provenance, "describe_installed") as describe,
        ):
            assert registry._entry_point_source(ep) == ""
        describe.assert_not_called()
