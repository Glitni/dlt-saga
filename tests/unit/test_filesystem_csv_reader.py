"""Unit tests for the DuckDB CSV reader route in the filesystem client."""

import pytest

from dlt_saga.pipelines.filesystem.client import FilesystemClient
from dlt_saga.pipelines.filesystem.config import FilesystemConfig


def _client(path, **config) -> FilesystemClient:
    return FilesystemClient(
        FilesystemConfig(
            filesystem_type="file",
            bucket_name=str(path),
            file_glob="*.csv",
            file_type="csv",
            **config,
        )
    )


@pytest.mark.unit
class TestReadCsv:
    def test_reads_local_files_through_duckdb(self, tmp_path):
        (tmp_path / "feed.csv").write_text("id,name\n1,a\n2,b\n", encoding="utf-8")
        assert list(_client(tmp_path).read_csv()) == [
            {"id": 1, "name": "a"},
            {"id": 2, "name": "b"},
        ]

    def test_rows_are_typed_by_duckdb(self, tmp_path):
        (tmp_path / "feed.csv").write_text(
            "id,name,day\n1,a,2026-01-02\n2,,\n", encoding="utf-8"
        )
        first, second = list(_client(tmp_path).read_csv())
        assert first["id"] == 1
        assert first["name"] == "a"
        assert str(first["day"]) == "2026-01-02"
        assert second == {"id": 2, "name": None, "day": None}

    def test_separator_is_passed_to_duckdb(self, tmp_path):
        (tmp_path / "feed.csv").write_text("a;b\n1;2\n", encoding="utf-8")
        rows = list(_client(tmp_path, csv_separator=";").read_csv())
        assert rows == [{"a": 1, "b": 2}]

    def test_files_keep_their_own_columns(self, tmp_path):
        (tmp_path / "a.csv").write_text("x\n1\n", encoding="utf-8")
        (tmp_path / "b.csv").write_text("y\n2\n", encoding="utf-8")
        rows = list(_client(tmp_path).read_csv())
        assert sorted(rows, key=str) == [{"x": 1}, {"y": 2}]

    def test_chunk_size_is_accepted(self, tmp_path):
        (tmp_path / "feed.csv").write_text("n\n1\n2\n3\n", encoding="utf-8")
        rows = list(_client(tmp_path).read_csv(chunk_size=2))
        assert [row["n"] for row in rows] == [1, 2, 3]
