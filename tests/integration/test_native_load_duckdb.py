"""NativeLoadPipeline and its state log running together on real DuckDB.

The unit tests mock the state manager under the pipeline, and the state tests
call the manager directly, so neither sees whether the files discovery
considers new are the ones the log says are not loaded. These run whole
pipeline runs against the real log, with a listing over a local directory and
a minimal chunk load. The chunk SQL here is only a stand-in: what each
warehouse does with a chunk is covered by its own tests.
"""

from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator, List, Optional, Union
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dlt_saga.destinations.base import NativeLoadResult, NativeLoadSpec
from dlt_saga.destinations.duckdb.config import DuckDBDestinationConfig
from dlt_saga.destinations.duckdb.destination import DuckDBDestination
from dlt_saga.historize.config import HistorizeConfig
from dlt_saga.historize.runner import HistorizeRunner
from dlt_saga.pipelines.native_load.pipeline import NativeLoadPipeline
from dlt_saga.pipelines.native_load.storage.base import StorageClient, StorageObject
from dlt_saga.pipelines.native_load.storage.matching import (
    PatternMatcher,
    relative_path,
)
from dlt_saga.utility.cli.context import set_execution_context

_BUCKET_URI = "gs://bucket/"
_SCHEMA = "nl"
_TABLE = "events"
_PIPELINE = "test__events"


class _LocalBucket(StorageClient):
    """A directory listed as a bucket, with generations set by the test."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.generations: dict = {}

    def write(self, name: str, rows: List[dict]) -> None:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), path)

    def local_path(self, uri: str) -> str:
        return (self.root / uri[len(_BUCKET_URI) :]).as_posix()

    def list_files(
        self,
        uri: str,
        pattern: Union[str, List[str]],
        start_offset: Optional[str] = None,
    ) -> Iterator[StorageObject]:
        prefix = uri[len(_BUCKET_URI) :]
        matcher = PatternMatcher(pattern)
        names = sorted(
            p.relative_to(self.root).as_posix()
            for p in self.root.rglob("*")
            if p.is_file()
        )
        for name in names:
            if not name.startswith(prefix):
                continue
            if start_offset and name < start_offset:
                continue
            if not matcher.matches(relative_path(name, prefix)):
                continue
            yield StorageObject(
                name=name,
                full_uri=_BUCKET_URI + name,
                size=(self.root / name).stat().st_size,
                generation=self.generations.get(name, 1),
                updated=None,
            )


class _NativeLoadDuckDB(DuckDBDestination):
    """DuckDB with the least chunk load that lets a native_load run complete."""

    def __init__(self, config: DuckDBDestinationConfig, bucket: _LocalBucket) -> None:
        super().__init__(config)
        self._bucket = bucket
        self.failing_uris: set = set()

    def supports_native_load(self) -> bool:
        return True

    def supported_native_load_uri_schemes(self) -> set:
        return {"gs"}

    def native_load_file_name_expr(self) -> str:
        return "filename"

    def native_load_chunk(self, spec: NativeLoadSpec) -> NativeLoadResult:
        failing = self.failing_uris.intersection(spec.source_uris)
        if failing:
            raise RuntimeError(f"cannot read {sorted(failing)}")

        paths = ", ".join(
            f"'{self._bucket.local_path(uri)}'" for uri in spec.source_uris
        )
        derived = ", ".join(
            f"{c.sql_expr} AS {self.quote_identifier(c.name)}"
            for c in spec.derived_columns
        )
        select = f"SELECT *, {derived} FROM read_parquet([{paths}])"
        target = self.get_full_table_id(spec.target_schema, spec.target_table)
        if spec.target_exists:
            sql = f"INSERT INTO {target} BY NAME {select}"
        elif spec.write_disposition == "replace":
            sql = f"CREATE OR REPLACE TABLE {target} AS {select}"
        else:
            sql = f"CREATE TABLE {target} AS {select}"
        rows_loaded = self.execute_dml(sql, spec.target_schema)
        return NativeLoadResult(rows_loaded=rows_loaded, job_id="local")


@pytest.fixture
def bucket(tmp_path) -> _LocalBucket:
    return _LocalBucket(tmp_path)


@pytest.fixture
def destination(bucket):
    dest = _NativeLoadDuckDB(
        DuckDBDestinationConfig(
            project_id="test",
            location="local",
            schema_name=_SCHEMA,
            database_path=":memory:",
        ),
        bucket,
    )
    yield dest
    dest.close()


def _rows(name: str) -> List[dict]:
    """Two rows that say which file they came from."""
    return [{"id": 1, "file": name}, {"id": 2, "file": name}]


def _run(destination, bucket, full_refresh: bool = False, **config) -> int:
    """Run the pipeline once, as a new process would; return the rows loaded."""
    pipeline_config = {
        "pipeline_name": _PIPELINE,
        "table_name": _TABLE,
        "schema_name": _SCHEMA,
        "source_uri": _BUCKET_URI + "data/",
        "file_type": "parquet",
        "write_disposition": "append",
        "incremental": True,
        "include_file_metadata": False,
        **config,
    }
    set_execution_context(None, full_refresh=full_refresh)
    with (
        patch(
            "dlt_saga.destinations.factory.DestinationFactory.create_from_context",
            return_value=destination,
        ),
        patch(
            "dlt_saga.pipelines.native_load.pipeline.get_storage_client",
            return_value=bucket,
        ),
    ):
        pipeline = NativeLoadPipeline(pipeline_config)
    (load_info,) = pipeline.run()
    return load_info["row_counts"].get(_TABLE, 0)


def _rows_per_file(destination) -> Counter:
    rows = destination.execute_sql(
        f'SELECT file, COUNT(*) AS n FROM "{_SCHEMA}"."{_TABLE}" GROUP BY file'
    )
    return Counter({row.file: row.n for row in rows})


class TestFlatModeAcrossRuns:
    def test_loaded_files_are_not_loaded_again(self, destination, bucket):
        bucket.write("data/a.parquet", _rows("a"))
        bucket.write("data/b.parquet", _rows("b"))

        assert _run(destination, bucket) == 4
        assert _run(destination, bucket) == 0

        bucket.write("data/c.parquet", _rows("c"))
        assert _run(destination, bucket) == 2
        assert _rows_per_file(destination) == {"a": 2, "b": 2, "c": 2}

    def test_failed_chunk_is_retried_and_loaded_chunks_are_not(
        self, destination, bucket
    ):
        for name in ("a", "b", "c"):
            bucket.write(f"data/{name}.parquet", _rows(name))
        destination.failing_uris = {_BUCKET_URI + "data/b.parquet"}

        with pytest.raises(RuntimeError, match="cannot read"):
            _run(destination, bucket, load_batch_size=1)
        assert _rows_per_file(destination) == {"a": 2}

        destination.failing_uris = set()
        assert _run(destination, bucket, load_batch_size=1) == 4
        assert _rows_per_file(destination) == {"a": 2, "b": 2, "c": 2}

    def test_overwritten_file_is_loaded_again(self, destination, bucket):
        bucket.write("data/a.parquet", _rows("a"))
        bucket.write("data/b.parquet", _rows("b"))
        assert _run(destination, bucket) == 4

        bucket.write("data/a.parquet", _rows("a, rewritten"))
        bucket.generations["data/a.parquet"] = 2

        assert _run(destination, bucket) == 2
        assert _rows_per_file(destination) == {"a": 2, "b": 2, "a, rewritten": 2}

    def test_full_refresh_reloads_every_file_once(self, destination, bucket):
        bucket.write("data/a.parquet", _rows("a"))
        bucket.write("data/b.parquet", _rows("b"))
        assert _run(destination, bucket) == 4

        assert _run(destination, bucket, full_refresh=True) == 4
        assert _rows_per_file(destination) == {"a": 2, "b": 2}
        assert _run(destination, bucket) == 0

    def test_without_incremental_every_run_loads_every_file(self, destination, bucket):
        bucket.write("data/a.parquet", _rows("a"))

        assert _run(destination, bucket, incremental=False) == 2
        assert _run(destination, bucket, incremental=False) == 2
        assert _rows_per_file(destination) == {"a": 4}


class TestReplace:
    def test_each_run_leaves_one_copy_of_every_chunk(self, destination, bucket):
        bucket.write("data/a.parquet", _rows("a"))
        bucket.write("data/b.parquet", _rows("b"))
        config = {
            "write_disposition": "replace",
            "incremental": False,
            "load_batch_size": 1,
        }

        assert _run(destination, bucket, **config) == 4
        assert _run(destination, bucket, **config) == 4
        assert _rows_per_file(destination) == {"a": 2, "b": 2}


class TestDateModeAcrossRuns:
    _CONFIG = {
        "filename_date_regex": r"events_(\d{8})",
        "filename_date_format": "%Y%m%d",
        "date_lookback_days": 2,
    }

    def test_files_before_the_lookback_window_are_not_loaded_again(
        self, destination, bucket
    ):
        # The second run reads only the log rows inside the lookback window,
        # so it must not list the files before it either.
        for day in range(1, 6):
            name = f"events_2026010{day}"
            bucket.write(f"data/{name}.parquet", _rows(name))

        assert _run(destination, bucket, **self._CONFIG) == 10
        assert _run(destination, bucket, **self._CONFIG) == 0

    def test_late_file_inside_the_lookback_window_is_loaded(self, destination, bucket):
        for day in range(1, 6):
            name = f"events_2026010{day}"
            bucket.write(f"data/{name}.parquet", _rows(name))
        assert _run(destination, bucket, **self._CONFIG) == 10

        bucket.write("data/events_20260104_late.parquet", _rows("late"))
        bucket.write("data/events_20260106.parquet", _rows("events_20260106"))

        assert _run(destination, bucket, **self._CONFIG) == 4
        loaded = _rows_per_file(destination)
        assert loaded["late"] == 2
        assert loaded["events_20260106"] == 2
        assert set(loaded.values()) == {2}

    def test_hourly_partitions_inside_the_window_are_not_loaded_again(
        self, destination, bucket
    ):
        # The partition walk lists whole days, so the log rows read must go
        # back to the start of the first day too, also when the cursor carries
        # a later hour than a file on that day.
        today = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        hours = [
            today - timedelta(days=2),
            today - timedelta(days=1, hours=-7),
            today + timedelta(hours=5),
        ]
        for hour in hours:
            folder = hour.strftime("%Y-%m-%d/%H")
            bucket.write(f"data/{folder}/part.parquet", _rows(folder))
        config = {
            "filename_date_regex": r"/(\d{4}-\d{2}-\d{2}/\d{2})/",
            "filename_date_format": "%Y-%m-%d/%H",
            "partition_prefix_pattern": "{year}-{month}-{day}/{hour}/",
            "initial_value": hours[0].strftime("%Y-%m-%d/%H"),
            "date_lookback_days": 2,
        }

        assert _run(destination, bucket, **config) == 6
        assert _run(destination, bucket, **config) == 0


class TestHistorizeOnTop:
    def test_each_run_is_one_snapshot(self, destination, bucket):
        config = {"write_disposition": "append+historize", "primary_key": ["id"]}
        bucket.write(
            "data/first.parquet",
            [{"id": 1, "city": "Oslo"}, {"id": 2, "city": "Bergen"}],
        )
        assert _run(destination, bucket, **config) == 2
        bucket.write(
            "data/second.parquet",
            [{"id": 1, "city": "Tromsø"}, {"id": 2, "city": "Bergen"}],
        )
        assert _run(destination, bucket, **config) == 2

        HistorizeRunner(
            pipeline_name=_PIPELINE,
            historize_config=HistorizeConfig(primary_key=["id"]),
            destination=destination,
            database="test",
            schema=_SCHEMA,
            source_table_name=_TABLE,
            target_table_name=f"{_TABLE}_historized",
            config_dict=config,
            full_refresh=True,
        ).run()

        versions = destination.execute_sql(
            f'SELECT id, city, _dlt_valid_to IS NULL AS open FROM "{_SCHEMA}".'
            f'"{_TABLE}_historized" ORDER BY id, _dlt_valid_from'
        )
        assert [(v.id, v.city, v.open) for v in versions] == [
            (1, "Oslo", False),
            (1, "Tromsø", True),
            (2, "Bergen", True),
        ]
