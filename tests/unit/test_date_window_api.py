"""Unit tests for the date-window incremental API pipeline."""

import logging
from datetime import date, datetime

import pytest

from dlt_saga.pipelines.api.base import BaseApiPipeline
from dlt_saga.pipelines.api.date_window.config import DateWindowApiConfig
from dlt_saga.pipelines.api.date_window.pipeline import DateWindowApiPipeline
from dlt_saga.pipelines.date_window import DateWindowResolver

# ---------------------------------------------------------------------------
# Test doubles
# ---------------------------------------------------------------------------


class _FakeDestination:
    def __init__(self, max_value=None):
        self._max_value = max_value
        self.calls = []

    def get_max_column_value(self, table_id, column):
        self.calls.append((table_id, column))
        return self._max_value


class _Pipeline:
    dataset_name = "dlt_api"


class FakeDateWindowPipeline(DateWindowApiPipeline):
    """Bypasses BasePipeline.__init__; canned responses for _make_request."""

    def __init__(self, config_dict, responses=None, max_value=None):
        self.api_config = self._create_api_config(config_dict)
        self.logger = logging.getLogger("test")
        self.table_name = "events"
        self.destination_database = "proj"
        self.destination = _FakeDestination(max_value)
        self.pipeline = _Pipeline()
        self._responses = list(responses or [])
        self._call_count = 0
        self._calls = []

    def _make_request(self, url=None, query_params=None):
        # Snapshot the params actually used for this request.
        self._calls.append(dict(self.api_config.query_params or {}))
        resp = self._responses[self._call_count]
        self._call_count += 1
        return resp


def _base_cfg(**overrides):
    cfg = {
        "base_url": "https://api.example.com",
        "endpoint": "/events",
        "incremental_column": "created_at",
    }
    cfg.update(overrides)
    return cfg


# ---------------------------------------------------------------------------
# Config validation
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestDateWindowConfig:
    def test_defaults(self):
        cfg = DateWindowApiConfig(**_base_cfg())
        assert cfg.incremental is True
        assert cfg.overlap == 1
        assert cfg.window_end == "today"
        assert cfg.on_first_run == "error"
        assert cfg.date_format == "%Y-%m-%d"

    def test_incremental_column_required(self):
        with pytest.raises(ValueError, match="incremental_column is required"):
            DateWindowApiConfig(base_url="https://x.test", endpoint="/e")

    def test_negative_overlap_rejected(self):
        with pytest.raises(ValueError, match="overlap must be >= 0"):
            DateWindowApiConfig(**_base_cfg(overlap=-1))

    def test_bad_window_end_rejected(self):
        with pytest.raises(ValueError, match="window_end must be one of"):
            DateWindowApiConfig(**_base_cfg(window_end="tomorrow"))

    def test_bad_on_first_run_rejected(self):
        with pytest.raises(ValueError, match="on_first_run must be one of"):
            DateWindowApiConfig(**_base_cfg(on_first_run="whenever"))

    def test_overlap_zero_with_window_end_today_warns(self, caplog):
        # Silent-data-loss footgun: warn, don't fail.
        with caplog.at_level(logging.WARNING):
            DateWindowApiConfig(**_base_cfg(overlap=0, window_end="today"))
        assert any(
            "overlap=0 with window_end='today'" in r.message for r in caplog.records
        )

    def test_overlap_zero_with_window_end_yesterday_is_silent(self, caplog):
        # overlap=0 only loads complete days here — safe, no warning.
        with caplog.at_level(logging.WARNING):
            DateWindowApiConfig(**_base_cfg(overlap=0, window_end="yesterday"))
        assert not any("overlap=0" in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# Window resolution
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestResolveWindow:
    def test_override_wins(self):
        p = FakeDateWindowPipeline(
            _base_cfg(
                start_value_override="2024-03-01", end_value_override="2024-03-05"
            ),
            max_value="2024-06-01",
        )
        start, end = p.resolve_window()
        assert (start, end) == (date(2024, 3, 1), date(2024, 3, 5))
        # Watermark not consulted when an override is present
        assert p.destination.calls == []

    def test_watermark_with_default_overlap(self):
        p = FakeDateWindowPipeline(
            _base_cfg(window_end="yesterday"), max_value="2024-06-10"
        )
        start, _end = p.resolve_window()
        # overlap=1 -> reload just the watermark day
        assert start == date(2024, 6, 10)

    def test_watermark_with_multiday_overlap(self):
        p = FakeDateWindowPipeline(_base_cfg(overlap=3), max_value="2024-06-10")
        start, _end = p.resolve_window()
        assert start == date(2024, 6, 8)

    def test_overlap_one_reloads_watermark_day(self):
        # overlap=1 (default) is inclusive of the watermark day.
        p = FakeDateWindowPipeline(_base_cfg(overlap=1), max_value="2024-06-10")
        start, _end = p.resolve_window()
        assert start == date(2024, 6, 10)

    def test_overlap_zero_resumes_day_after_watermark(self):
        # overlap=0 re-fetches nothing: resume strictly after the watermark.
        p = FakeDateWindowPipeline(_base_cfg(overlap=0), max_value="2024-06-10")
        start, _end = p.resolve_window()
        assert start == date(2024, 6, 11)

    def test_watermark_accepts_datetime(self):
        p = FakeDateWindowPipeline(_base_cfg(), max_value=datetime(2024, 6, 10, 14, 30))
        start, _end = p.resolve_window()
        assert start == date(2024, 6, 10)

    def test_first_run_initial_value(self):
        p = FakeDateWindowPipeline(
            _base_cfg(initial_value="2024-01-01"), max_value=None
        )
        start, _end = p.resolve_window()
        assert start == date(2024, 1, 1)

    def test_first_run_error_by_default(self):
        p = FakeDateWindowPipeline(_base_cfg(), max_value=None)
        with pytest.raises(ValueError, match="no initial_value configured"):
            p.resolve_window()

    def test_first_run_today_policy(self):
        p = FakeDateWindowPipeline(_base_cfg(on_first_run="today"), max_value=None)
        start, end = p.resolve_window()
        assert start == end  # today..today

    def test_non_incremental_loads_full_range_from_initial_value(self):
        p = FakeDateWindowPipeline(
            _base_cfg(
                incremental=False,
                initial_value="2024-01-01",
                window_end="yesterday",
            ),
            max_value="2024-06-10",
        )
        start, end = p.resolve_window()
        assert start == date(2024, 1, 1)
        assert end > start  # whole range, not a single day
        # Watermark must not be consulted in non-incremental mode
        assert p.destination.calls == []

    def test_non_incremental_requires_initial_value(self):
        p = FakeDateWindowPipeline(_base_cfg(incremental=False), max_value=None)
        with pytest.raises(ValueError, match="reloads the full range"):
            p.resolve_window()

    def test_non_incremental_still_honors_override(self):
        p = FakeDateWindowPipeline(
            _base_cfg(
                incremental=False,
                start_value_override="2024-03-01",
                end_value_override="2024-03-05",
            ),
        )
        assert p.resolve_window() == (date(2024, 3, 1), date(2024, 3, 5))

    def test_window_end_today_vs_yesterday(self):
        today_p = FakeDateWindowPipeline(
            _base_cfg(initial_value="2024-01-01"), max_value=None
        )
        _s, end_today = today_p.resolve_window()
        yday_p = FakeDateWindowPipeline(
            _base_cfg(initial_value="2024-01-01", window_end="yesterday"),
            max_value=None,
        )
        _s2, end_yday = yday_p.resolve_window()
        assert (end_today - end_yday).days == 1

    def test_window_end_date_matches_resolved_end(self):
        p = FakeDateWindowPipeline(
            _base_cfg(window_end="yesterday"), max_value="2024-06-10"
        )
        _start, end = p.resolve_window()
        assert p.window_end_date() == end


# ---------------------------------------------------------------------------
# Fetch
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestFetchWindow:
    def test_single_window_injects_params(self):
        p = FakeDateWindowPipeline(
            _base_cfg(
                start_value_override="2024-03-01",
                end_value_override="2024-03-03",
                start_param="from",
                end_param="to",
            ),
            responses=[[{"id": 1}, {"id": 2}]],
        )
        resource, _desc = p.extract_data()[0]
        # Records stream lazily — the request fires only when the resource is read.
        assert p._calls == []
        rows = list(resource)
        # One request for the whole window
        assert len(p._calls) == 1
        assert p._calls[0] == {"from": "2024-03-01", "to": "2024-03-03"}
        assert [r["id"] for r in rows] == [1, 2]

    def test_end_param_exclusive_adds_a_day(self):
        p = FakeDateWindowPipeline(
            _base_cfg(
                start_value_override="2024-03-01",
                end_value_override="2024-03-03",
                start_param="from",
                end_param="to",
                end_param_inclusive=False,
            ),
            responses=[[]],
        )
        list(p.extract_data()[0][0])
        assert p._calls[0]["to"] == "2024-03-04"

    def test_per_period_requests_one_per_day(self):
        p = FakeDateWindowPipeline(
            _base_cfg(
                start_value_override="2024-03-01",
                end_value_override="2024-03-03",
                start_param="date",
                per_period_requests=True,
            ),
            responses=[[{"id": 1}], [{"id": 2}], [{"id": 3}]],
        )
        resource, _desc = p.extract_data()[0]
        rows = list(resource)
        assert [c["date"] for c in p._calls] == [
            "2024-03-01",
            "2024-03-02",
            "2024-03-03",
        ]
        assert [r["id"] for r in rows] == [1, 2, 3]

    def test_per_period_streams_lazily(self):
        # Pull one record and assert only the first day's request has fired —
        # proof the whole window isn't materialized up front.
        p = FakeDateWindowPipeline(
            _base_cfg(
                start_value_override="2024-03-01",
                end_value_override="2024-03-03",
                start_param="date",
                per_period_requests=True,
            ),
            responses=[[{"id": 1}], [{"id": 2}], [{"id": 3}]],
        )
        resource, _desc = p.extract_data()[0]
        gen = iter(resource)
        assert next(gen)["id"] == 1
        assert len(p._calls) == 1  # only day one fetched so far
        assert next(gen)["id"] == 2
        assert len(p._calls) == 2

    def test_preserves_other_query_params(self):
        p = FakeDateWindowPipeline(
            _base_cfg(
                start_value_override="2024-03-01",
                end_value_override="2024-03-01",
                start_param="from",
                end_param="to",
                query_params={"status": "active"},
            ),
            responses=[[]],
        )
        list(p.extract_data()[0][0])
        assert p._calls[0]["status"] == "active"

    def test_custom_date_format(self):
        p = FakeDateWindowPipeline(
            _base_cfg(
                start_value_override="2024-03-01",
                end_value_override="2024-03-01",
                start_param="from",
                date_format="%Y%m%d",
            ),
            responses=[[]],
        )
        list(p.extract_data()[0][0])
        assert p._calls[0]["from"] == "20240301"

    def test_missing_params_raises(self):
        p = FakeDateWindowPipeline(
            _base_cfg(
                start_value_override="2024-03-01", end_value_override="2024-03-01"
            ),
            responses=[[]],
        )
        with pytest.raises(ValueError, match="needs start_param and/or end_param"):
            p.extract_data()

    def test_empty_window_loads_nothing(self):
        # start (override) after end -> no request, empty resource
        p = FakeDateWindowPipeline(
            _base_cfg(
                start_value_override="2024-03-10",
                end_value_override="2024-03-01",
                start_param="from",
            ),
            responses=[[{"id": 1}]],
        )
        resources = p.extract_data()
        assert p._calls == []
        resource, _desc = resources[0]
        assert list(resource) == []


# ---------------------------------------------------------------------------
# DateWindowResolver mixin used standalone (transport-agnostic)
# ---------------------------------------------------------------------------


class _CustomClientPipeline(DateWindowResolver):
    """A non-API host: the resolver mixed into a plain object (no BaseApiPipeline)."""

    def __init__(self, cfg, max_value=None):
        self._cfg = cfg
        self.logger = logging.getLogger("test")
        self.table_name = "events"
        self.destination_database = "proj"
        self.destination = _FakeDestination(max_value)
        self.pipeline = _Pipeline()

    @property
    def window_config(self):
        return self._cfg


@pytest.mark.unit
class TestResolverMixinStandalone:
    def test_resolves_window_without_base_api_pipeline(self):
        # The mixin must not require BaseApiPipeline in the MRO.
        assert BaseApiPipeline not in _CustomClientPipeline.__mro__
        cfg = DateWindowApiConfig(
            base_url="https://api.example.com",
            endpoint="/events",
            incremental_column="created_at",
            overlap=2,
            window_end="yesterday",
        )
        p = _CustomClientPipeline(cfg, max_value=date(2024, 6, 10))
        start, _end = p.resolve_window()
        assert start == date(2024, 6, 9)  # overlap=2 -> watermark - 1
        assert p.destination.calls == [("proj.dlt_api.events", "created_at")]

    def test_iter_days_standalone(self):
        cfg = DateWindowApiConfig(
            base_url="https://api.example.com",
            endpoint="/events",
            incremental_column="created_at",
        )
        p = _CustomClientPipeline(cfg)
        days = list(p.iter_days(date(2024, 3, 1), date(2024, 3, 3)))
        assert days == [date(2024, 3, 1), date(2024, 3, 2), date(2024, 3, 3)]


# ---------------------------------------------------------------------------
# Custom _fetch_window override (e.g. report-body APIs)
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestFetchWindowOverride:
    def test_subclass_can_override_fetch_window(self):
        class ReportPipeline(FakeDateWindowPipeline):
            def _fetch_window(self, start, end):
                # No start_param/end_param needed — subclass owns the request.
                self.seen_window = (start, end)
                return [{"start": start.isoformat(), "end": end.isoformat()}]

        p = ReportPipeline(
            _base_cfg(
                start_value_override="2024-03-01", end_value_override="2024-03-05"
            ),
        )
        resources = p.extract_data()
        assert p.seen_window == (date(2024, 3, 1), date(2024, 3, 5))
        resource, _desc = resources[0]
        assert list(resource) == [{"start": "2024-03-01", "end": "2024-03-05"}]


# ---------------------------------------------------------------------------
# Load batches (load_batch_days)
# ---------------------------------------------------------------------------


def _target(write_disposition="merge", min_rows=None):
    from types import SimpleNamespace

    return SimpleNamespace(
        config=SimpleNamespace(write_disposition=write_disposition, min_rows=min_rows)
    )


def _batched_pipeline(cls=FakeDateWindowPipeline, target=None, **cfg):
    settings = {
        "start_value_override": "2024-03-01",
        "end_value_override": "2024-03-07",
        "start_param": "from",
        "end_param": "to",
        "load_batch_days": 3,
    }
    settings.update(cfg)
    responses = settings.pop("responses", None)
    pipeline = cls(_base_cfg(**settings), responses=responses)
    pipeline.target_writer = target or _target()
    return pipeline


@pytest.mark.unit
class TestLoadBatchesConfig:
    def test_unset_by_default(self):
        assert DateWindowApiConfig(**_base_cfg()).load_batch_days is None

    @pytest.mark.parametrize("value", [0, -5])
    def test_must_be_positive(self, value):
        with pytest.raises(ValueError, match="load_batch_days must be >= 1"):
            DateWindowApiConfig(**_base_cfg(load_batch_days=value))


@pytest.mark.unit
class TestLoadBatches:
    def test_unset_is_one_batch(self):
        p = FakeDateWindowPipeline(_base_cfg())
        window = (date(2024, 3, 1), date(2024, 3, 31))
        assert p.load_batches(*window) == [window]

    def test_window_is_split_oldest_first_with_a_shorter_last_batch(self):
        p = _batched_pipeline()
        assert p.load_batches(date(2024, 3, 1), date(2024, 3, 7)) == [
            (date(2024, 3, 1), date(2024, 3, 3)),
            (date(2024, 3, 4), date(2024, 3, 6)),
            (date(2024, 3, 7), date(2024, 3, 7)),
        ]

    def test_window_that_divides_evenly(self):
        p = _batched_pipeline()
        assert p.load_batches(date(2024, 3, 1), date(2024, 3, 6)) == [
            (date(2024, 3, 1), date(2024, 3, 3)),
            (date(2024, 3, 4), date(2024, 3, 6)),
        ]

    def test_window_shorter_than_a_batch_is_one_batch(self):
        p = _batched_pipeline()
        window = (date(2024, 3, 1), date(2024, 3, 2))
        assert p.load_batches(*window) == [window]

    @pytest.mark.parametrize("disposition", ["replace", "replace+historize"])
    def test_replace_is_rejected(self, disposition):
        p = _batched_pipeline(target=_target(write_disposition=disposition))
        with pytest.raises(ValueError, match="write_disposition replace"):
            p.load_batches(date(2024, 3, 1), date(2024, 3, 7))

    def test_min_rows_is_rejected(self):
        p = _batched_pipeline(target=_target(min_rows=1))
        with pytest.raises(ValueError, match="together with min_rows"):
            p.load_batches(date(2024, 3, 1), date(2024, 3, 7))

    def test_rejections_do_not_apply_without_load_batch_days(self):
        p = FakeDateWindowPipeline(_base_cfg())
        p.target_writer = _target(write_disposition="replace", min_rows=1)
        window = (date(2024, 3, 1), date(2024, 3, 7))
        assert p.load_batches(*window) == [window]


@pytest.mark.unit
class TestBatchedExtract:
    def test_one_resource_per_batch_with_its_own_window(self):
        p = _batched_pipeline(responses=[[{"id": 1}], [{"id": 2}], [{"id": 3}]])

        rows = [list(resource) for resource, _desc in p.extract_data()]

        assert rows == [[{"id": 1}], [{"id": 2}], [{"id": 3}]]
        assert p._calls == [
            {"from": "2024-03-01", "to": "2024-03-03"},
            {"from": "2024-03-04", "to": "2024-03-06"},
            {"from": "2024-03-07", "to": "2024-03-07"},
        ]

    def test_a_batch_is_fetched_only_after_the_one_before_it_is_consumed(self):
        class ReportPipeline(FakeDateWindowPipeline):
            fetched = None

            def _fetch_window(self, start, end):
                self.fetched = (self.fetched or []) + [(start, end)]
                return [{"start": start.isoformat()}]

        p = _batched_pipeline(cls=ReportPipeline)
        pairs = iter(p.extract_data())

        first, _desc = next(pairs)
        assert p.fetched == [(date(2024, 3, 1), date(2024, 3, 3))]
        assert list(first) == [{"start": "2024-03-01"}]
        assert len(p.fetched) == 1  # the next batch waits to be asked for

        next(pairs)
        assert p.fetched[1] == (date(2024, 3, 4), date(2024, 3, 6))

    def test_composes_with_per_period_requests(self):
        p = _batched_pipeline(
            end_value_override="2024-03-04",
            start_param="date",
            end_param=None,
            per_period_requests=True,
            responses=[[{"id": n}] for n in range(1, 5)],
        )

        rows = [list(resource) for resource, _desc in p.extract_data()]

        assert [len(batch) for batch in rows] == [3, 1]
        assert [c["date"] for c in p._calls] == [
            "2024-03-01",
            "2024-03-02",
            "2024-03-03",
            "2024-03-04",
        ]

    def test_window_within_one_batch_stays_a_single_eager_resource(self):
        p = _batched_pipeline(end_value_override="2024-03-02", responses=[[{"id": 1}]])

        resources = p.extract_data()

        assert len(resources) == 1
        assert list(resources[0][0]) == [{"id": 1}]

    def test_misconfigured_batching_fails_before_any_request(self):
        p = _batched_pipeline(target=_target(write_disposition="replace"))
        with pytest.raises(ValueError, match="write_disposition replace"):
            p.extract_data()
        assert p._calls == []

    def test_each_batch_is_logged_when_started_and_when_committed(self, caplog):
        p = _batched_pipeline(
            end_value_override="2024-03-06", responses=[[{"id": 1}], [{"id": 2}]]
        )

        with caplog.at_level(logging.INFO, logger="test"):
            pairs = iter(p.extract_data())
            list(next(pairs)[0])
            committed_early = [m for m in caplog.messages if "committed" in m]
            list(next(pairs)[0])
            assert next(pairs, None) is None

        assert committed_early == []
        assert [m for m in caplog.messages if "Load batch" in m] == [
            "Load batch 1/2: 2024-03-01 -> 2024-03-03",
            "Load batch 1/2 committed: 2024-03-01 -> 2024-03-03",
            "Load batch 2/2: 2024-03-04 -> 2024-03-06",
            "Load batch 2/2 committed: 2024-03-04 -> 2024-03-06",
        ]


# ---------------------------------------------------------------------------
# Custom-client hosts: window_resources and the unbatched-window warning
# ---------------------------------------------------------------------------


class _LoaderBase:
    """Stands in for BasePipeline: loads a resource by draining it."""

    def _process_resource_data(self, resource, description):
        self.loaded.append(list(resource))
        return {}, []


class _ClientHost(DateWindowResolver, _LoaderBase):
    """A non-API host that loads its window through window_resources()."""

    def __init__(self, target=None, **cfg):
        settings = {
            "start_value_override": "2024-03-01",
            "end_value_override": "2024-03-07",
        }
        settings.update(cfg)
        self._cfg = DateWindowApiConfig(**_base_cfg(**settings))
        self.logger = logging.getLogger("test")
        self.table_name = "events"
        self.target_writer = target or _target()
        self.fetched = []
        self.loaded = []

    @property
    def window_config(self):
        return self._cfg

    def extract_data(self):
        return self.window_resources()

    def _fetch_window(self, start, end):
        self.fetched.append((start, end))
        return [{"day": day} for day in self.iter_days(start, end)]

    def _resource(self, records):
        return iter(records), "Data from the client"

    def load(self):
        """What BasePipeline.run does with the pairs."""
        for resource, description in self.extract_data():
            self._process_resource_data(resource, description)


class _OneLoadHost(_ClientHost):
    """Resolves the window itself and loads it without splitting it."""

    def extract_data(self):
        start, end = self.resolve_window()
        return [self._resource(self._fetch_window(start, end))]


class _OwnBatchingHost(_ClientHost):
    """Splits the window itself with load_batches."""

    def extract_data(self):
        start, end = self.resolve_window()
        for batch_start, batch_end in self.load_batches(start, end):
            yield self._resource(self._fetch_window(batch_start, batch_end))


def _warnings(caplog):
    return [r for r in caplog.records if r.levelno == logging.WARNING]


@pytest.mark.unit
class TestWindowResourcesOnCustomClient:
    def test_batches_without_base_api_pipeline(self):
        host = _ClientHost(load_batch_days=3)

        host.load()

        assert host.fetched == [
            (date(2024, 3, 1), date(2024, 3, 3)),
            (date(2024, 3, 4), date(2024, 3, 6)),
            (date(2024, 3, 7), date(2024, 3, 7)),
        ]
        assert [len(rows) for rows in host.loaded] == [3, 3, 1]

    def test_unset_is_one_load_of_the_whole_window(self):
        host = _ClientHost()

        host.load()

        assert host.fetched == [(date(2024, 3, 1), date(2024, 3, 7))]

    def test_empty_window_loads_nothing(self):
        host = _ClientHost(
            start_value_override="2024-03-08", end_value_override="2024-03-07"
        )

        host.load()

        assert host.fetched == []
        assert host.loaded == [[]]


@pytest.mark.unit
class TestUnbatchedWindowWarning:
    def test_warns_once_before_the_load_when_the_window_is_not_split(self, caplog):
        host = _OneLoadHost(load_batch_days=3)

        with caplog.at_level(logging.WARNING, logger="test"):
            host.load()

        assert len(_warnings(caplog)) == 1
        assert "load_batch_days is set on 'events'" in caplog.text
        assert host.fetched == [(date(2024, 3, 1), date(2024, 3, 7))]

    @pytest.mark.parametrize("host_class", [_ClientHost, _OwnBatchingHost])
    def test_silent_when_the_window_is_split(self, host_class, caplog):
        host = host_class(load_batch_days=3)

        with caplog.at_level(logging.WARNING, logger="test"):
            host.load()

        assert _warnings(caplog) == []
        assert len(host.fetched) == 3

    def test_silent_without_load_batch_days(self, caplog):
        host = _OneLoadHost()

        with caplog.at_level(logging.WARNING, logger="test"):
            host.load()

        assert _warnings(caplog) == []

    def test_silent_for_an_empty_window(self, caplog):
        host = _OneLoadHost(
            load_batch_days=3,
            start_value_override="2024-03-08",
            end_value_override="2024-03-07",
        )

        with caplog.at_level(logging.WARNING, logger="test"):
            host.load()

        assert _warnings(caplog) == []
