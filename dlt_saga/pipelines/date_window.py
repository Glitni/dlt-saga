"""Transport-agnostic date-window incremental loading.

The window bookkeeping that makes a date-range ingest idempotent — resume from
the warehouse high-water mark, re-fetch a small overlap, seed the first run,
honour backfill overrides — has nothing to do with *how* rows are fetched. This
module provides both halves of that, transport-free:

- :class:`DateWindowConfig`: the config fields the resolver reads.
- :class:`DateWindowResolver`: a mixin that resolves the ``[start, end]`` window
  and turns it into the resources to load, one per batch.

Both are reused by REST API pipelines (``dlt_saga.pipelines.api.date_window``,
over ``BaseApiPipeline``) and can be mixed into custom-client pipelines (a plain
``BasePipeline`` with its own SDK/HTTP/DB client).
"""

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Callable, Iterable, Iterator, List, Optional, Tuple
from zoneinfo import ZoneInfo

from dlt_saga.pipelines.base_config import BaseConfig
from dlt_saga.pipelines.watermark import read_destination_watermark

logger = logging.getLogger(__name__)

_WINDOW_END_VALUES = ("today", "yesterday")
_ON_FIRST_RUN_VALUES = ("error", "today", "yesterday")


@dataclass
class DateWindowConfig(BaseConfig):
    """Transport-agnostic configuration for date-window incremental loading.

    Carries the fields :class:`DateWindowResolver` needs — independent of how rows
    are fetched. Combine it with a transport config to build a concrete config
    (e.g. ``DateWindowApiConfig(DateWindowConfig, ApiConfig)``), or inherit it
    directly for a custom-client pipeline. ``incremental_column`` / ``initial_value``
    / ``start_value_override`` / ``end_value_override`` are inherited from
    ``BaseConfig``; ``incremental`` defaults to ``True`` since that is the point.

    Note on write disposition: ``overlap`` deliberately re-fetches already-loaded
    days to catch late/corrected rows, so each run re-emits those rows. Pair the
    date-window adapter with ``merge`` (delete-insert on the date column),
    ``scd2``, or ``+historize`` so the re-fetched rows reconcile instead of
    accumulating. With plain ``append`` the overlap days duplicate on every run.
    """

    incremental: bool = field(
        default=True,
        metadata={
            "description": "Enable incremental date-window loading. Defaults to True."
        },
    )

    overlap: int = field(
        default=1,
        metadata={
            "description": (
                "Number of already-loaded days to re-fetch on each run, to catch "
                "late-arriving or corrected data: 0 = none (resume the day after the "
                "watermark); 1 = re-fetch the watermark day itself (inclusive, the "
                "default); N = re-fetch the watermark day plus the N-1 days before it."
            )
        },
    )

    timezone: str = field(
        default="UTC",
        metadata={
            "description": "IANA timezone used to compute 'today'/'yesterday' (e.g. 'Europe/Oslo'). Must match how the source and the warehouse interpret dates."
        },
    )

    window_end: str = field(
        default="today",
        metadata={
            "description": "Upper bound of the window: 'today' (include the current, possibly partial, day) or 'yesterday' (only complete days).",
            "enum": list(_WINDOW_END_VALUES),
        },
    )

    on_first_run: str = field(
        default="error",
        metadata={
            "description": (
                "Behaviour on the first run when no watermark exists and no "
                "initial_value is set: 'error' (fail loud — recommended), 'today', "
                "or 'yesterday'."
            ),
            "enum": list(_ON_FIRST_RUN_VALUES),
        },
    )

    load_batch_days: Optional[int] = field(
        default=None,
        metadata={
            "description": (
                "Load the window in consecutive batches of at most this many "
                "days, oldest first, each loaded and committed before the next "
                "is fetched. Unset (default): the whole window is one load. "
                "Set it for long first runs and backfills, so a failure keeps "
                "the batches already loaded and the next incremental run "
                "resumes from them. Not with write_disposition replace or "
                "min_rows."
            ),
            "minimum": 1,
        },
    )

    def __post_init__(self):
        """Validate configuration after initialization."""
        super().__post_init__()

        if self.overlap < 0:
            raise ValueError(f"overlap must be >= 0, got {self.overlap}")
        if self.load_batch_days is not None and self.load_batch_days < 1:
            raise ValueError(
                f"load_batch_days must be >= 1, got {self.load_batch_days}"
            )
        if self.window_end not in _WINDOW_END_VALUES:
            raise ValueError(
                f"window_end must be one of {_WINDOW_END_VALUES}, got '{self.window_end}'"
            )
        if self.on_first_run not in _ON_FIRST_RUN_VALUES:
            raise ValueError(
                f"on_first_run must be one of {_ON_FIRST_RUN_VALUES}, got '{self.on_first_run}'"
            )

        # overlap=0 resumes the day *after* the watermark. With window_end=today
        # the watermark day was only partially loaded (up to the previous run),
        # so rows arriving later that same day are never picked up — silent data
        # loss. overlap=0 is only safe with window_end=yesterday (complete days).
        if self.incremental and self.overlap == 0 and self.window_end == "today":
            logger.warning(
                "overlap=0 with window_end='today' can silently drop rows: the "
                "watermark day is only partially loaded, and resuming the day "
                "after it skips rows that arrive later the same day. Use overlap "
                ">= 1 to re-fetch the watermark day, or window_end='yesterday' to "
                "only load complete days."
            )


class DateWindowResolver:
    """Mixin: resolve an idempotent ``[start, end]`` date window from the warehouse.

    Mix into any ``BasePipeline`` subclass and return :meth:`window_resources`
    from ``extract_data``: it resolves the window, splits it per
    ``load_batch_days`` and yields one resource per batch. For that the host
    implements ``_fetch_window(start, end)`` (the records of one window) and
    ``_resource(records)`` (the ``(resource, description)`` pair to load). A host
    that calls :meth:`resolve_window` itself must split the window with
    :meth:`load_batches`, or ``load_batch_days`` is ignored (and warned about).

    The host must also provide:

    - a :attr:`window_config` property returning an object that carries the
      date-window fields (``overlap``, ``timezone``, ``window_end``,
      ``on_first_run``, ``incremental``, ``incremental_column``, ``initial_value``,
      ``start_value_override``, ``end_value_override``) — e.g.
      :class:`DateWindowApiConfig`;
    - the standard ``BasePipeline`` attributes ``destination``,
      ``destination_database``, ``pipeline``, ``table_name`` and ``logger``.

    Granularity is days, covering the overwhelming majority of date-windowed
    sources. For a different period (e.g. ISO weeks) override
    :meth:`resolve_window` / :meth:`iter_days`.
    """

    # Provided by the host BasePipeline (declared for type-checkers; the mixin
    # never sets them).
    destination: Any
    destination_database: str
    pipeline: Any
    table_name: str
    target_writer: Any
    logger: Any

    # Implemented by the host for :meth:`window_resources` (declared, not
    # defined, so a stub never shadows a host's base class).
    _fetch_window: Callable[[date, date], Iterable[Any]]
    _resource: Callable[[Iterable[Any]], Tuple[Any, str]]

    # Set when a resolved window still has to be split by load_batches.
    _window_awaiting_batches: bool = False

    @property
    def window_config(self) -> Any:
        raise NotImplementedError(
            "DateWindowResolver hosts must provide a `window_config` property "
            "returning the pipeline's date-window config."
        )

    def _get_watermark(self) -> Optional[Any]:
        """Return ``MAX(incremental_column)`` from the destination, or ``None``.

        ``None`` means the table doesn't exist yet or is empty — i.e. the first
        run. The destination is the source of truth for the high-water mark, so a
        missed or failed run is caught up on the next run with no gaps.

        The destination read distinguishes a missing table (returns ``None``,
        first run) from an infrastructure error (raises). We do NOT swallow the
        latter: treating a permission/network error as "first run" would silently
        re-scan the entire date range on every failed run.
        """
        return read_destination_watermark(
            self.destination,
            self.destination_database,
            self.pipeline.dataset_name,
            self.table_name,
            self.window_config.incremental_column,
        )

    def _watermark_date(self) -> Optional[date]:
        """The watermark coerced to a ``date`` (``None`` on the first run)."""
        raw = self._get_watermark()
        if raw is None:
            return None
        return self._to_date(raw)

    def _today(self) -> date:
        """Today in the configured timezone."""
        return datetime.now(ZoneInfo(self.window_config.timezone)).date()

    def window_end_date(self) -> date:
        """The scheduled end of this run's window: today or yesterday, per
        ``window_end``, in the configured timezone.

        Exposed for stamping rows the window doesn't cover (e.g. a full-dump
        table loaded alongside windowed ones) with the same run date, without
        re-deriving it. Ignores ``end_value_override``; that applies only to an
        explicit backfill in :meth:`resolve_window`.
        """
        today = self._today()
        if self.window_config.window_end == "today":
            return today
        return today - timedelta(days=1)

    def resolve_window(self) -> Tuple[date, date]:
        """Resolve the ``[start, end]`` date window to load this run.

        See :meth:`_resolve_window_bounds` for the precedence. A non-empty
        window under ``load_batch_days`` is remembered until :meth:`load_batches`
        splits it, so a host that loads it in one go is warned about.
        """
        start, end = self._resolve_window_bounds()
        self._window_awaiting_batches = (
            bool(getattr(self.window_config, "load_batch_days", None)) and start <= end
        )
        return start, end

    def _resolve_window_bounds(self) -> Tuple[date, date]:
        """Resolve the ``[start, end]`` date window to load this run.

        Precedence (highest first):

        1. ``start_value_override`` / ``end_value_override`` — explicit backfill.
        2. ``incremental = false`` — full load of ``[initial_value, end]`` every run.
        3. Warehouse watermark minus ``overlap`` — the normal incremental path.
        4. ``initial_value`` — the first-run seed.
        5. ``on_first_run`` policy (``error`` / ``today`` / ``yesterday``).

        ``end`` is today (or yesterday, per ``window_end``) in the configured
        timezone, unless an explicit ``end_value_override`` is given.
        """
        cfg = self.window_config
        today = self._today()
        end = self.window_end_date()

        # 1. Explicit backfill override (wins even when incremental is off).
        if cfg.start_value_override:
            start = self._to_date(cfg.start_value_override)
            if cfg.end_value_override:
                end = self._to_date(cfg.end_value_override)
            self.logger.info(f"Backfill window: {start} -> {end}")
            return start, end

        # 2. Non-incremental: full load of the whole range, no state. Like a
        #    non-incremental load anywhere else in the framework, but a date-window
        #    source needs a lower bound, so initial_value is required.
        if not cfg.incremental:
            if not cfg.initial_value:
                raise ValueError(
                    f"incremental is false for '{self.table_name}', which reloads the "
                    f"full range every run — set initial_value to the start of that "
                    f"range, or set incremental: true to resume from the watermark."
                )
            start = self._to_date(cfg.initial_value)
            self.logger.info(f"Full (non-incremental) load: {start} -> {end}")
            return start, end

        # 3. Resume from the warehouse watermark, re-fetching `overlap` days.
        watermark = self._watermark_date()
        if watermark is not None:
            # overlap = number of already-loaded days to re-fetch:
            #   0 -> none, resume the day after the watermark
            #   1 -> re-fetch the watermark day (inclusive)  [default]
            #   N -> re-fetch the watermark day + N-1 days before it
            start = watermark - timedelta(days=cfg.overlap - 1)
            self.logger.info(
                f"Incremental window: {start} -> {end} "
                f"(watermark {watermark}, overlap {cfg.overlap})"
            )
            return start, end

        # 4. First run — seed from initial_value.
        if cfg.initial_value:
            start = self._to_date(cfg.initial_value)
            self.logger.info(f"First run from initial_value: {start} -> {end}")
            return start, end

        # 5. First run with no seed — apply the configured policy.
        if cfg.on_first_run == "today":
            self.logger.info(f"First run (no initial_value): loading {today}")
            return today, end
        if cfg.on_first_run == "yesterday":
            yesterday = today - timedelta(days=1)
            self.logger.info(f"First run (no initial_value): loading {yesterday}")
            return yesterday, end
        raise ValueError(
            f"No watermark in the destination and no initial_value configured for "
            f"'{self.table_name}'. Set initial_value (e.g. '2024-01-01') to seed the "
            f"first run, or set on_first_run to 'today'/'yesterday'."
        )

    def iter_days(self, start: date, end: date) -> Iterator[date]:
        """Yield each day from ``start`` to ``end`` inclusive."""
        current = start
        while current <= end:
            yield current
            current += timedelta(days=1)

    def window_resources(self) -> Iterable[Tuple[Any, str]]:
        """Resolve the window and return the ``(resource, description)`` pairs to load.

        One pair per load batch (see :meth:`load_batches`), each fetched through
        ``_fetch_window`` only when ``BasePipeline.run`` asks for it, i.e. after
        the batch before it was committed. Return it from ``extract_data`` as is:
        collecting it into a list fetches every batch before the first is loaded.
        Window resolution and batching checks run eagerly, so a misconfigured
        pipeline fails before any fetch.
        """
        start, end = self.resolve_window()

        if start > end:
            self.logger.info(
                f"Window start {start} is after end {end}: nothing to load this run."
            )
            return [self._resource([])]

        batches = self.load_batches(start, end)
        if len(batches) == 1:
            return [self._resource(self._fetch_window(start, end))]
        return self._iter_batch_resources(batches)

    def _iter_batch_resources(
        self, batches: List[Tuple[date, date]]
    ) -> Iterator[Tuple[Any, str]]:
        """Yield one resource per load batch, fetching a batch when it is asked for."""
        total = len(batches)
        for number, (batch_start, batch_end) in enumerate(batches, start=1):
            self.logger.info(
                f"Load batch {number}/{total}: {batch_start} -> {batch_end}"
            )
            yield self._resource(self._fetch_window(batch_start, batch_end))
            # Reached only once the batch has been loaded.
            self.logger.info(
                f"Load batch {number}/{total} committed: {batch_start} -> {batch_end}"
            )

    def _process_resource_data(self, resource: Any, description: str) -> Any:
        """Warn before the first load when a batched window was never split."""
        if self._window_awaiting_batches:
            self._window_awaiting_batches = False
            self.logger.warning(
                f"load_batch_days is set on '{self.table_name}', but this pipeline "
                "loads its date window without splitting it into batches: the "
                "whole window is one load, and a failure keeps none of it. The "
                "adapter has to build its resources with window_resources() or "
                "load_batches()."
            )
        return super()._process_resource_data(resource, description)  # type: ignore[misc]

    def load_batches(self, start: date, end: date) -> List[Tuple[date, date]]:
        """Split ``[start, end]`` into the batches to load one at a time.

        Consecutive ``(batch_start, batch_end)`` ranges of at most
        ``load_batch_days`` days, oldest first; the whole window as one batch
        when it is unset. :meth:`window_resources` loads one resource per batch;
        a host building its own resources yields one per batch from
        ``extract_data``: ``BasePipeline.run`` loads each before asking for the
        next, so a batch is committed before the following one is fetched.

        Raises:
            ValueError: If ``load_batch_days`` is set on a pipeline whose write
                disposition or row guard only makes sense for a single load.
        """
        self._window_awaiting_batches = False
        batch_days = self.window_config.load_batch_days
        if not batch_days:
            return [(start, end)]
        self._check_load_batching()

        batches = []
        batch_start = start
        while batch_start <= end:
            batch_end = min(batch_start + timedelta(days=batch_days - 1), end)
            batches.append((batch_start, batch_end))
            batch_start = batch_end + timedelta(days=1)
        self.logger.info(
            f"Loading {start} -> {end} in {len(batches)} batch(es) of up to "
            f"{batch_days} day(s)"
        )
        return batches

    def _check_load_batching(self) -> None:
        """Reject ``load_batch_days`` where a batch per load gives a wrong result."""
        target = self.target_writer.config
        if target.write_disposition.replace("+historize", "") == "replace":
            raise ValueError(
                f"load_batch_days is set on '{self.table_name}' with "
                "write_disposition replace: every batch would replace the table, "
                "leaving only the last one. Use merge or append, or remove "
                "load_batch_days."
            )
        if target.min_rows is not None:
            raise ValueError(
                f"load_batch_days is set on '{self.table_name}' together with "
                "min_rows: the row count is checked per load, so a batch covering "
                "a quiet period would fail the run after earlier batches were "
                "committed. Remove one of them."
            )

    @staticmethod
    def _to_date(value: Any) -> date:
        """Coerce a date/datetime/ISO-string watermark or config value to a ``date``."""
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        text = str(value).strip()
        try:
            return datetime.fromisoformat(text).date()
        except ValueError:
            return date.fromisoformat(text[:10])
