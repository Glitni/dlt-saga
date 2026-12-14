"""Configuration for the native_load pipeline adapter."""

import logging
import re
import warnings
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Union

from dlt_saga.pipelines.base_config import BaseConfig

logger = logging.getLogger(__name__)

_VALID_FILE_TYPES = ("parquet", "csv", "jsonl")
# Formats that carry their full schema in every file, so any subset of the files
# gives the same column types as all of them.
SELF_DESCRIBING_FILE_TYPES = ("parquet",)
_VALID_URI_SCHEMES = ("gs://", "s3://", "abfss://")
_DEFAULT_PATTERNS = {"parquet": "*.parquet", "csv": "*.csv", "jsonl": "*.jsonl"}

# Conservative default cap for cross-cloud (s3://) chunk size: 5 GiB of
# *compressed* input. BigQuery's 60 GiB cross-cloud limit is on uncompressed
# result bytes, which a listing can't reveal, so the default errs low.
_DEFAULT_LOAD_BATCH_BYTES = 5 * 1024**3

# Strictly ascending probe timestamps spanning day/month/year/hour boundaries.
# Used to check that a date format sorts lexicographically the same as
# chronologically (see _validate_lexicographic_date_format).
_MONOTONIC_PROBE_TIMESTAMPS = (
    (2024, 1, 2, 3, 4, 5),
    (2024, 1, 20, 3, 4, 5),
    (2024, 2, 1, 3, 4, 5),
    (2024, 11, 1, 3, 4, 5),
    (2025, 1, 1, 1, 1, 1),
    (2025, 1, 1, 2, 0, 0),
    (2025, 1, 1, 10, 0, 0),
)


def _validate_lexicographic_date_format(date_format: str) -> None:
    """Reject a filename date format that doesn't sort lexicographically.

    The whole cursor machinery (``MAX(cursor_value)``, ``cursor_value >= min``,
    GCS ``start_offset``, ``sorted(files_by_cursor)``) compares the extracted
    date *as a string*, so it only works when the format's lexical order matches
    chronological order — i.e. fields run most- to least-significant and are
    fixed-width (``%Y%m%d``, ``%Y-%m-%d %H:%M:%S``). A format like ``%d%m%Y``
    orders ``02012024`` (2 Jan) after ``01022024`` (1 Feb) and would silently
    mis-scope the incremental window, so it's a config error.
    """
    import datetime

    formatted = [
        datetime.datetime(*parts).strftime(date_format)
        for parts in _MONOTONIC_PROBE_TIMESTAMPS
    ]
    if formatted != sorted(formatted):
        raise ValueError(
            f"filename_date_format={date_format!r} is not lexicographically "
            "monotonic: sorting the extracted date as a string does not match "
            "chronological order, which would mis-scope incremental loads. Use a "
            "big-endian, fixed-width format (fields most- to least-significant), "
            "e.g. '%Y%m%d', '%Y-%m-%d', or '%Y-%m-%dT%H:%M:%S'."
        )


@dataclass
class NativeLoadConfig(BaseConfig):
    """Configuration for the native_load pipeline adapter.

    This adapter ingests cloud-storage datasets directly into the warehouse,
    bypassing dlt's extract/normalize machinery. Designed for large sources
    (tens of thousands of files, GB+ per run) where dlt would be too slow.

    Supported write_disposition values: ``append``, ``replace``,
    ``append+historize``, ``replace+historize``.

    File-level state tracking (skip already-loaded files across runs) is a
    separate opt-in: ``incremental: true``. Mirrors dlt's split between
    ``write_disposition`` and ``dlt.sources.incremental``.
    """

    # -------------------------------------------------------------------------
    # Source
    # -------------------------------------------------------------------------

    source_uri: str = field(
        default="",
        metadata={
            "required": True,
            "description": (
                "Root URI to load from. Must start with gs://, s3://, or abfss:// "
                "and end with /. gs:// → BigQuery/Databricks; s3:// → BigQuery via "
                "an Omni cross-cloud connection (see source_connection) or "
                "Databricks; abfss:// → Databricks."
            ),
        },
    )

    file_pattern: Optional[Union[str, List[str]]] = field(
        default=None,
        metadata={
            "description": (
                "Glob pattern matched against each file's path relative to source_uri, "
                "with the same semantics as the filesystem adapter's file_glob: '*' "
                "stays within one path segment and '**' recurses. So '*.parquet' loads "
                "only the files directly under source_uri, while '**/*.parquet' also "
                "walks subfolders. Can be a single pattern or a list of patterns. "
                "Defaults to *.parquet / *.csv / *.jsonl based on file_type."
            )
        },
    )

    file_type: str = field(
        default="parquet",
        metadata={
            "description": "File format: parquet, csv, or jsonl.",
            "enum": list(_VALID_FILE_TYPES),
        },
    )

    # -------------------------------------------------------------------------
    # S3 / BigQuery Omni (cross-cloud) — required when source_uri is s3://
    # -------------------------------------------------------------------------

    source_connection: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "BigQuery Omni cross-cloud connection used to read s3:// data. "
                "Either the short form '<omni-region>.<connection-id>' "
                "(e.g. 'aws-eu-west-1.my-s3-conn') or the fully-qualified "
                "'projects/<project>/locations/<omni-region>/connections/<id>'. "
                "Required for s3:// sources on BigQuery. The source S3 region and "
                "the destination BigQuery region must be colocated per BigQuery "
                "Omni rules (e.g. EU S3 via aws-eu-west-1 → EU BigQuery)."
            ),
        },
    )

    aws_access_key_id: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "AWS access key id for listing s3:// objects (discovery/dedup only; "
                "BigQuery reads object contents via source_connection). Accepts a "
                "plain value or a secret URI (e.g. googlesecretmanager::proj::name). "
                "Required for s3:// sources."
            ),
        },
    )

    aws_secret_access_key: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "AWS secret access key paired with aws_access_key_id. Accepts a "
                "plain value or a secret URI. Required for s3:// sources."
            ),
        },
    )

    aws_region: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "AWS region for the S3 listing client (e.g. 'eu-west-1'). "
                "Defaults to the source_connection's Omni region with the 'aws-' "
                "prefix stripped (aws-eu-west-1 → eu-west-1)."
            ),
        },
    )

    # -------------------------------------------------------------------------
    # Discovery
    # -------------------------------------------------------------------------

    filename_date_regex: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Regex with exactly one capture group that extracts the date "
                "string from each filename. When set (together with "
                "`filename_date_format`), files are grouped by extracted date "
                "and loaded chronologically. `_dlt_source_file_date` is "
                "derived from the captured value."
            ),
        },
    )

    filename_date_format: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "strftime format string for the value captured by "
                "`filename_date_regex`. Example: '%Y%m%d' for '20260115'. "
                "Must be lexicographically monotonic — big-endian and "
                "fixed-width, fields ordered most- to least-significant "
                "('%Y%m%d', '%Y-%m-%d', '%Y-%m-%dT%H:%M:%S'). The captured date "
                "is compared as a string throughout the incremental machinery "
                "(the cursor high-water mark, the dedup window, and the "
                "cloud-storage list start_offset, which skips by byte-wise "
                "object-name order), so a format whose lexical order differs "
                "from chronological order (e.g. '%d%m%Y') is rejected at config "
                "validation."
            ),
        },
    )

    date_lookback_days: int = field(
        default=2,
        metadata={
            "description": (
                "When `incremental: true` and date fields are set, extend the "
                "file-scan window this many days before `last_cursor` to catch "
                "late-arriving files. Ignored when `incremental: false`."
            ),
        },
    )

    date_filename_prefix: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Common filename prefix used to compute the `start_offset` "
                "for GCS lexicographic listing. Auto-detected from the first "
                "50 blobs when absent. Only meaningful with `incremental: true` "
                "and `filename_date_regex`; ignored otherwise."
            ),
        },
    )

    # -------------------------------------------------------------------------
    # Load behaviour
    # -------------------------------------------------------------------------

    load_batch_size: int = field(
        default=1000,
        metadata={
            "description": (
                "Maximum number of source URIs per load chunk; an upper bound, "
                "not the chunk size. Files are spread evenly over the chunks: "
                "loading one at a time, the fewest this allows; loading in "
                "parallel, enough to fill every load_concurrency slot, down to "
                "100 files per chunk (or this value, if smaller). At most 1000 "
                "on Databricks (COPY INTO's FILES list limit)."
            ),
        },
    )

    load_concurrency: int = field(
        default=4,
        metadata={
            "description": (
                "How many load chunks run at once. When the run creates the "
                "target table (first load, full refresh, replace), the chunk "
                "that creates it runs alone first; otherwise every chunk runs "
                "in parallel. 1 loads them one after another. BigQuery only; "
                "Databricks always loads one chunk at a time."
            ),
        },
    )

    load_batch_bytes: Optional[int] = field(
        default=None,
        metadata={
            "description": (
                "Cross-cloud only (s3://): additionally split a load chunk once the "
                "cumulative listed file size crosses this many bytes, keeping each "
                "cross-cloud transfer under BigQuery's 60 GiB per-statement result "
                "cap. Defaults to a conservative 5 GiB of compressed input (the cap "
                "is on uncompressed result bytes, which we can't know from a listing, "
                "so the default is deliberately low). Ignored for gs:///abfss://."
            ),
        },
    )

    incremental: bool = field(
        default=False,
        metadata={
            "description": (
                "Track loaded (uri, generation) pairs in `_saga_native_load_log` "
                "so re-runs only ingest new files. Defaults to false — matches "
                "dlt, where incremental loading is opt-in. Required for "
                "`start_offset` pruning in date mode and for "
                "`partition_prefix_pattern` partition-walk. "
                "Not compatible with write_disposition='replace'."
            ),
        },
    )

    staging_dataset: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "BigQuery-only: staging dataset for transient external tables. "
                "Defaults to <schema>_staging."
            )
        },
    )

    max_bad_records: int = field(
        default=0,
        metadata={
            "description": "Maximum tolerated bad records per chunk (BigQuery only)."
        },
    )

    ignore_unknown_values: bool = field(
        default=False,
        metadata={
            "description": "Silently skip extra values in source (BigQuery only)."
        },
    )

    # -------------------------------------------------------------------------
    # Schema
    # -------------------------------------------------------------------------

    autodetect_schema: bool = field(
        default=True,
        metadata={
            "description": (
                "Infer schema from source files. "
                "Setting to False requires the target table to already exist."
            )
        },
    )

    include_file_metadata: bool = field(
        default=True,
        metadata={
            "description": (
                "Inject _dlt_source_file_name into each row for provenance tracking "
                "and per-file row count reporting. Recommended."
            )
        },
    )

    # -------------------------------------------------------------------------
    # Column schema (BigQuery only)
    # -------------------------------------------------------------------------

    columns: Dict[str, Any] = field(
        default_factory=dict,
        metadata={
            "description": (
                "Explicit column type hints keyed by raw or normalized column name. "
                "Each value: {data_type: <type>}. "
                "Supported dlt logical types: text, bigint, double, bool, timestamp, date, time, decimal. "
                "Native BigQuery types (STRING, INT64, …) also accepted. "
                "Emits SAFE_CAST(col AS type) in the SELECT, overriding autodetect. "
                "Example: {order_date: {data_type: timestamp}, amount: {data_type: decimal}}. "
                "BigQuery only; ignored by Databricks."
            ),
        },
    )

    # -------------------------------------------------------------------------
    # Databricks-specific — external tables and table format
    # -------------------------------------------------------------------------

    target_location: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Explicit external-table LOCATION (full URI, e.g. "
                "abfss://lake@account.dfs.core.windows.net/raw/group/table/). "
                "Databricks only; raises on BigQuery. "
                "Overrides the profile's storage_root + auto-derived path."
            ),
        },
    )

    table_format: str = field(
        default="delta",
        metadata={
            "description": (
                "Target table format on Databricks. "
                "'delta' (default) — Delta Lake managed/external table with Liquid Clustering. "
                "'iceberg' — native managed Iceberg in Unity Catalog. "
                "'delta_uniform' — Delta storage + Iceberg metadata sidecar (UniForm). "
                "Ignored on BigQuery."
            ),
            "enum": ["delta", "iceberg", "delta_uniform"],
        },
    )

    # -------------------------------------------------------------------------
    # ADLS-specific — partition-pruned listing
    # -------------------------------------------------------------------------

    partition_prefix_pattern: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Hive-style partition layout under source_uri. Storage-agnostic — "
                "works on any supported cloud storage (gs://, abfss://). "
                "Tokens: {year}, {month}, {day}, {hour}. "
                "When set together with filename_date_regex and filename_date_format, "
                "discovery lists only the partitions in [last_cursor - lookback_days, today] "
                "instead of the full source root, and the date regex is matched against the "
                "full URI rather than the basename. "
                "Useful when files are organised by date folder but the basename has no date "
                "(e.g. 'gs://bucket/root/YYYY-MM-DD/<table>_*.csv') — set this to "
                "'{year}-{month}-{day}/' and use a regex like '/(\\\\d{4}-\\\\d{2}-\\\\d{2})/'. "
                "Example: 'year={year}/month={month}/day={day}/'."
            ),
        },
    )

    # -------------------------------------------------------------------------
    # Parquet options (ignored for non-Parquet file_type)
    # -------------------------------------------------------------------------

    parquet_lists_as_arrays: bool = field(
        default=False,
        metadata={
            "description": (
                "Read a Parquet list column as an array of its element type "
                "(BigQuery only). Unset, BigQuery reads it as a record wrapping "
                "the list (col.list[].element). Turning it on changes the "
                "column's type, so a table loaded without it needs "
                "--full-refresh. Databricks reads lists as arrays already."
            )
        },
    )

    # -------------------------------------------------------------------------
    # CSV options (ignored for non-CSV file_type)
    # -------------------------------------------------------------------------

    csv_separator: Optional[str] = field(
        default=None,
        metadata={"description": "Field delimiter for CSV files (e.g. ';')."},
    )

    encoding: Optional[str] = field(
        default=None,
        metadata={"description": "File encoding for CSV files (e.g. 'ISO-8859-1')."},
    )

    csv_skip_leading_rows: int = field(
        default=0,
        metadata={"description": "Number of leading rows to skip in CSV files."},
    )

    csv_quote_character: Optional[str] = field(
        default=None,
        metadata={"description": "Quote character for CSV files."},
    )

    csv_null_marker: Optional[str] = field(
        default=None,
        metadata={"description": "String that represents NULL values in CSV files."},
    )

    csv_allow_quoted_newlines: bool = field(
        default=False,
        metadata={
            "description": (
                "Allow newlines inside quoted CSV fields. Required for CSVs with "
                "free-text columns that may contain embedded line breaks; without "
                "it the parser splits such rows mid-cell and the load fails or "
                "corrupts data. BigQuery only; ignored by Databricks."
            )
        },
    )

    csv_allow_jagged_rows: bool = field(
        default=False,
        metadata={
            "description": (
                "Accept rows with missing trailing optional columns. Missing values "
                "are treated as nulls; rows with too many values still fail. "
                "BigQuery only; ignored by Databricks."
            )
        },
    )

    csv_preserve_ascii_control_characters: bool = field(
        default=False,
        metadata={
            "description": (
                "Preserve embedded ASCII control characters (< 32, excluding tab, "
                "newline, carriage return) in string values rather than rejecting "
                "the row. BigQuery only; ignored by Databricks."
            )
        },
    )

    # -------------------------------------------------------------------------
    # Validation
    # -------------------------------------------------------------------------

    def __post_init__(self) -> None:
        # Inline BaseConfig tags normalisation; skip incremental_column validation
        # because NativeLoadConfig redefines `incremental` to mean file-level state
        # tracking (not source cursor), so incremental_column is not required here.
        if self.tags is not None and not isinstance(self.tags, list):
            self.tags = [self.tags]
        elif self.tags is None:
            self.tags = []

        self._validate_source_uri()
        self._validate_s3()
        self._validate_file_type()
        self._validate_date_fields()
        self._validate_numeric_floors()
        self._apply_format_defaults()
        self._validate_file_pattern()
        self._validate_csv_fields()
        self._validate_parquet_fields()
        self._validate_csv_schema()
        self._validate_table_format()
        self._validate_inert_date_settings()

    def _validate_source_uri(self) -> None:
        if not self.source_uri:
            raise ValueError("source_uri is required for native_load adapter")
        if not any(self.source_uri.startswith(s) for s in _VALID_URI_SCHEMES):
            raise ValueError(
                f"source_uri must start with one of {_VALID_URI_SCHEMES}, "
                f"got: {self.source_uri!r}"
            )
        if not self.source_uri.endswith("/"):
            raise ValueError(f"source_uri must end with '/', got: {self.source_uri!r}")

    @property
    def is_s3(self) -> bool:
        """True when the source is an s3:// URI (cross-cloud via BigQuery Omni)."""
        return self.source_uri.startswith("s3://")

    @property
    def omni_location(self) -> Optional[str]:
        """BigQuery Omni region parsed from source_connection (e.g. aws-eu-west-1)."""
        conn = self.source_connection
        if not conn:
            return None
        if "/locations/" in conn:
            # projects/<p>/locations/<region>/connections/<id>
            after = conn.split("/locations/", 1)[1]
            return after.split("/", 1)[0]
        if "." in conn:
            # <region>.<connection-id>
            return conn.split(".", 1)[0]
        return None

    @property
    def resolved_load_batch_bytes(self) -> int:
        """Effective cross-cloud chunk byte cap (explicit value or the default)."""
        return self.load_batch_bytes or _DEFAULT_LOAD_BATCH_BYTES

    @property
    def resolved_aws_region(self) -> Optional[str]:
        """AWS region for the S3 listing client.

        Explicit ``aws_region`` wins; otherwise derived from the Omni region by
        stripping the ``aws-`` prefix (aws-eu-west-1 → eu-west-1).
        """
        if self.aws_region:
            return self.aws_region
        loc = self.omni_location
        if loc and loc.startswith("aws-"):
            return loc[len("aws-") :]
        return loc

    def _validate_s3(self) -> None:
        if not self.is_s3:
            return
        missing = [
            name
            for name, val in (
                ("source_connection", self.source_connection),
                ("aws_access_key_id", self.aws_access_key_id),
                ("aws_secret_access_key", self.aws_secret_access_key),
            )
            if not val
        ]
        if missing:
            raise ValueError(
                "s3:// native load requires "
                f"{', '.join(missing)} to be set (BigQuery reads S3 via "
                "source_connection; the AWS keys are for listing only)."
            )
        if self.omni_location is None:
            raise ValueError(
                f"Could not parse an Omni region from source_connection="
                f"{self.source_connection!r}. Expected '<omni-region>.<id>' or "
                "'projects/<p>/locations/<omni-region>/connections/<id>'."
            )

    def _validate_file_type(self) -> None:
        if self.file_type not in _VALID_FILE_TYPES:
            raise ValueError(
                f"file_type must be one of {_VALID_FILE_TYPES}, got: {self.file_type!r}"
            )

    def _validate_date_fields(self) -> None:
        has_regex = bool(self.filename_date_regex)
        has_format = bool(self.filename_date_format)

        if has_regex != has_format:
            raise ValueError(
                "`filename_date_regex` and `filename_date_format` must both be set or "
                "both absent."
            )

        if self.filename_date_regex:
            try:
                pattern = re.compile(self.filename_date_regex)
            except re.error as exc:
                raise ValueError(
                    f"filename_date_regex is not a valid regex: {exc}"
                ) from exc
            if pattern.groups != 1:
                raise ValueError(
                    f"filename_date_regex must contain exactly one capture group, "
                    f"got {pattern.groups}: {self.filename_date_regex!r}"
                )

        if self.filename_date_format:
            import datetime

            try:
                datetime.datetime(2024, 1, 1).strftime(self.filename_date_format)
            except Exception as exc:
                raise ValueError(
                    f"filename_date_format is not a valid strftime string: {exc}"
                ) from exc

            _validate_lexicographic_date_format(self.filename_date_format)

        if self.initial_value is not None:
            if not has_format:
                raise ValueError(
                    "initial_value requires filename_date_regex and "
                    "filename_date_format to be set (it's parsed via the latter)."
                )
            import datetime

            try:
                datetime.datetime.strptime(
                    self.initial_value,
                    self.filename_date_format,  # type: ignore[arg-type]
                )
            except Exception as exc:
                raise ValueError(
                    f"initial_value {self.initial_value!r} does not parse against "
                    f"filename_date_format={self.filename_date_format!r}: {exc}"
                ) from exc

    def _validate_numeric_floors(self) -> None:
        if self.load_batch_size < 1:
            raise ValueError("load_batch_size must be >= 1")
        if self.load_concurrency < 1:
            raise ValueError("load_concurrency must be >= 1")
        if self.load_batch_bytes is not None and self.load_batch_bytes < 1:
            raise ValueError("load_batch_bytes must be >= 1")
        if self.date_lookback_days < 0:
            raise ValueError("date_lookback_days must be >= 0")
        if self.max_bad_records < 0:
            raise ValueError("max_bad_records must be >= 0")
        if self.csv_skip_leading_rows < 0:
            raise ValueError("csv_skip_leading_rows must be >= 0")

    def _apply_format_defaults(self) -> None:
        if self.file_pattern is None:
            self.file_pattern = _DEFAULT_PATTERNS[self.file_type]

    def _validate_file_pattern(self) -> None:
        """Reject unusable glob patterns before any storage listing happens."""
        from dlt_saga.pipelines.native_load.storage.matching import PatternMatcher

        PatternMatcher(self.file_pattern)  # type: ignore[arg-type]

    def _validate_csv_fields(self) -> None:
        csv_only = {
            "csv_separator": self.csv_separator,
            "encoding": self.encoding,
            "csv_skip_leading_rows": self.csv_skip_leading_rows
            if self.csv_skip_leading_rows
            else None,
            "csv_quote_character": self.csv_quote_character,
            "csv_null_marker": self.csv_null_marker,
            "csv_allow_quoted_newlines": self.csv_allow_quoted_newlines or None,
            "csv_allow_jagged_rows": self.csv_allow_jagged_rows or None,
            "csv_preserve_ascii_control_characters": (
                self.csv_preserve_ascii_control_characters or None
            ),
        }
        if self.file_type != "csv":
            for name, val in csv_only.items():
                if val is not None:
                    warnings.warn(
                        f"Config field {name!r} is set but file_type={self.file_type!r}; "
                        "it will be ignored.",
                        stacklevel=4,
                    )

    def _validate_parquet_fields(self) -> None:
        if self.parquet_lists_as_arrays and self.file_type != "parquet":
            warnings.warn(
                f"Config field 'parquet_lists_as_arrays' is set but "
                f"file_type={self.file_type!r}; it will be ignored.",
                stacklevel=4,
            )

    def _validate_csv_schema(self) -> None:
        # Headerless CSV/TSV can't be read without a schema: autodetect mis-types
        # columns non-deterministically, so with autodetect off an explicit,
        # ordered `columns:` schema is required (it becomes the positional
        # external-table schema).
        if self.file_type == "csv" and not self.autodetect_schema and not self.columns:
            raise ValueError(
                "file_type: csv with autodetect_schema: false requires an ordered "
                "`columns:` block (used as the positional column schema for the "
                "headerless file). Add columns: or set autodetect_schema: true."
            )

    def _validate_table_format(self) -> None:
        valid = ("delta", "iceberg", "delta_uniform")
        if self.table_format not in valid:
            raise ValueError(
                f"table_format must be one of {valid}, got: {self.table_format!r}"
            )

    def _validate_inert_date_settings(self) -> None:
        if not self.incremental:
            if self.date_filename_prefix is not None:
                logger.warning(
                    "date_filename_prefix is set but incremental=false; ignored."
                )
            if self.date_lookback_days != 2:
                logger.warning(
                    "date_lookback_days is set but incremental=false; ignored."
                )
            if self.initial_value is not None:
                logger.warning("initial_value is set but incremental=false; ignored.")
            if self.partition_prefix_pattern is not None:
                logger.warning(
                    "partition_prefix_pattern is set but incremental=false; ignored."
                )
        if self.partition_prefix_pattern is not None and not self.filename_date_regex:
            logger.warning(
                "partition_prefix_pattern is set but `filename_date_regex` is absent; "
                "partition-prefix walk requires date fields and will be skipped."
            )
