"""The file format dlt writes a load in.

``loader_file_format`` is dlt's own per-table ``file_format`` hint, passed
through as a resource hint. Unset, the destination's default applies.

A destination can refuse a column's data type in one file format and take it in
another (BigQuery does not load a ``json`` column from parquet). dlt raises that
while setting the load up, after the files are written, with advice about its
own settings. :func:`raise_on_unsupported_type` reports it as
:class:`UnsupportedColumnTypeError`, naming the config key that changes the
format.
"""

from typing import Any, List, Optional

from dlt_saga.pipelines.load_abort import LoadAbandonedError

LOADER_FILE_FORMATS = ("parquet", "jsonl")


class UnsupportedColumnTypeError(LoadAbandonedError):
    """Raised when the destination cannot load a column from the load's file format."""


def validate_loader_file_format(value: Any) -> None:
    """Check a configured ``loader_file_format`` value.

    Raises:
        ValueError: If it is set to anything but a supported format.
    """
    if value is None:
        return
    if value not in LOADER_FILE_FORMATS:
        raise ValueError(
            f"loader_file_format must be one of {list(LOADER_FILE_FORMATS)} "
            f"or unset, got {value!r}"
        )


def raise_on_unsupported_type(exc: BaseException) -> None:
    """Report a data type the destination refused in the load's file format.

    Raises:
        UnsupportedColumnTypeError: If *exc* was caused by such a refusal.
    """
    refusal = _refusal_in(exc)
    if refusal is None:
        return
    raise UnsupportedColumnTypeError(_message(refusal)) from exc


def _refusal_in(exc: Optional[BaseException]) -> Optional[Any]:
    """The dlt unsupported-type error in *exc*'s cause chain, if any."""
    from dlt.common.destination.exceptions import UnsupportedDataType

    seen: List[BaseException] = []
    while exc is not None and exc not in seen:
        if isinstance(exc, UnsupportedDataType):
            return exc
        seen.append(exc)
        exc = exc.__cause__ or exc.__context__
    return None


def _message(refusal: Any) -> str:
    """Build the user-facing failure message for *refusal*."""
    nested = (
        " (nested values: arrays or objects)" if refusal.data_type == "json" else ""
    )
    message = (
        f"{refusal.destination_type} cannot load column '{refusal.column}' of "
        f"{refusal.table_name} from {refusal.file_format} files: its data type "
        f"is {refusal.data_type}{nested}. Nothing was loaded."
    )
    usable = [f for f in LOADER_FILE_FORMATS if f in refusal.available_in_formats]
    if usable:
        return (
            f"{message} Set `loader_file_format: {usable[0]}` on the pipeline "
            f"to load it from {usable[0]} files."
        )
    return f"{message} {refusal.more_info}".rstrip()
