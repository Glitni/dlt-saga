"""Schema contracts on dlt-loaded tables.

``schema_contract`` is dlt's own setting, passed through as a resource hint: per
entity (``tables``, ``columns``, ``data_type``) a load that would change the
schema is allowed (``evolve``), refused (``freeze``) or stripped of the
offending rows or values (``discard_row`` / ``discard_value``).

Three things are added on top of dlt:

* A table's first load creates it under any contract. dlt refuses a new table
  when ``tables`` may not evolve, which would stop the pipeline's own table
  from ever being created; ``tables`` then guards against further tables only.
* A column declared under ``columns:`` with a ``data_type`` is accepted by a
  contract that does not let columns evolve. dlt checks hints like data, so a
  newly declared column would be refused with the rest; handing dlt a schema
  that already holds it makes the config the place where a column is admitted.
* A refused load is discarded and reported as :class:`SchemaContractError`. dlt
  leaves the extracted package pending, and its next run normalizes that
  package before extracting anything, replaying the violation until the package
  is dropped by hand.
"""

import logging
import weakref
from typing import Any, Dict, List, Optional

from dlt_saga.pipelines.load_abort import LoadAbandonedError, discard_pending_packages

logger = logging.getLogger(__name__)

ENTITIES = ("tables", "columns", "data_type")
MODES = ("evolve", "freeze", "discard_row", "discard_value")
DISCARD_MODES = ("discard_row", "discard_value")

NATIVE_LOAD_REASON = (
    "native_load does not load through dlt and adds new source columns "
    "to the target itself"
)
HISTORIZE_ONLY_REASON = (
    "a historize-only pipeline has no ingest step, and historization "
    "follows its source's columns"
)

# Pipelines whose stored schema this process has already restored from the
# destination, so a run of several loads restores it once.
_restored: "weakref.WeakSet[Any]" = weakref.WeakSet()


class SchemaContractError(LoadAbandonedError):
    """Raised when a load violates the table's ``schema_contract``."""


def validate_schema_contract(value: Any) -> None:
    """Check a configured ``schema_contract`` value.

    Raises:
        ValueError: If it is not a mode or a mapping of entity to mode.
    """
    if value is None:
        return
    if isinstance(value, str):
        if value not in MODES:
            raise ValueError(
                f"schema_contract must be one of {list(MODES)} or a mapping of "
                f"{list(ENTITIES)} to one of them, got '{value}'"
            )
        return
    if not isinstance(value, dict):
        raise ValueError(
            "schema_contract must be a mode or a mapping of "
            f"{list(ENTITIES)} to a mode, got {type(value).__name__}"
        )
    unknown = sorted(set(value) - set(ENTITIES))
    if unknown:
        raise ValueError(
            f"schema_contract has unknown key(s) {unknown}; allowed keys are "
            f"{list(ENTITIES)}"
        )
    for entity, mode in value.items():
        if mode not in MODES:
            raise ValueError(
                f"schema_contract.{entity} must be one of {list(MODES)}, got {mode!r}"
            )


def contract_modes(value: Any) -> Dict[str, str]:
    """The mode of every entity under *value*; an entity left out evolves."""
    if not value:
        return {entity: "evolve" for entity in ENTITIES}
    if isinstance(value, str):
        return {entity: value for entity in ENTITIES}
    return {entity: value.get(entity, "evolve") for entity in ENTITIES}


def restricts_schema(value: Any) -> bool:
    """Whether *value* keeps any entity from evolving."""
    return any(mode != "evolve" for mode in contract_modes(value).values())


def unenforced_warning(value: Any, reason: str) -> Optional[str]:
    """The warning for a restricting contract on a pipeline that ignores it."""
    if not restricts_schema(value):
        return None
    return f"schema_contract is not enforced here: {reason}. Remove it."


def prepare_run(pipeline: Any, data: Any) -> Optional[Any]:
    """Admit what the config itself declares before *data* is loaded.

    The table on its first load, and on later loads the typed columns the
    config declares that the stored schema does not hold yet.

    Args:
        pipeline: dlt Pipeline about to run.
        data: The resource to load.

    Returns:
        The schema to extract *data* into when columns were admitted, else None.
    """
    contract = getattr(data, "schema_contract", None)
    if not isinstance(contract, (str, dict)):
        return None
    modes = contract_modes(contract)
    if modes["tables"] == "evolve" and modes["columns"] == "evolve":
        return None
    declared = _declared_table(data)
    if declared is None:
        return None

    _restore_schema(pipeline)
    schema = pipeline.default_schema if pipeline.default_schema_name else None
    table_name = (
        schema.naming.normalize_tables_path(declared["name"]) if schema else None
    )
    if schema is None or schema.is_new_table(table_name):
        if modes["tables"] != "evolve":
            data.apply_hints(schema_contract={**modes, "tables": "evolve"})
        return None
    if modes["columns"] == "evolve":
        return None
    return _schema_accepting(schema, table_name, declared["columns"])


def _schema_accepting(
    schema: Any, table_name: str, declared: Dict[str, Dict[str, Any]]
) -> Optional[Any]:
    """A schema holding the *declared* columns the stored table lacks, if any.

    dlt merges the schema a load is extracted into with the stored one before
    it checks the contract, and keeps the result only when the extract
    succeeds, so a refused load leaves the stored schema as it was.
    """
    stored = schema.tables[table_name]["columns"]
    missing: Dict[str, Dict[str, Any]] = {}
    for name, column in declared.items():
        normalized = schema.naming.normalize_path(name)
        if (stored.get(normalized) or {}).get("data_type"):
            continue
        # dlt compares nullability under the data_type contract, and the column
        # it computes from the data is nullable unless hinted otherwise.
        missing[normalized] = {"nullable": True, **column, "name": normalized}
    if not missing:
        return None

    accepting = schema.clone(with_name=schema.name)
    accepting.drop_tables(accepting.data_table_names(include_incomplete=True))
    accepting.update_table(
        {"name": table_name, "columns": missing}, normalize_identifiers=False
    )
    logger.info(
        "Accepting column(s) declared in the config into %s under its schema "
        "contract: %s",
        table_name,
        ", ".join(missing),
    )
    return accepting


def _declared_table(data: Any) -> Optional[Dict[str, Any]]:
    """The table name and typed column hints *data* declares."""
    try:
        table = data.compute_table_schema()
    except Exception:
        # Hints that depend on the data item name no table ahead of the load.
        logger.debug("Could not compute the declared table schema", exc_info=True)
        return None
    if not table.get("name"):
        return None
    columns = {
        name: dict(column)
        for name, column in (table.get("columns") or {}).items()
        if column.get("data_type")
    }
    return {"name": table["name"], "columns": columns}


def _restore_schema(pipeline: Any) -> None:
    """Restore *pipeline*'s schema from the destination, as its run would.

    The stored schema says whether the table is new and which columns it holds,
    and the working directory's copy is older than the destination's, or
    missing, wherever another process ran the pipeline last.
    """
    if pipeline in _restored:
        return
    if pipeline.config.restore_from_destination and not pipeline.dev_mode:
        pipeline.sync_destination()
    _restored.add(pipeline)


def raise_on_violation(pipeline: Any, exc: BaseException) -> None:
    """Turn a contract violation raised by a dlt run into a discarded load.

    Raises:
        SchemaContractError: If *exc* was caused by a schema contract.
    """
    violation = _violation_in(exc)
    if violation is None:
        return
    discarded = not pipeline.has_pending_data or discard_pending_packages(
        pipeline, pipeline.pipeline_name
    )
    raise SchemaContractError(_message(violation, discarded)) from exc


def _violation_in(exc: Optional[BaseException]) -> Optional[BaseException]:
    """The dlt contract violation in *exc*'s cause chain, if any."""
    from dlt.common.schema.exceptions import DataValidationError

    seen: List[BaseException] = []
    while exc is not None and exc not in seen:
        if isinstance(exc, DataValidationError):
            return exc
        seen.append(exc)
        exc = exc.__cause__ or exc.__context__
    return None


_REMEDIES = {
    "columns": (
        "To accept the column, declare it under `columns:` with a `data_type`."
    ),
    "data_type": (
        "The data does not match the column's stored type. Correct it at the "
        "source; for a column just declared under `columns:`, declare the "
        "incoming column's type properties; or set `data_type: evolve` under "
        "`schema_contract` to let types change."
    ),
    "tables": (
        "To accept the table, set `tables: evolve` under `schema_contract` for one run."
    ),
}


def _message(violation: Any, discarded: bool) -> str:
    """Build the user-facing failure message for *violation*."""
    message = f"Schema contract violated. {violation}".rstrip()
    if message[-1] not in ".!?":
        message += "."
    message += " The load was abandoned before writing, so the target is unchanged."
    remedy = _REMEDIES.get(getattr(violation, "schema_entity", None))
    if remedy:
        message += f" {remedy}"
    if not discarded:
        message += (
            " WARNING: the refused load package could not be deleted, so the next "
            "run will fail on it again before extracting anything. Clear the "
            "pipeline working directory before re-running."
        )
    return message
