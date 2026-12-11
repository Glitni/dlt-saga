"""Factory for building HistorizeRunner instances.

Centralizes the HistorizeRunner construction logic that was previously
duplicated between cli.py and session.py.
"""

import logging
from typing import Any, Dict, Optional, Tuple

from dlt_saga.historize.config import HistorizeConfig
from dlt_saga.historize.runner import HistorizeRunner
from dlt_saga.pipeline_config import PipelineConfig
from dlt_saga.utility.naming import resolve_historized_target

logger = logging.getLogger(__name__)


def _resolve_historize_table_format(
    historize_config: HistorizeConfig,
    config_dict: Dict[str, Any],
    context: Any,
) -> str:
    """Resolve the effective table_format for the historize layer.

    Resolution chain (first non-None wins):
    1. pipeline.historize.table_format  (historize_config.table_format)
    2. pipeline.table_format            (config_dict["table_format"])
    3. profile.historize.table_format   (context.get_historize_table_format())
    4. profile.table_format             (context.get_table_format())
    5. "native"
    """
    return (
        historize_config.table_format
        or config_dict.get("table_format")
        or context.get_historize_table_format()
        or context.get_table_format()
        or "native"
    )


def _segments_from_config_path(config_path: str) -> list:
    """Derive naming segments (``[group, sub_1, ..., name]``) from a config path.

    Returns an empty list when the path can't be resolved into segments
    (no ``configs/`` ancestor, missing path, etc.) — callers fall back to
    behaviour that doesn't depend on segments.
    """
    from pathlib import Path

    if not config_path:
        return []
    parts = Path(config_path).parts
    if "configs" in parts:
        idx = parts.index("configs")
        segments = list(parts[idx + 1 :])
    else:
        segments = list(parts)
    if not segments:
        return []
    last = segments[-1]
    for ext in (".yml", ".yaml"):
        if last.endswith(ext):
            segments[-1] = last[: -len(ext)]
            break
    return segments


def _env_aware_override(
    config_dict: Dict[str, Any],
    override: str,
    environment: Optional[str] = None,
) -> str:
    """Run a historize ``table_name`` override through the project's table-name
    generator so it gets the same env-aware prefix as the source table.

    ``environment`` pins the resolution (the collision guard passes ``"prod"``);
    when omitted it reads the active environment. Falls back to the literal
    override when no ``config_path`` is available.
    """
    from dlt_saga.pipeline_config.naming import resolve_table_name_with_leaf
    from dlt_saga.project_config import get_project_config
    from dlt_saga.utility.naming import get_environment

    segments = _segments_from_config_path(config_dict.get("config_path") or "")
    if not segments:
        return override

    project_config = get_project_config()
    return resolve_table_name_with_leaf(
        segments,
        override,
        environment or get_environment(),
        {"naming_module": project_config.naming_module},
    )


def _env_aware_schema_override(
    config_dict: Dict[str, Any],
    override: str,
    environment: Optional[str] = None,
) -> str:
    """Compose a historize ``schema_name`` override per environment.

    Routes the override through the schema generator the same way the ingest
    layer does: used directly in prod, composed with the developer sandbox in
    dev (``{sandbox}_{override}``), so a shared config stays isolated per
    developer instead of leaking a literal dev schema. Honours a custom
    ``naming_module`` (``layer="historize"``); a hook predating
    ``custom_schema_name`` keeps the override verbatim. Falls back to the
    literal override when no ``config_path`` is available.
    """
    from dlt_saga.pipeline_config.naming import (
        call_hook,
        default_generate_schema_name,
        hook_accepts_kwarg,
        load_naming_module,
    )
    from dlt_saga.project_config import get_project_config
    from dlt_saga.utility.cli.context import get_execution_context
    from dlt_saga.utility.naming import get_dev_schema, get_environment

    segments = _segments_from_config_path(config_dict.get("config_path") or "")
    if not segments:
        return override

    environment = environment or get_environment()
    # Dev composition needs the sandbox; prod ignores default_schema (the
    # override is used directly there) and a dev schema is legitimately unset.
    if environment == "prod":
        default_schema = ""
    else:
        default_schema = get_execution_context().get_schema() or get_dev_schema()

    project_config = get_project_config()
    module = load_naming_module({"naming_module": project_config.naming_module})
    if module and hasattr(module, "generate_schema_name"):
        if not hook_accepts_kwarg(module.generate_schema_name, "custom_schema_name"):
            return override
        return call_hook(
            module.generate_schema_name,
            segments,
            environment,
            default_schema,
            layer="historize",
            custom_schema_name=override,
        )
    return default_generate_schema_name(
        segments,
        environment,
        default_schema,
        layer="historize",
        custom_schema_name=override,
    )


def _apply_naming_module_historize_overrides(
    historize_config: HistorizeConfig,
    config_dict: Dict[str, Any],
    source_schema: str,
    source_table: str,
    environment: Optional[str] = None,
) -> None:
    """Populate ``historize_config.schema_name`` / ``table_name`` from a
    custom naming module's ``layer="historize"`` hooks, when present.

    The naming module owns layer-aware naming: if it returns a value
    distinct from the ingest layer, the historize layer adopts that name.
    Per-pipeline overrides already set on ``historize_config`` win — they're
    the highest-priority signal. The framework default (no naming module
    or layer-agnostic hook) leaves the config untouched and the existing
    placement-suffix logic continues to apply.
    """
    from dlt_saga.pipeline_config.naming import (
        call_hook,
        load_naming_module,
    )
    from dlt_saga.project_config import get_project_config
    from dlt_saga.utility.cli.context import get_execution_context
    from dlt_saga.utility.naming import get_dev_schema

    segments = _segments_from_config_path(config_dict.get("config_path") or "")
    if not segments:
        return

    project_config = get_project_config()
    module = load_naming_module({"naming_module": project_config.naming_module})
    if not module:
        return

    context = get_execution_context()
    environment = environment or context.get_environment() or "dev"
    # Only resolve the dev schema in dev; in prod the schema is derived from
    # segments and default_schema is unused, and a dev schema is legitimately
    # unset there (get_dev_schema raises). Pinning environment="prod" (the
    # collision guard) must not read the live dev schema.
    if environment == "prod":
        default_schema = ""
    else:
        default_schema = context.get_schema() or get_dev_schema()

    if historize_config.schema_name is None and hasattr(module, "generate_schema_name"):
        try:
            hist_schema = call_hook(
                module.generate_schema_name,
                segments,
                environment,
                default_schema,
                layer="historize",
            )
        except Exception as exc:
            logger.debug(
                "naming_module.generate_schema_name(layer='historize') raised: %s",
                exc,
            )
            hist_schema = None
        if hist_schema and hist_schema != source_schema:
            historize_config.schema_name = hist_schema

    if historize_config.table_name is None and hasattr(module, "generate_table_name"):
        try:
            hist_table = call_hook(
                module.generate_table_name,
                segments,
                environment,
                layer="historize",
            )
        except Exception as exc:
            logger.debug(
                "naming_module.generate_table_name(layer='historize') raised: %s",
                exc,
            )
            hist_table = None
        if hist_table and hist_table != source_table:
            historize_config.table_name = hist_table


def _resolve_historize_storage_path(context: Any) -> Optional[str]:
    """Resolve the effective storage_path for the historize layer.

    Resolution chain (first non-None wins):
    1. profile.historize.storage_path  (context.get_historize_storage_path())
    2. profile.storage_path            (context.get_storage_path())
    """
    return context.get_historize_storage_path() or context.get_storage_path()


def _resolve_historize_schema_access(
    config_dict: Dict[str, Any],
) -> Optional[list]:
    """Resolve the access list that applies to the historize schema.

    ``historize_schema_access`` is an overlay over ``schema_access``: the
    final list is the deduplicated union of the two. When
    ``historize_schema_access`` is unset, returns ``schema_access``
    unchanged (the default — historize gets the same grants as ingest,
    which is correct when raw and historize share one schema under
    ``placement: table_suffix``).

    Order is preserved: ingest entries come first, then any new historize
    entries. Returns ``None`` when neither list is set.
    """
    ingest_access = config_dict.get("schema_access")
    historize_access = config_dict.get("historize_schema_access")

    if not historize_access:
        return ingest_access

    base = list(ingest_access) if ingest_access else []
    seen = set(base)
    overlay = []
    for entry in historize_access:
        if entry not in seen:
            seen.add(entry)
            overlay.append(entry)
    return base + overlay


def resolve_historize_target(
    pipeline_config: PipelineConfig,
    *,
    environment: Optional[str] = None,
    source_schema: Optional[str] = None,
    source_table: Optional[str] = None,
) -> Tuple[HistorizeConfig, str, str]:
    """Resolve the historize layer's ``(schema, table)`` target for a pipeline.

    Runs the historize name-resolution chain: ``HistorizeConfig`` construction,
    the env-aware ``table_name`` / ``schema_name`` overrides, custom
    naming-module layer overrides, and the placement-strategy resolution. Stops
    short of building a
    destination — :func:`build_historize_runner` calls this and then builds one;
    collision detection (``utility/collisions.py``) calls it pinned to prod.

    Requires an active execution context (naming-module overrides and placement
    resolution read it).

    Args:
        pipeline_config: The pipeline whose historize target to resolve.
        environment: Pins resolution to a specific environment (``"prod"`` /
            ``"dev"``); when omitted it reads the active one. The collision
            guard passes ``"prod"`` for an environment-invariant verdict.
        source_schema: Override for the source (ingest) schema the historize
            target derives from; defaults to ``pipeline_config.schema_name``.
            The guard passes the config's *prod* ingest schema.
        source_table: Override for the source (ingest) table; defaults to
            ``pipeline_config.table_name``.

    Returns:
        ``(historize_config, target_schema, target_table)``. The returned
        ``historize_config`` carries the name-related mutations
        (``table_name`` / ``schema_name``) but not the ``table_format`` /
        ``storage_path`` resolution, which is destination-facing and left to
        :func:`build_historize_runner`.
    """
    config_dict = pipeline_config.config_dict

    historize_dict = config_dict.get("historize") or {}
    top_level_pk = config_dict.get("primary_key")
    if isinstance(top_level_pk, str):
        top_level_pk = [top_level_pk]
    top_level_nullable = config_dict.get("nullable_key_columns")
    if isinstance(top_level_nullable, str):
        top_level_nullable = [top_level_nullable]

    historize_config = HistorizeConfig.from_dict(
        historize_dict, top_level_pk, top_level_nullable
    )
    schema_name = (
        source_schema if source_schema is not None else pipeline_config.schema_name
    )
    table_name = (
        source_table if source_table is not None else pipeline_config.table_name
    )

    # When table_name is set, run it through the same table-name generator as
    # the source so it picks up the env prefix and any custom naming rules —
    # i.e. treat the override as a peer of the source, not a literal name.
    if historize_config.table_name:
        historize_config.table_name = _env_aware_override(
            config_dict, historize_config.table_name, environment=environment
        )

    # When schema_name is set, compose it per environment through the schema
    # generator — used directly in prod, sandbox-composed in dev — the same as
    # the ingest side, so a shared config doesn't leak a literal dev schema.
    if historize_config.schema_name:
        historize_config.schema_name = _env_aware_schema_override(
            config_dict, historize_config.schema_name, environment=environment
        )

    # Apply layer-aware naming-module overrides for the historize layer
    # (sets schema_name / table_name from a custom naming module when it
    # returns a value distinct from the ingest layer). Runs before
    # resolve_historized_target so per-pipeline overrides win, while
    # naming-module overrides supersede the placement suffix default.
    _apply_naming_module_historize_overrides(
        historize_config,
        config_dict,
        source_schema=schema_name,
        source_table=table_name,
        environment=environment,
    )

    # Resolve historize schema and table using the configured placement strategy.
    target_schema, target_table = resolve_historized_target(
        source_schema=schema_name,
        source_table=table_name,
        historize_config=historize_config,
    )
    return historize_config, target_schema, target_table


def build_historize_runner(
    pipeline_config: PipelineConfig,
    full_refresh: bool,
    partial_refresh: bool = False,
    historize_from: Optional[str] = None,
    log_prefix: Optional[str] = None,
) -> HistorizeRunner:
    """Build a HistorizeRunner from a pipeline config and execution context.

    Args:
        pipeline_config: The pipeline configuration to historize.
        full_refresh: Whether to rebuild from scratch.
        partial_refresh: Whether to do a partial rebuild from earliest
            available raw snapshot.
        historize_from: ISO date/datetime to reprocess from.

    Returns:
        A configured HistorizeRunner ready to call ``.run()``.
    """
    from dlt_saga.destinations.factory import DestinationFactory
    from dlt_saga.utility.cli.context import get_execution_context

    config_dict = pipeline_config.config_dict
    context = get_execution_context()

    # Resolve the historize (schema, table) target — the shared name-resolution
    # chain used by collision detection too. Returns the HistorizeConfig with
    # its name-related mutations already applied.
    historize_config, target_schema, target_table_name = resolve_historize_target(
        pipeline_config
    )

    destination_type = context.get_destination_type()
    schema_name = pipeline_config.schema_name

    # Resolve the effective table_format and storage_path for the historize layer
    table_format = _resolve_historize_table_format(
        historize_config, config_dict, context
    )
    storage_path = _resolve_historize_storage_path(context)

    # Set resolved table_format on the config so HistorizeSqlBuilder reads it
    historize_config.table_format = table_format

    # Pin resolved target_schema on historize_config so HistorizeRunner uses it
    # everywhere (state manager, partial refresh, etc.)
    if target_schema != schema_name and historize_config.schema_name is None:
        historize_config.schema_name = target_schema

    # Resolve the historize-layer schema_access overlay and warn loudly if
    # the overlay was declared but the historize schema isn't distinct from
    # the ingest schema — the overlay would silently leak into the ingest
    # schema's grants, mixing concerns.
    historize_access = _resolve_historize_schema_access(config_dict)
    if config_dict.get("historize_schema_access") and target_schema == schema_name:
        logger.warning(
            "historize_schema_access is set on %r but the historize schema "
            "(%s) is the same as the ingest schema. The overlay would apply "
            "to the shared schema and merge with schema_access — either "
            "consolidate into schema_access or configure placement: "
            "schema_suffix / a custom naming_module to make the historize "
            "schema distinct.",
            pipeline_config.pipeline_name,
            target_schema,
        )

    # Build dest_config_dict with historize-resolved table_format (and storage_path
    # for BigQuery Iceberg).  Both override what from_context() would read from the
    # context/profile so the destination instance reflects the historize-layer settings.
    # ``schema_access`` is set to the historize overlay so HistorizeRunner can
    # apply the right grants when syncing the historize target schema.
    dest_config_dict: Dict[str, Any] = {
        **config_dict,
        "schema_name": schema_name,
        "table_format": table_format,
    }
    if table_format == "iceberg" and storage_path:
        dest_config_dict["storage_path"] = storage_path
    if historize_access is not None:
        dest_config_dict["schema_access"] = historize_access

    destination = DestinationFactory.create_from_context(
        destination_type, context, dest_config_dict
    )
    database = getattr(destination.config, "project_id", None) or getattr(
        destination.config, "catalog", "local"
    )

    return HistorizeRunner(
        pipeline_name=pipeline_config.pipeline_name,
        historize_config=historize_config,
        destination=destination,
        database=database,
        schema=schema_name,
        source_table_name=pipeline_config.table_name,
        target_table_name=target_table_name,
        config_dict=pipeline_config.config_dict,
        full_refresh=full_refresh,
        partial_refresh=partial_refresh,
        historize_from=historize_from,
        log_prefix=log_prefix,
        deletion_key_tables=resolve_deletion_key_tables(historize_config),
    )


def resolve_deletion_key_tables(
    historize_config: HistorizeConfig,
) -> Dict[str, Tuple[str, str]]:
    """Resolve each ``deletion_keys`` pipeline to the ``(schema, table)`` it loads.

    Read from the project's enabled configs, so the names follow the active
    environment like any pipeline's. A pipeline that isn't one of them is left
    out; the runner refuses the run naming it.
    """
    if not historize_config.deletion_key_specs:
        return {}

    from dlt_saga.utility.cli.common import get_config_source
    from dlt_saga.utility.collisions import discover_enabled_configs
    from dlt_saga.utility.deletion_keys import key_pipeline_problems

    configs = discover_enabled_configs(get_config_source()) or []
    by_name = {config.pipeline_name: config for config in configs}
    problems = [
        problem
        for source in historize_config.deletion_key_specs
        if source.pipeline in by_name
        for problem in key_pipeline_problems(by_name[source.pipeline])
    ]
    if problems:
        raise ValueError("; ".join(problems))
    return {
        source.pipeline: (
            by_name[source.pipeline].schema_name,
            by_name[source.pipeline].table_name,
        )
        for source in historize_config.deletion_key_specs
        if source.pipeline in by_name
    }
