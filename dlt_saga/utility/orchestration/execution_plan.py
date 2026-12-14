"""Execution plan management for orchestrator/worker pattern.

This module manages the execution plan used for coordinating distributed
pipeline execution.  It stores plans via the configured Destination
abstraction (BigQuery, Snowflake, etc.) — no direct database imports.
"""

import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from dlt_saga.pipeline_config import PipelineConfig
from dlt_saga.utility.cli.logging import YELLOW, colorize
from dlt_saga.utility.secrets.redaction import redact

logger = logging.getLogger(__name__)

# Cluster columns for the execution-plan (plans) table — single source of truth
# shared by the create-time DDL (``ensure_tables``) and ``saga maintenance``'s
# clustering reconcile. A worker's reads filter on (execution_id, task_index);
# the reads spanning executions (notify, report, state:failed) bound the
# log_timestamp partition.
PLANS_CLUSTER_COLUMNS = ["execution_id", "task_index"]

# Compaction metadata for ``saga maintenance`` — single source of truth shared
# with the log compactor (``dlt_saga/maintenance.py``). Every read takes the
# latest row per key (the view of ``_ensure_view_exists``, or the same
# deduplication inline), so a superseded non-terminal
# row (``pending``/``running`` with a later row for the same key) is never
# observed and collapses losslessly to the newest row. ``{a}`` in the order
# expression is the row alias, filled in by the compactor.
PLANS_KEY_COLUMNS = ["execution_id", "task_index", "pipeline_identifier"]
PLANS_TERMINAL_STATUSES = ["completed", "failed", "abandoned"]
PLANS_ORDER_EXPR = "{a}.log_timestamp"
PLANS_STATUS_COLUMN = "status"

# Stale-task reconciliation metadata. A crashed worker (``running``) or a task no
# worker ever picked up (``pending``) leaves a dangling non-terminal row that is
# the latest for its key — collapse can't touch it (nothing supersedes it), so
# ``saga maintenance`` relabels it to a terminal ``abandoned`` status once it is
# older than the stale cutoff. ``failed`` is intentionally *not* used: it is
# reserved for genuine, worker-reported failures. Reasons are keyed by the
# original status (``{hours}`` placeholder); the reconciler prefixes them.
PLANS_NONTERMINAL_STATUSES = ["pending", "running"]
PLANS_ABANDONED_STATUS = "abandoned"
PLANS_STALE_HOURS = 24
PLANS_STALE_REASONS = {
    "running": "no terminal status recorded within {hours}h; worker presumed crashed",
    "pending": "never started; no worker picked it up within {hours}h",
}


@dataclass
class _TaskRow:
    """One pipeline's plan row as a worker holds it between status writes."""

    pipeline_type: str
    pipeline_identifier: str
    table_name: str
    config_json: Any
    started_at: Optional[Any] = None
    completed_at: Optional[Any] = None


def encode_stored_config(config: Dict[str, Any]) -> str:
    """Serialise a pipeline config for the plans table's ``config_json`` cell.

    The cell holds the config's JSON text as a JSON *string*, not as an object:
    a native JSON column may reorder an object's members (BigQuery returns them
    sorted), and a config's key order is meaningful — ``columns:`` is the
    positional schema of a headerless CSV. A string comes back byte for byte.
    """
    return json.dumps(json.dumps(config))


def decode_stored_config(value: Any) -> Dict[str, Any]:
    """Read a ``config_json`` cell back into a config dict.

    Accepts every shape a destination hands back: the JSON string written by
    :func:`encode_stored_config` (already unwrapped to the config's JSON text by
    drivers that parse JSON cells, still wrapped where the column is text), and
    the object that plan rows written before it hold.

    Raises:
        ValueError: If the cell holds text that is not valid JSON.
    """
    while isinstance(value, str):
        value = json.loads(value)
    return value if isinstance(value, dict) else {}


def _group_into_task_units(
    pipeline_configs: List[PipelineConfig],
) -> List[List[PipelineConfig]]:
    """Bundle pipelines into task units for orchestration.

    Each task unit becomes one task index — either a single pipeline (no
    ``task_group``) or all pipelines sharing the same ``task_group``. Group
    membership preserves first-seen order so task-group composition is
    deterministic; cross-unit ordering is decided later by interleaving.
    A pipeline's ``historize.deletion_keys`` pipelines join its unit.
    """
    from dlt_saga.utility.deletion_keys import merge_key_pipeline_units

    grouped: Dict[str, List[PipelineConfig]] = {}
    units: List[List[PipelineConfig]] = []
    for config in pipeline_configs:
        task_group = config.config_dict.get("task_group")
        if task_group:
            if task_group not in grouped:
                grouped[task_group] = []
                units.append(grouped[task_group])
            grouped[task_group].append(config)
        else:
            units.append([config])
    return merge_key_pipeline_units(units)


@dataclass
class ExecutionMetadata:
    """Execution-level metadata for an orchestration run.

    Captures what was requested (selection criteria, command) and the context
    in which it ran (environment, profile, target). This is stored once per
    execution in the _saga_executions table.

    ``start_value_override`` and ``end_value_override`` are runtime overrides
    that the worker would otherwise miss (Cloud Run only forwards a fixed set
    of env vars). They are baked into each pipeline's stored config_json so
    workers pick them up when reconstructing the PipelineConfig.
    """

    select_criteria: Optional[str] = None
    command: str = "ingest"
    environment: Optional[str] = None
    profile: Optional[str] = None
    target: Optional[str] = None
    start_value_override: Optional[str] = None
    end_value_override: Optional[str] = None


class ExecutionPlanManager:
    """Manages execution plans for orchestrator/worker coordination.

    Uses the Destination abstraction for all SQL execution, DDL, and type
    mapping — following the same pattern as HistorizeStateManager.

    The execution plan table stores which pipelines to run and tracks their status.
    Each row represents one pipeline to be executed by a specific task.

    The executions table stores execution-level metadata (one row per execution):
    what was requested, by whom, and in what context.
    """

    def __init__(self, destination: Any, schema: str = "dlt_orchestration"):
        """Initialize the execution plan manager.

        Args:
            destination: Destination instance for SQL execution and dialect.
            schema: Schema/dataset for orchestration tables.
        """
        from dlt_saga.project_config import (
            get_execution_plans_table_name,
            get_execution_plans_view_name,
            get_executions_table_name,
        )

        self.destination = destination
        self.schema = schema
        plans_view = get_execution_plans_view_name()
        self.plans_table_id = destination.get_full_table_id(
            schema, get_execution_plans_table_name()
        )
        self.plans_view_name = plans_view
        self.plans_view_id = destination.get_full_table_id(schema, plans_view)
        self.executions_table_id = destination.get_full_table_id(
            schema, get_executions_table_name()
        )
        # The plan rows of the tasks this process was assigned, by
        # (execution_id, task_index).
        self._task_rows: Dict[Tuple[str, int], List[_TaskRow]] = {}

    def _t(self, logical_type: str) -> str:
        """Shorthand for destination type name."""
        return self.destination.type_name(logical_type)

    def ensure_table_exists(self):
        """Ensure the orchestration tables and view exist.

        Uses CREATE TABLE IF NOT EXISTS, so safe to call repeatedly.

        Table schema:
        - log_timestamp: When this log entry was created (for partitioning)
        - execution_id: Unique ID for this execution run
        - task_index: Which worker task should execute this pipeline
        - pipeline_type: Pipeline group (google_sheets, filesystem, etc.)
        - pipeline_identifier: Unique identifier (file path, etc.)
        - table_name: Derived table name
        - config_json: Full configuration, as a JSON string (see
          ``encode_stored_config``)
        - status: pending/running/completed/failed
        - started_at: When execution started
        - completed_at: When execution completed
        - error_message: Error details if failed
        - is_orchestrated: True for orchestrator/worker runs, False for local
        - notified_at: When `saga notify` reported this execution (NULL = unreported)
          runs recorded directly. NULL on legacy rows is read as orchestrated.
        """
        d = self.destination
        d.ensure_schema_exists(self.schema)

        # Plans table (append-only log pattern)
        plans_ddl = f"""
            CREATE TABLE IF NOT EXISTS {self.plans_table_id} (
                log_timestamp {self._t("timestamp")} NOT NULL,
                execution_id {self._t("string")} NOT NULL,
                task_index {self._t("int64")} NOT NULL,
                pipeline_type {self._t("string")} NOT NULL,
                pipeline_identifier {self._t("string")} NOT NULL,
                table_name {self._t("string")} NOT NULL,
                config_json {d.json_type_name()} NOT NULL,
                status {self._t("string")} NOT NULL,
                started_at {self._t("timestamp")},
                completed_at {self._t("timestamp")},
                error_message {self._t("string")},
                is_orchestrated {self._t("bool")}
            )
            {d.partition_cluster_ddl("log_timestamp", PLANS_CLUSTER_COLUMNS)}
        """
        d.execute_sql(plans_ddl, self.schema)

        # Executions metadata table
        exec_ddl = f"""
            CREATE TABLE IF NOT EXISTS {self.executions_table_id} (
                execution_id {self._t("string")} NOT NULL,
                created_at {self._t("timestamp")} NOT NULL,
                command {self._t("string")} NOT NULL,
                pipeline_count {self._t("int64")} NOT NULL,
                task_count {self._t("int64")} NOT NULL,
                select_criteria {self._t("string")},
                environment {self._t("string")},
                profile {self._t("string")},
                target {self._t("string")},
                start_value_override {self._t("string")},
                end_value_override {self._t("string")},
                is_orchestrated {self._t("bool")},
                notified_at {self._t("timestamp")}
            )
        """
        d.execute_sql(exec_ddl, self.schema)

        # Backfill the is_orchestrated column on tables created before it
        # existed (CREATE IF NOT EXISTS won't alter them). Best-effort.
        from dlt_saga.project_config import (
            get_execution_plans_table_name,
            get_executions_table_name,
        )

        self._ensure_columns(
            get_execution_plans_table_name(), [("is_orchestrated", "bool")]
        )
        self._ensure_columns(
            get_executions_table_name(),
            [
                ("is_orchestrated", "bool"),
                ("start_value_override", "string"),
                ("end_value_override", "string"),
                # When `saga notify` last reported this execution. NULL means
                # unreported, which is what a sweep selects on — see notify.py.
                ("notified_at", "timestamp"),
            ],
        )

        # View for latest status per pipeline per execution
        self._ensure_view_exists()

    def _ensure_columns(
        self, table_name: str, columns: Sequence[Tuple[str, str]]
    ) -> None:
        """Add any of *columns* missing from an existing table (best-effort).

        One introspection per table rather than per column: on BigQuery
        ``list_table_columns`` is an INFORMATION_SCHEMA query job, so asking
        about four columns separately cost four jobs — around a second each —
        to answer what one job answers.

        Fresh tables already have every column from CREATE; this only matters
        for tables that predate one. Swallows errors (e.g. a destination
        without column introspection) so it never breaks a run, and a failed
        ALTER on one column does not skip the rest.
        """
        d = self.destination
        try:
            existing = {
                c[0].lower() for c in d.list_table_columns(self.schema, table_name)
            }
        except Exception as e:
            logger.debug(f"Could not read columns of {table_name}: {e}")
            return

        for column, logical_type in columns:
            if column.lower() in existing:
                continue
            try:
                d.add_column(self.schema, table_name, column, self._t(logical_type))
                logger.debug(f"Added column {column} to {self.schema}.{table_name}")
            except Exception as e:
                logger.debug(f"Could not add column {column} to {table_name}: {e}")

    def _ensure_view_exists(self):
        """Create or replace the current-status view.

        Uses a window function to select the most recent log entry per
        (execution_id, task_index, pipeline_identifier) combination.
        """
        view_sql = f"""
            SELECT *
            FROM {self.plans_table_id}
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY execution_id, task_index, pipeline_identifier
                ORDER BY log_timestamp DESC
            ) = 1
        """
        try:
            self.destination.create_or_replace_view(
                self.schema, self.plans_view_name, view_sql
            )
        except Exception as e:
            logger.warning(f"Could not create view {self.plans_view_name}: {e}")

    def _log_task_mapping(self, rows_to_insert: List[Dict]):
        """Log mapping for task index to pipeline(s)."""
        sorted_rows = sorted(rows_to_insert, key=lambda x: x["task_index"])

        from itertools import groupby

        logger.info("Task index to pipeline mapping:")
        for task_idx, group in groupby(sorted_rows, key=lambda x: x["task_index"]):
            pipelines = [
                f"{row['table_name']} ({row['pipeline_type']})" for row in group
            ]
            if len(pipelines) == 1:
                logger.info(f"  Task {task_idx}: {pipelines[0]}")
            else:
                logger.info(
                    f"  Task {task_idx}: {len(pipelines)} pipelines - {', '.join(pipelines)}"
                )

    def _format_sql_value(self, value: Any) -> str:
        """Format a Python value as a SQL literal."""
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, int):
            return str(value)
        return f"'{self.destination.escape_string_literal(str(value))}'"

    @staticmethod
    def _config_overrides_from_metadata(
        metadata: "ExecutionMetadata",
    ) -> Dict[str, Any]:
        """Project runtime overrides off ExecutionMetadata into a dict.

        These get merged into each pipeline's stored config_json so the worker
        side picks them up — Cloud Run only forwards a fixed set of env vars,
        so the orchestrator's CLI flags don't otherwise reach workers.
        """
        overrides: Dict[str, Any] = {}
        if metadata.start_value_override:
            overrides["start_value_override"] = metadata.start_value_override
        if metadata.end_value_override:
            overrides["end_value_override"] = metadata.end_value_override
        return overrides

    @staticmethod
    def _interleave_task_units(
        task_units: List[List[PipelineConfig]],
    ) -> List[List[PipelineConfig]]:
        """Round-robin a list of task units across destination schemas.

        A task unit is the list of pipelines that share a single Cloud Run
        task — either a one-element list (a singleton pipeline) or a
        task_group's pipelines. Consecutive task indices should target
        different schemas so that Cloud Run's parallelism cap doesn't fire
        N simultaneous writers at the same ``_dlt_pipeline_state`` table
        (a contention point on every dlt destination, regardless of vendor).

        A unit's schema key is taken from its first pipeline. Task groups
        with mixed schemas (rare) are bucketed by that first pipeline; no
        worse than today's behavior where they weren't interleaved at all.
        """
        by_schema: Dict[str, List[List[PipelineConfig]]] = {}
        for unit in task_units:
            schema_key = unit[0].schema_name if unit else ""
            by_schema.setdefault(schema_key, []).append(unit)

        interleaved: List[List[PipelineConfig]] = []
        iters = [iter(units) for units in by_schema.values()]
        while iters:
            remaining = []
            for it in iters:
                unit = next(it, None)
                if unit is not None:
                    interleaved.append(unit)
                    remaining.append(it)
            iters = remaining
        return interleaved

    def create_execution_plan(
        self,
        pipeline_configs: List[PipelineConfig],
        metadata: Optional[ExecutionMetadata] = None,
        execution_id: Optional[str] = None,
    ) -> str:
        """Create a new execution plan for the given pipeline configs.

        Pipelines with the same task_group are assigned to the same task index
        and will run in parallel in the same worker task.

        Args:
            pipeline_configs: List of PipelineConfig objects to execute
            metadata: Optional execution-level metadata (select criteria, command, etc.)
            execution_id: Optional explicit execution ID. If not provided, a UUID is auto-generated.

        Returns:
            execution_id: Unique ID for this execution
        """
        execution_id = execution_id or str(uuid.uuid4())
        logger.debug(
            f"Creating execution plan {execution_id} for {len(pipeline_configs)} pipelines"
        )

        # Bake runtime overrides from metadata into each pipeline's stored
        # config_json so workers pick them up on the other side of the
        # orchestrator → Cloud Run hop. Workers don't see the orchestrator's
        # CLI flags; the only state they receive is the plan row.
        meta = metadata or ExecutionMetadata()
        config_overrides = self._config_overrides_from_metadata(meta)

        def _build_stored_config(config: PipelineConfig) -> Dict[str, Any]:
            return {
                **config.config_dict,
                **config_overrides,
                "pipeline_name": config.pipeline_name,
                "schema_name": config.schema_name,
                # Freeze the resolved disposition into the plan so a worker
                # loads exactly what the orchestrator selected on, even if the
                # framework default changes between the two.
                "write_disposition": config.raw_write_disposition,
            }

        # Build task units: every singleton is a 1-element unit, every
        # task_group is an N-element unit. Round-robin across them by
        # destination schema so consecutive task indices target different
        # schemas — see ``_interleave_task_units`` and #85.
        task_units = _group_into_task_units(pipeline_configs)
        rows_to_insert = []

        for task_index, unit in enumerate(self._interleave_task_units(task_units)):
            if len(unit) > 1:
                # Surface the group name from the first pipeline. Helpful for
                # operators tailing logs. A unit without one was formed by
                # historize.deletion_keys.
                group_name = unit[0].config_dict.get("task_group")
                label = f"Task group '{group_name}'" if group_name else "Linked"
                logger.info(
                    f"{label}: {len(unit)} pipelines "
                    f"will run in parallel in task {task_index}"
                )
            for config in unit:
                rows_to_insert.append(
                    {
                        "execution_id": execution_id,
                        "task_index": task_index,
                        "pipeline_type": config.pipeline_group,
                        "pipeline_identifier": config.identifier,
                        "table_name": config.table_name,
                        "config_json": encode_stored_config(
                            _build_stored_config(config)
                        ),
                        "status": "pending",
                    }
                )

        if config_overrides:
            override_summary = ", ".join(
                f"{k}={v}" for k, v in config_overrides.items()
            )
            logger.info(f"Baked runtime overrides into plan: {override_summary}")

        # Build INSERT using SQL literals (same approach as HistorizeStateManager)
        d = self.destination
        now = d.current_timestamp_expression()
        value_clauses = []
        for row in rows_to_insert:
            parse_json = d.parse_json_expression(
                self._format_sql_value(row["config_json"])
            )
            value_clauses.append(
                f"({now}, "
                f"{self._format_sql_value(row['execution_id'])}, "
                f"{self._format_sql_value(row['task_index'])}, "
                f"{self._format_sql_value(row['pipeline_type'])}, "
                f"{self._format_sql_value(row['pipeline_identifier'])}, "
                f"{self._format_sql_value(row['table_name'])}, "
                f"{parse_json}, "
                f"{self._format_sql_value(row['status'])}, "
                f"NULL, NULL, NULL, TRUE)"
            )

        # An empty selection is still a plan: only its execution row is written,
        # so the id resolves to task_count 0 rather than to nothing.
        statements = []
        if value_clauses:
            statements.append(f"""
                INSERT INTO {self.plans_table_id}
                (log_timestamp, execution_id, task_index, pipeline_type,
                 pipeline_identifier, table_name, config_json, status,
                 started_at, completed_at, error_message, is_orchestrated)
                VALUES
                {",".join(value_clauses)}
            """)

        # Insert execution-level metadata (meta was already initialized above)
        meta_sql = f"""
            INSERT INTO {self.executions_table_id}
            (execution_id, created_at, command, pipeline_count, task_count,
             select_criteria, environment, profile, target,
             start_value_override, end_value_override, is_orchestrated)
            VALUES (
                {self._format_sql_value(execution_id)},
                {now},
                {self._format_sql_value(meta.command)},
                {self._format_sql_value(len(rows_to_insert))},
                {self._format_sql_value(len(task_units))},
                {self._format_sql_value(meta.select_criteria)},
                {self._format_sql_value(meta.environment)},
                {self._format_sql_value(meta.profile)},
                {self._format_sql_value(meta.target)},
                {self._format_sql_value(meta.start_value_override)},
                {self._format_sql_value(meta.end_value_override)},
                TRUE
            )
        """
        statements.append(meta_sql)
        self._write_creating_tables_on_failure(statements)

        logger.info(
            f"Created execution plan {colorize(execution_id, YELLOW)} "
            f"with {len(rows_to_insert)} tasks"
        )
        self._log_task_mapping(rows_to_insert)

        return execution_id

    def record_local_run(
        self,
        results: List[Dict[str, Any]],
        metadata: Optional[ExecutionMetadata] = None,
        execution_id: Optional[str] = None,
    ) -> Optional[str]:
        """Record a local (non-orchestrated) run's per-pipeline outcomes.

        Unlike ``create_execution_plan`` (which plans pending tasks for remote
        workers), this writes terminal-state rows directly — one
        ``_saga_execution_plans`` row per pipeline plus one ``_saga_executions``
        row — all flagged ``is_orchestrated = FALSE``. ``pending``/``running``
        states are skipped; local runs are synchronous, so only the final
        ``completed``/``failed`` outcome is recorded.

        Best-effort: any failure here is logged and swallowed so it can never
        break the run it's reporting on.

        Args:
            results: One dict per pipeline with keys ``pipeline_type``,
                ``pipeline_identifier``, ``table_name``, ``status``
                (``completed``/``failed``), and optional ``error_message``.
            metadata: Execution-level metadata (command, selection, context).
            execution_id: Optional explicit ID; a UUID is generated otherwise.

        Returns:
            The execution_id, or None if there was nothing to record.
        """
        if not results:
            return None

        execution_id = execution_id or str(uuid.uuid4())
        meta = metadata or ExecutionMetadata()
        d = self.destination
        now = d.current_timestamp_expression()
        empty_json = d.parse_json_expression(self._format_sql_value("{}"))

        value_clauses = []
        for task_index, row in enumerate(results):
            value_clauses.append(
                f"({now}, "
                f"{self._format_sql_value(execution_id)}, "
                f"{self._format_sql_value(task_index)}, "
                f"{self._format_sql_value(row['pipeline_type'])}, "
                f"{self._format_sql_value(row['pipeline_identifier'])}, "
                f"{self._format_sql_value(row['table_name'])}, "
                f"{empty_json}, "
                f"{self._format_sql_value(row['status'])}, "
                f"{now}, {now}, "
                f"{self._format_sql_value(redact(row.get('error_message') or ''))}, "
                f"FALSE)"
            )

        plans_sql = f"""
            INSERT INTO {self.plans_table_id}
            (log_timestamp, execution_id, task_index, pipeline_type,
             pipeline_identifier, table_name, config_json, status,
             started_at, completed_at, error_message, is_orchestrated)
            VALUES
            {",".join(value_clauses)}
        """
        meta_sql = f"""
            INSERT INTO {self.executions_table_id}
            (execution_id, created_at, command, pipeline_count, task_count,
             select_criteria, environment, profile, target,
             start_value_override, end_value_override, is_orchestrated)
            VALUES (
                {self._format_sql_value(execution_id)},
                {now},
                {self._format_sql_value(meta.command)},
                {self._format_sql_value(len(results))},
                {self._format_sql_value(len(results))},
                {self._format_sql_value(meta.select_criteria)},
                {self._format_sql_value(meta.environment)},
                {self._format_sql_value(meta.profile)},
                {self._format_sql_value(meta.target)},
                {self._format_sql_value(meta.start_value_override)},
                {self._format_sql_value(meta.end_value_override)},
                FALSE
            )
        """

        try:
            self._write_creating_tables_on_failure([plans_sql, meta_sql])
        except Exception as e:
            # The tables were created or migrated before the failing attempt,
            # so "they don't exist yet" is ruled out and this is a genuine
            # problem worth surfacing (e.g. a SQL dialect mismatch), even though
            # the path stays best-effort and never breaks the run it reports on.
            logger.warning(f"Could not record local run {execution_id}: {e}")
            return None
        logger.debug(
            f"Recorded local run {execution_id} with {len(results)} pipeline(s)"
        )
        return execution_id

    def _write_creating_tables_on_failure(self, statements: Sequence[str]) -> None:
        """Run the writes of one plan or run record, bootstrapping only if needed.

        ``ensure_table_exists()`` is two CREATE IF NOT EXISTS, the column
        checks and a view replace, each a job of its own, and nothing it does
        is missing in the steady state. So the writes run first, and the
        tables are created or migrated only when one fails, after which the
        failed statement and those after it run again. A statement that
        already succeeded is not repeated.

        Raises:
            Exception: the bootstrap failed, or a statement failed again after it.
        """
        d = self.destination
        done = 0
        try:
            for sql in statements:
                d.execute_sql(sql, self.schema)
                done += 1
            return
        except Exception as write_error:
            logger.debug("Plan write failed (%s); initialising the tables", write_error)
        self.ensure_table_exists()
        for sql in statements[done:]:
            d.execute_sql(sql, self.schema)

    def get_task_assignment(
        self, execution_id: str, task_index: int
    ) -> List[PipelineConfig]:
        """Get the pipeline configs assigned to a specific task.

        A task may have multiple pipelines if they share a task_group.

        Args:
            execution_id: Execution plan ID
            task_index: Task index (from CLOUD_RUN_TASK_INDEX / SAGA_TASK_INDEX)

        Returns:
            List of PipelineConfig objects assigned to this task (empty if none found)
        """
        try:
            rows = self._read_task_rows(execution_id, task_index)
            # Kept for the status writes that follow, so they don't read the
            # same rows back (see _log_status_rows).
            self._task_rows[(execution_id, int(task_index))] = rows

            pipeline_configs = []
            for row in sorted(rows, key=lambda r: r.table_name or ""):
                config_dict = decode_stored_config(row.config_json)

                pipeline_group = row.pipeline_type
                pipeline_configs.append(
                    PipelineConfig(
                        pipeline_group=pipeline_group,
                        pipeline_name=config_dict.get(
                            "pipeline_name",
                            f"{pipeline_group}__{row.table_name}",
                        ),
                        table_name=row.table_name,
                        identifier=row.pipeline_identifier,
                        config_dict=config_dict,
                        enabled=config_dict.get("enabled", True),
                        tags=config_dict.get("tags", []),
                        schema_name=config_dict.get("schema_name", ""),
                        adapter=config_dict.get("adapter"),
                        source_type="execution_plan",
                    )
                )

            if not pipeline_configs:
                logger.warning(
                    f"No task assignments found for execution {execution_id}, "
                    f"task {task_index}"
                )

            return pipeline_configs

        except Exception as e:
            logger.error(f"Failed to get task assignment: {e}")
            raise

    def _read_task_rows(self, execution_id: str, task_index: int) -> List["_TaskRow"]:
        """The latest plan row of each pipeline in a task.

        Read from the plans table with the task filter inside the
        deduplication, not through the latest-per-key view: the table is
        clustered on (execution_id, task_index), and a filter applied outside
        the view's window is not certain to reach the scan.
        """
        safe_eid = self.destination.escape_string_literal(execution_id)
        query = f"""
            SELECT
                pipeline_type,
                pipeline_identifier,
                table_name,
                config_json,
                started_at,
                completed_at
            FROM {self.plans_table_id}
            WHERE execution_id = '{safe_eid}'
              AND task_index = {int(task_index)}
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY pipeline_identifier
                ORDER BY log_timestamp DESC
            ) = 1
            ORDER BY pipeline_identifier
        """
        return [
            _TaskRow(
                pipeline_type=row.pipeline_type,
                pipeline_identifier=row.pipeline_identifier,
                table_name=row.table_name,
                config_json=row.config_json,
                started_at=row.started_at,
                completed_at=row.completed_at,
            )
            for row in self.destination.execute_sql(query, self.schema)
        ]

    def update_task_status(
        self,
        execution_id: str,
        task_index: int,
        status: str,
        error_message: Optional[str] = None,
    ):
        """Log one status change for every pipeline in a task (append-only).

        Used for task-wide transitions such as ``running``. A task's final
        outcome is per pipeline — see :meth:`record_pipeline_outcomes`.

        Args:
            execution_id: Execution plan ID
            task_index: Task index
            status: New status (pending/running/completed/failed)
            error_message: Optional error message if failed
        """
        self._log_status_rows(
            execution_id, task_index, lambda identifier: (status, error_message)
        )

    def record_pipeline_outcomes(
        self,
        execution_id: str,
        task_index: int,
        outcomes: Dict[str, Tuple[str, Optional[str]]],
    ):
        """Log each pipeline's own final status within a task (append-only).

        A task group's members succeed and fail independently, and the report
        and ``state:failed`` judge each pipeline by its own row, so one failing
        member must not mark the others failed.

        Args:
            execution_id: Execution plan ID
            task_index: Task index
            outcomes: ``(status, error_message)`` per ``pipeline_identifier``.
                Pipelines of the task missing from it are left unchanged.
        """
        self._log_status_rows(execution_id, task_index, outcomes.get)

    def _log_status_rows(
        self,
        execution_id: str,
        task_index: int,
        status_for: Callable[[str], Optional[Tuple[str, Optional[str]]]],
    ):
        """Append a status row per pipeline of a task, in one INSERT.

        One statement rather than one per pipeline: the termination path writes
        a large task group's statuses inside the few seconds a container gets
        between SIGTERM and SIGKILL. Best-effort — failures are logged, never
        raised.

        Args:
            execution_id: Execution plan ID
            task_index: Task index
            status_for: ``(status, error_message)`` for a pipeline identifier,
                or None to leave that pipeline's status unchanged.
        """
        d = self.destination

        try:
            # A worker already holds its task's rows from get_task_assignment;
            # any other caller reads them.
            rows = self._task_rows.get((execution_id, int(task_index)))
            if rows is None:
                rows = self._read_task_rows(execution_id, task_index)

            if not rows:
                logger.warning(
                    f"No existing data found for execution {execution_id}, "
                    f"task {task_index}"
                )
                return

            value_clauses = []
            statuses = set()
            for current_data in rows:
                outcome = status_for(current_data.pipeline_identifier)
                if outcome is None:
                    continue
                status, error_message = outcome
                statuses.add(status)
                value_clauses.append(
                    self._status_row_sql(
                        current_data, execution_id, task_index, status, error_message
                    )
                )

            if not value_clauses:
                return

            insert_sql = f"""
                INSERT INTO {self.plans_table_id}
                (log_timestamp, execution_id, task_index, pipeline_type,
                 pipeline_identifier, table_name, config_json, status,
                 started_at, completed_at, error_message, is_orchestrated)
                VALUES
                {",".join(value_clauses)}
            """
            d.execute_sql(insert_sql, self.schema)

            pipeline_count = len(value_clauses)
            pipeline_word = "pipeline" if pipeline_count == 1 else "pipelines"
            logger.debug(
                f"Logged status change for task {task_index} "
                f"({pipeline_count} {pipeline_word}): {', '.join(sorted(statuses))}"
            )

        except Exception as e:
            logger.error(f"Failed to log status change: {e}")
            # Don't raise - status updates are best-effort

    def _status_row_sql(
        self,
        current_data: Any,
        execution_id: str,
        task_index: int,
        status: str,
        error_message: Optional[str],
    ) -> str:
        """The ``VALUES`` tuple appending ``status`` for one plan row."""
        d = self.destination
        now = d.current_timestamp_expression()
        # Stamped here and kept on the row, so a later status of the same
        # pipeline carries them without reading the previous row back.
        if status == "running" and not current_data.started_at:
            current_data.started_at = datetime.now(timezone.utc)
        if status in ("completed", "failed"):
            current_data.completed_at = datetime.now(timezone.utc)
        started_at_sql = self._format_sql_value(current_data.started_at)
        completed_at_sql = self._format_sql_value(current_data.completed_at)

        # Re-encoded rather than passed through: the cell reads back as the
        # config's JSON text, which parsed as-is would be stored as an object.
        stored_config = encode_stored_config(
            decode_stored_config(current_data.config_json)
        )
        parse_json = d.parse_json_expression(self._format_sql_value(stored_config))

        return f"""(
            {now},
            {self._format_sql_value(execution_id)},
            {int(task_index)},
            {self._format_sql_value(current_data.pipeline_type)},
            {self._format_sql_value(current_data.pipeline_identifier)},
            {self._format_sql_value(current_data.table_name)},
            {parse_json},
            {self._format_sql_value(status)},
            {started_at_sql},
            {completed_at_sql},
            {self._format_sql_value(redact(error_message or ""))},
            TRUE
        )"""

    def get_execution_summary(self, execution_id: str) -> Dict:
        """Get summary statistics for an execution.

        Args:
            execution_id: Execution plan ID

        Returns:
            Dict with counts by status
        """
        safe_eid = self.destination.escape_string_literal(execution_id)
        query = f"""
            SELECT
                status,
                COUNT(*) as count
            FROM {self.plans_view_id}
            WHERE execution_id = '{safe_eid}'
            GROUP BY status
        """

        results = self.destination.execute_sql(query, self.schema)

        summary = {
            "pending": 0,
            "running": 0,
            "completed": 0,
            "failed": 0,
            "abandoned": 0,
        }

        for row in results:
            summary[row.status] = row.count

        return summary
