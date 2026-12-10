"""Tests for ExecutionPlanManager (orchestrator-side plan creation)."""

import json

import pytest

from dlt_saga.pipeline_config.base_config import PipelineConfig
from dlt_saga.utility.orchestration.execution_plan import (
    ExecutionMetadata,
    ExecutionPlanManager,
    decode_stored_config,
    encode_stored_config,
)


class _RecordingDestination:
    """Minimal stand-in for a Destination, capturing executed SQL."""

    def __init__(self):
        self.sql_calls: list[str] = []

    def escape_string_literal(self, value: str) -> str:
        # Backslash dialect (BigQuery/Databricks), matching Destination base.
        return (
            value.replace("\\", "\\\\")
            .replace("'", "\\'")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\t", "\\t")
            .replace("\x00", "")
        )

    def get_full_table_id(self, schema: str, table: str) -> str:
        return f"{schema}.{table}"

    def type_name(self, logical_type: str) -> str:
        return logical_type.upper()

    def json_type_name(self) -> str:
        return "JSON"

    def partition_ddl(self, column: str) -> str:
        return ""

    def cluster_ddl(self, columns) -> str:
        return ""

    def partition_cluster_ddl(self, partition_column, cluster_columns) -> str:
        parts = []
        if partition_column:
            parts.append(self.partition_ddl(partition_column))
        if cluster_columns:
            parts.append(self.cluster_ddl(cluster_columns))
        return "\n".join(p for p in parts if p)

    def ensure_schema_exists(self, schema: str) -> None:
        pass

    def current_timestamp_expression(self) -> str:
        return "CURRENT_TIMESTAMP()"

    def parse_json_expression(self, value_sql: str) -> str:
        return f"PARSE_JSON({value_sql})"

    def create_or_replace_view(self, schema: str, name: str, sql: str) -> None:
        pass

    def execute_sql(self, sql: str, schema: str = ""):
        self.sql_calls.append(sql)
        return []


def _make_config(name: str, schema_name: str = "dlt_api", **extra) -> PipelineConfig:
    return PipelineConfig(
        pipeline_group="api",
        pipeline_name=f"api__{name}",
        table_name=name,
        identifier=f"api/{name}",
        config_dict={"write_disposition": "append", **extra},
        enabled=True,
        tags=[],
        schema_name=schema_name,
    )


def _extract_json_literals(sql_calls: list[str]) -> list[str]:
    """Pull the text of every embedded JSON literal out of captured SQL."""
    marker = "PARSE_JSON('"
    found = []
    for sql in sql_calls:
        parts = sql.split(marker)
        # First chunk is everything before the first PARSE_JSON; skip it.
        for chunk in parts[1:]:
            end = chunk.find("')")
            if end < 0:
                continue
            # Un-escape the SQL string literal written by _format_sql_value
            found.append(chunk[:end].replace("''", "'").replace("\\\\", "\\"))
    return found


def _extract_stored_configs(sql_calls: list[str]) -> list[dict]:
    """Decode every config embedded in captured INSERT statements."""
    found = []
    for payload in _extract_json_literals(sql_calls):
        try:
            found.append(decode_stored_config(payload))
        except json.JSONDecodeError:
            continue
    return found


@pytest.mark.unit
class TestPlansTableDdl:
    """The `_saga_execution_plans` DDL must reconcile partition/cluster per
    destination, not emit both raw (Databricks rejects the combination)."""

    def test_ddl_routes_through_partition_cluster_reconciler(self):
        dest = _RecordingDestination()
        dest.partition_ddl = lambda *a, **k: pytest.fail(
            "partition_ddl called directly — must go through partition_cluster_ddl"
        )
        dest.cluster_ddl = lambda *a, **k: pytest.fail(
            "cluster_ddl called directly — must go through partition_cluster_ddl"
        )
        dest.partition_cluster_ddl = lambda partition, cluster: "<<RECONCILED>>"

        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")
        manager.ensure_table_exists()

        plans_ddl = next(
            sql for sql in dest.sql_calls if "CREATE TABLE IF NOT EXISTS" in sql
        )
        assert "<<RECONCILED>>" in plans_ddl


@pytest.mark.unit
class TestExecutionPlanOverrideBakeIn:
    """`saga ingest --orchestrate --start-value-override` must reach workers.

    Cloud Run workers don't see the orchestrator's CLI flags; the only state
    they pick up is the per-pipeline config_json from the plan table. Verify
    that orchestrator-supplied overrides are baked into stored_config.
    """

    def test_overrides_baked_into_stored_config(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan(
            [_make_config("orders"), _make_config("customers")],
            metadata=ExecutionMetadata(
                command="ingest",
                start_value_override="202604",
                end_value_override="202612",
            ),
        )

        stored = _extract_stored_configs(dest.sql_calls)
        pipeline_configs = [c for c in stored if "pipeline_name" in c]
        assert len(pipeline_configs) == 2
        for cfg in pipeline_configs:
            assert cfg["start_value_override"] == "202604"
            assert cfg["end_value_override"] == "202612"

    def test_no_overrides_when_metadata_empty(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan(
            [_make_config("orders")], metadata=ExecutionMetadata()
        )

        stored = _extract_stored_configs(dest.sql_calls)
        pipeline_configs = [c for c in stored if "pipeline_name" in c]
        assert len(pipeline_configs) == 1
        assert "start_value_override" not in pipeline_configs[0]
        assert "end_value_override" not in pipeline_configs[0]

    def test_metadata_override_replaces_config_dict_value(self):
        """CLI override wins over a value already present in config_dict."""
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan(
            [_make_config("orders", start_value_override="config-value")],
            metadata=ExecutionMetadata(start_value_override="cli-value"),
        )

        stored = _extract_stored_configs(dest.sql_calls)
        pipeline_configs = [c for c in stored if "pipeline_name" in c]
        assert pipeline_configs[0]["start_value_override"] == "cli-value"

    def test_metadata_default_does_not_require_argument(self):
        """Calling without metadata still works (no overrides leak in)."""
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan([_make_config("orders")])

        stored = _extract_stored_configs(dest.sql_calls)
        pipeline_configs = [c for c in stored if "pipeline_name" in c]
        assert "start_value_override" not in pipeline_configs[0]


@pytest.mark.unit
class TestExecutionIdControl:
    """Execution ID can be explicitly provided or auto-generated."""

    def test_explicit_execution_id_is_used(self):
        """When explicit execution_id is provided, it's used instead of auto-generating."""
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        returned_id = manager.create_execution_plan(
            [_make_config("orders")],
            execution_id="my-custom-run-001",
        )

        assert returned_id == "my-custom-run-001"
        # Verify it appears in the SQL calls
        all_sql = " ".join(dest.sql_calls)
        assert "my-custom-run-001" in all_sql

    def test_execution_id_auto_generated_when_not_provided(self):
        """When no execution_id is provided, a UUID is auto-generated."""
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        returned_id = manager.create_execution_plan([_make_config("orders")])

        # Should be a valid UUID string (36 chars for UUID4 with hyphens)
        assert len(returned_id) == 36
        assert returned_id.count("-") == 4

    def test_explicit_execution_id_in_plan_rows(self):
        """Explicit execution_id appears in all plan rows."""
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        execution_id = "orchestration-run-2026-06-03"
        manager.create_execution_plan(
            [_make_config("orders"), _make_config("customers")],
            execution_id=execution_id,
        )

        # Check that the execution_id appears in the SQL calls
        all_sql = " ".join(dest.sql_calls)
        assert execution_id in all_sql


# ---------------------------------------------------------------------------
# Task-unit interleaving across groups and singletons (issue #85)
# ---------------------------------------------------------------------------


def _task_index_for(sql_calls: list[str], pipeline_name: str) -> int:
    """Recover the task_index assigned to a given pipeline_name in the INSERT."""
    rows = _extract_stored_configs(sql_calls)
    target = next(r for r in rows if r.get("pipeline_name") == pipeline_name)
    # The INSERT clause for that row contains the task_index literal — find it
    # by scanning for the row's pipeline identifier.
    for sql in sql_calls:
        if target["pipeline_name"] not in sql:
            continue
        # Split by row separator and find the chunk mentioning this pipeline.
        chunks = sql.split("(CURRENT_TIMESTAMP()")
        for chunk in chunks[1:]:
            if target["pipeline_name"] not in chunk:
                continue
            parts = [p.strip() for p in chunk.split(",")]
            # parts: ['', '<exec_id>', '<task_index>', ...]
            return int(parts[2].strip())
    raise AssertionError(f"task_index not found for {pipeline_name}")


@pytest.mark.unit
class TestTaskUnitInterleaving:
    """Task groups participate in schema-interleaving alongside singletons."""

    def test_mixed_groups_and_singletons_interleave_by_schema(self):
        """Same-schema groups get diluted by other-schema units (issue #85)."""
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        configs = [
            _make_config("g1a", schema_name="schema_A", task_group="g1"),
            _make_config("g1b", schema_name="schema_A", task_group="g1"),
            _make_config("g2a", schema_name="schema_A", task_group="g2"),
            _make_config("g2b", schema_name="schema_A", task_group="g2"),
            _make_config("single_b", schema_name="schema_B"),
            _make_config("single_c", schema_name="schema_C"),
        ]
        manager.create_execution_plan(configs)

        # Build task_index -> schema by reading back what we persisted.
        schema_by_task: dict[int, str] = {}
        for cfg in configs:
            ti = _task_index_for(dest.sql_calls, cfg.pipeline_name)
            # Every member of a group shares the same task_index; the schema
            # we assert against is the unit's first-pipeline schema.
            schema_by_task.setdefault(ti, cfg.schema_name)

        ordered_schemas = [schema_by_task[i] for i in sorted(schema_by_task)]
        # No two consecutive units should share a schema with the prior unit.
        for prev, curr in zip(ordered_schemas, ordered_schemas[1:]):
            assert prev != curr, f"Same-schema clustering not fixed: {ordered_schemas}"

    def test_all_singletons_match_previous_interleave(self):
        """Regression: singleton-only plans keep today's round-robin order."""
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        configs = [
            _make_config("a", schema_name="schema_A"),
            _make_config("b", schema_name="schema_A"),
            _make_config("c", schema_name="schema_B"),
            _make_config("d", schema_name="schema_B"),
        ]
        manager.create_execution_plan(configs)

        idx_a = _task_index_for(dest.sql_calls, "api__a")
        idx_b = _task_index_for(dest.sql_calls, "api__b")
        idx_c = _task_index_for(dest.sql_calls, "api__c")
        idx_d = _task_index_for(dest.sql_calls, "api__d")
        # A0, B0, A1, B1
        assert (idx_a, idx_c, idx_b, idx_d) == (0, 1, 2, 3)

    def test_all_same_schema_groups_stable_order(self):
        """Single-schema groups can't be interleaved — order stays declared."""
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        configs = [
            _make_config("a", schema_name="schema_A", task_group="g1"),
            _make_config("b", schema_name="schema_A", task_group="g2"),
            _make_config("c", schema_name="schema_A", task_group="g3"),
        ]
        manager.create_execution_plan(configs)

        idx_a = _task_index_for(dest.sql_calls, "api__a")
        idx_b = _task_index_for(dest.sql_calls, "api__b")
        idx_c = _task_index_for(dest.sql_calls, "api__c")
        assert (idx_a, idx_b, idx_c) == (0, 1, 2)


# ---------------------------------------------------------------------------
# Force propagation through the orchestration provider stack
# ---------------------------------------------------------------------------


def _executions_task_count(sql_calls: list[str]) -> int:
    """Recover the task_count literal from the _saga_executions INSERT."""
    for sql in sql_calls:
        if "_saga_executions" not in sql or "INSERT INTO" not in sql:
            continue
        values_idx = sql.upper().rfind("VALUES")
        payload = sql[values_idx:]
        open_paren = payload.find("(")
        close_paren = payload.rfind(")")
        parts = [p.strip() for p in payload[open_paren + 1 : close_paren].split(",")]
        # Column order: execution_id, created_at, command, pipeline_count, task_count, ...
        return int(parts[4])
    raise AssertionError("_saga_executions INSERT not found in captured SQL")


@pytest.mark.unit
class TestExecutionsTaskCount:
    """The executions row must record the actual task count, not n - 1."""

    def test_single_task_records_count_one(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan([_make_config("orders")])

        assert _executions_task_count(dest.sql_calls) == 1

    def test_multiple_singletons_record_full_count(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan([_make_config(name) for name in ("a", "b", "c")])

        assert _executions_task_count(dest.sql_calls) == 3

    def test_task_group_collapses_to_one_task(self):
        """Pipelines sharing a task_group count as a single task unit."""
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan(
            [
                _make_config("a", task_group="g1"),
                _make_config("b", task_group="g1"),
                _make_config("c"),
            ]
        )

        assert _executions_task_count(dest.sql_calls) == 2

    def test_empty_plan_records_execution_without_plan_rows(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        execution_id = manager.create_execution_plan([], execution_id="empty-run")

        assert execution_id == "empty-run"
        assert _executions_task_count(dest.sql_calls) == 0
        assert not any(
            "INSERT INTO" in sql and "_saga_execution_plans" in sql
            for sql in dest.sql_calls
        )


@pytest.mark.unit
class TestForcePropagation:
    """`--force` must reach workers via SAGA_FORCE env var.

    `--full-refresh` is intentionally *not* propagated — it requires
    interactive confirmation and must run from a local orchestrator.
    """

    def test_stdout_provider_includes_force(self, capsys):
        from dlt_saga.utility.orchestration.providers import StdoutProvider

        StdoutProvider().trigger(execution_id="x", task_count=1, force=True)
        out = json.loads(capsys.readouterr().out)
        assert out["force"] is True

    def test_stdout_provider_force_defaults_to_false(self, capsys):
        from dlt_saga.utility.orchestration.providers import StdoutProvider

        StdoutProvider().trigger(execution_id="x", task_count=1)
        out = json.loads(capsys.readouterr().out)
        assert out["force"] is False

    def _run_trigger_with_fake_run_v2(self, **trigger_kwargs):
        """Construct a CloudRunJobTrigger with a stub run_v2 module and call it.

        Returns the captured RunJobRequest so the caller can inspect env vars.
        """
        from unittest.mock import MagicMock

        run_v2 = MagicMock()
        run_v2.EnvVar = lambda name, value: {"name": name, "value": value}

        class _ContainerOverride:
            def __init__(self, env):
                self.env = env

        class _Overrides:
            def __init__(self, container_overrides, task_count):
                self.container_overrides = container_overrides
                self.task_count = task_count

        class _RunJobRequest:
            def __init__(self, name, overrides):
                self.name = name
                self.overrides = overrides

        run_v2.RunJobRequest = _RunJobRequest
        run_v2.RunJobRequest.Overrides = _Overrides
        run_v2.RunJobRequest.Overrides.ContainerOverride = _ContainerOverride

        captured: dict = {}

        class _FakeJobsClient:
            def run_job(self, request):
                captured["request"] = request
                op = MagicMock()
                op.metadata.name = "fake-execution"
                return op

        from dlt_saga.utility.orchestration import cloud_run_trigger as crt

        trigger = crt.CloudRunJobTrigger.__new__(crt.CloudRunJobTrigger)
        trigger._run_v2 = run_v2
        trigger.project_id = "p"
        trigger.region = "r"
        trigger.job_name = "j"
        trigger.client = _FakeJobsClient()

        trigger.trigger_execution(**trigger_kwargs)
        return captured["request"]

    def test_cloud_run_trigger_emits_saga_force_env_var(self):
        """When force=True, the Cloud Run trigger sends SAGA_FORCE=true."""
        request = self._run_trigger_with_fake_run_v2(
            execution_id="exec-1", task_count=2, force=True
        )
        env = request.overrides.container_overrides[0].env
        names = {e["name"]: e["value"] for e in env}
        assert names.get("SAGA_FORCE") == "true"
        assert names.get("SAGA_WORKER_MODE") == "true"
        assert names.get("SAGA_EXECUTION_ID") == "exec-1"

    def test_cloud_run_trigger_omits_saga_force_when_false(self):
        request = self._run_trigger_with_fake_run_v2(
            execution_id="x", task_count=1, force=False
        )
        env = request.overrides.container_overrides[0].env
        names = {e["name"] for e in env}
        assert "SAGA_FORCE" not in names

    def test_cloud_run_trigger_emits_discard_failed_pending_env_var(self):
        request = self._run_trigger_with_fake_run_v2(
            execution_id="x", task_count=1, discard_failed_pending=True
        )
        env = request.overrides.container_overrides[0].env
        names = {e["name"]: e["value"] for e in env}
        assert names.get("SAGA_DISCARD_FAILED_PENDING") == "true"

    def test_cloud_run_trigger_omits_discard_failed_pending_when_false(self):
        request = self._run_trigger_with_fake_run_v2(execution_id="x", task_count=1)
        env = request.overrides.container_overrides[0].env
        assert "SAGA_DISCARD_FAILED_PENDING" not in {e["name"] for e in env}

    def test_stdout_provider_includes_discard_failed_pending(self, capsys):
        from dlt_saga.utility.orchestration.providers import StdoutProvider

        StdoutProvider().trigger(
            execution_id="x", task_count=1, discard_failed_pending=True
        )
        out = json.loads(capsys.readouterr().out)
        assert out["discard_failed_pending"] is True

    def test_worker_reads_discard_failed_pending_from_env(self, monkeypatch):
        from dlt_saga.cli import _effective_discard_failed_pending

        monkeypatch.delenv("SAGA_DISCARD_FAILED_PENDING", raising=False)
        assert _effective_discard_failed_pending(False) is False
        assert _effective_discard_failed_pending(True) is True
        monkeypatch.setenv("SAGA_DISCARD_FAILED_PENDING", "true")
        assert _effective_discard_failed_pending(False) is True

    def test_cloud_run_trigger_emits_worker_concurrency_env_var(self):
        """worker_concurrency must reach workers via SAGA_WORKER_CONCURRENCY."""
        request = self._run_trigger_with_fake_run_v2(
            execution_id="exec-2", task_count=4, worker_concurrency=2
        )
        env = request.overrides.container_overrides[0].env
        names = {e["name"]: e["value"] for e in env}
        assert names.get("SAGA_WORKER_CONCURRENCY") == "2"

    def test_cloud_run_trigger_emits_job_labels_env_var(self):
        """The orchestrator's resolved labels reach workers as SAGA_JOB_LABELS."""
        request = self._run_trigger_with_fake_run_v2(
            execution_id="exec-4",
            task_count=1,
            job_labels={"team": "t", "airflow-run": "r"},
        )
        env = request.overrides.container_overrides[0].env
        names = {e["name"]: e["value"] for e in env}
        assert json.loads(names["SAGA_JOB_LABELS"]) == {
            "team": "t",
            "airflow-run": "r",
        }

    def test_cloud_run_trigger_omits_job_labels_when_empty(self):
        request = self._run_trigger_with_fake_run_v2(
            execution_id="exec-5", task_count=1, job_labels={}
        )
        env = request.overrides.container_overrides[0].env
        assert "SAGA_JOB_LABELS" not in {e["name"] for e in env}

    def test_cloud_run_trigger_omits_worker_concurrency_when_none(self):
        """When worker_concurrency is unset, no env var is sent (worker uses defaults)."""
        request = self._run_trigger_with_fake_run_v2(
            execution_id="exec-3", task_count=1
        )
        env = request.overrides.container_overrides[0].env
        names = {e["name"] for e in env}
        assert "SAGA_WORKER_CONCURRENCY" not in names


@pytest.mark.unit
class TestRecordLocalRun:
    """record_local_run captures local (non-orchestrated) run outcomes."""

    def _records(self):
        return [
            {
                "pipeline_type": "api",
                "pipeline_identifier": "api/orders",
                "table_name": "orders",
                "status": "completed",
                "error_message": None,
            },
            {
                "pipeline_type": "database",
                "pipeline_identifier": "database/geozone",
                "table_name": "geozone",
                "status": "failed",
                "error_message": "NotFound: 404 table missing",
            },
        ]

    def test_writes_terminal_rows_flagged_local(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        eid = manager.record_local_run(
            self._records(),
            metadata=ExecutionMetadata(command="run", environment="dev"),
            execution_id="local-001",
        )

        assert eid == "local-001"
        all_sql = " ".join(dest.sql_calls)
        # Both the plans insert and the executions insert flag the run local.
        assert "is_orchestrated" in all_sql
        assert "FALSE" in all_sql
        assert "TRUE" not in all_sql  # nothing orchestrated was written
        # Terminal statuses and the real error are recorded.
        assert "'completed'" in all_sql
        assert "'failed'" in all_sql
        assert "NotFound: 404 table missing" in all_sql

    def test_empty_results_writes_nothing(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        assert manager.record_local_run([]) is None
        assert dest.sql_calls == []

    def test_auto_generates_execution_id(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        eid = manager.record_local_run(self._records())
        assert eid is not None and len(eid) == 36

    def test_multiline_error_message_does_not_break_sql(self):
        """A multi-line traceback must not leave a raw newline inside a literal.

        Regression: an unescaped newline previously produced BigQuery
        "Unclosed string literal" and silently dropped the run record.
        """
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        multiline = "PipelineStepFailed:\n  400 Syntax error\nO'Brien \\ path"
        records = [
            {
                "pipeline_type": "api",
                "pipeline_identifier": "api/orders",
                "table_name": "orders",
                "status": "failed",
                "error_message": multiline,
            }
        ]

        eid = manager.record_local_run(records, execution_id="local-002")
        assert eid == "local-002"

        # The error is embedded as a well-formed single-quoted literal whose body
        # carries no raw newline (which is what previously broke the statement).
        plans_sql = next(s for s in dest.sql_calls if "error_message" in s)
        escaped = dest.escape_string_literal(multiline)
        assert "\n" not in escaped
        assert f"'{escaped}'" in plans_sql


@pytest.mark.unit
class TestIsOrchestratedFlag:
    """Orchestrated writes flag is_orchestrated TRUE; the column is in the schema."""

    def test_orchestrated_plan_marked_true(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan([_make_config("orders")])

        all_sql = " ".join(dest.sql_calls)
        assert "is_orchestrated" in all_sql
        assert "TRUE" in all_sql

    def test_schema_includes_is_orchestrated_column(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.ensure_table_exists()

        create_sql = " ".join(s for s in dest.sql_calls if "CREATE TABLE" in s.upper())
        # Present in both the plans and the executions table DDL.
        assert create_sql.count("is_orchestrated") >= 2


def _executions_insert(sql_calls):
    """Return the INSERT statement targeting the executions metadata table."""
    return next(
        s
        for s in sql_calls
        if "INSERT" in s.upper() and "select_criteria" in s and "created_at" in s
    )


@pytest.mark.unit
class TestExecutionsBackfillWindow:
    """The backfill window (start/end-value-override) is persisted on _saga_executions."""

    def test_executions_ddl_includes_override_columns(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.ensure_table_exists()

        exec_ddl = next(
            s
            for s in dest.sql_calls
            if "CREATE TABLE" in s.upper() and "select_criteria" in s
        )
        assert "start_value_override" in exec_ddl
        assert "end_value_override" in exec_ddl

    def test_orchestrated_run_persists_backfill_window(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan(
            [_make_config("orders")],
            metadata=ExecutionMetadata(
                command="ingest",
                start_value_override="2026-02-20",
                end_value_override="2026-02-26",
            ),
        )

        insert = _executions_insert(dest.sql_calls)
        assert "start_value_override" in insert
        assert "end_value_override" in insert
        assert "'2026-02-20'" in insert
        assert "'2026-02-26'" in insert

    def test_local_run_persists_backfill_window(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.record_local_run(
            [
                {
                    "pipeline_type": "api",
                    "pipeline_identifier": "api/orders",
                    "table_name": "orders",
                    "status": "completed",
                    "error_message": None,
                }
            ],
            metadata=ExecutionMetadata(
                command="ingest",
                start_value_override="2026-02-20",
                end_value_override="2026-02-26",
            ),
            execution_id="local-bf",
        )

        insert = _executions_insert(dest.sql_calls)
        assert "'2026-02-20'" in insert
        assert "'2026-02-26'" in insert

    def test_no_overrides_writes_null_columns(self):
        dest = _RecordingDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.create_execution_plan(
            [_make_config("orders")], metadata=ExecutionMetadata(command="ingest")
        )

        insert = _executions_insert(dest.sql_calls)
        # Columns are always in the insert; absent overrides serialize as NULL.
        assert "start_value_override" in insert
        assert "NULL" in insert


class _IntrospectableDestination(_RecordingDestination):
    """Records column introspections and ALTERs alongside the SQL."""

    def __init__(self, columns=None, fail_on=()):
        super().__init__()
        self.columns = dict(columns or {})
        self.fail_on = set(fail_on)
        self.introspections: list[str] = []
        self.added: list[tuple] = []

    def list_table_columns(self, schema: str, table: str, location=None) -> list:
        self.introspections.append(table)
        return [(c, "STRING") for c in self.columns.get(table, [])]

    def add_column(self, schema: str, table: str, column: str, type_name: str) -> None:
        if column in self.fail_on:
            raise RuntimeError(f"no permission to add {column}")
        self.added.append((table, column, type_name))


@pytest.mark.unit
class TestColumnBackfill:
    """Columns added after a table shipped are backfilled on the existing table.

    The check is per table, not per column: on BigQuery `list_table_columns`
    is an INFORMATION_SCHEMA query job costing about a second, so asking about
    four columns separately made the bootstrap four times more expensive than
    the question warranted.
    """

    def test_one_introspection_per_table(self):
        dest = _IntrospectableDestination()
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.ensure_table_exists()

        assert len(dest.introspections) == len(set(dest.introspections)), (
            f"introspected a table more than once: {dest.introspections}"
        )

    def test_missing_columns_are_added(self):
        dest = _IntrospectableDestination(
            columns={"_saga_executions": ["execution_id", "created_at"]}
        )
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.ensure_table_exists()

        added = {c for _, c, _ in dest.added}
        assert "notified_at" in added
        assert "is_orchestrated" in added

    def test_present_columns_are_not_re_added(self):
        dest = _IntrospectableDestination(
            columns={
                "_saga_executions": [
                    "is_orchestrated",
                    "start_value_override",
                    "end_value_override",
                    "notified_at",
                ]
            }
        )
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.ensure_table_exists()

        assert [c for t, c, _ in dest.added if t == "_saga_executions"] == []

    def test_one_failed_alter_does_not_skip_the_others(self):
        """Batching the introspection must not batch the failure with it."""
        dest = _IntrospectableDestination(fail_on={"is_orchestrated"})
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.ensure_table_exists()

        assert "notified_at" in {c for _, c, _ in dest.added}


class _TaskRowsDestination(_RecordingDestination):
    """Returns a fixed set of task rows for the status-update SELECT."""

    def __init__(self, identifiers):
        super().__init__()
        from types import SimpleNamespace

        self.rows = [
            SimpleNamespace(
                pipeline_type="api",
                pipeline_identifier=identifier,
                table_name=identifier.rsplit("/", 1)[-1],
                config_json="{}",
                started_at="2026-01-01 00:00:00",
                completed_at=None,
            )
            for identifier in identifiers
        ]

    def execute_sql(self, sql: str, schema: str = ""):
        self.sql_calls.append(sql)
        return self.rows if sql.lstrip().startswith("SELECT") else []


@pytest.mark.unit
class TestRecordPipelineOutcomes:
    """A task's final status is written per pipeline, in a single INSERT."""

    def _inserts(self, dest):
        return [s for s in dest.sql_calls if "INSERT INTO" in s]

    def test_each_pipeline_gets_its_own_status(self):
        dest = _TaskRowsDestination(["api/ok", "api/bad"])
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.record_pipeline_outcomes(
            "exec-1",
            0,
            {"api/ok": ("completed", None), "api/bad": ("failed", "boom")},
        )

        (insert,) = self._inserts(dest)
        # Rows follow the SELECT's order: api/ok, then api/bad.
        ok_values, bad_values = insert.split("VALUES", 1)[1].split("'api/bad'")
        assert "'api/ok'" in ok_values and "'completed'" in ok_values
        assert "'failed'" not in ok_values
        assert "'failed'" in bad_values and "'boom'" in bad_values

    def test_pipelines_without_an_outcome_are_left_unchanged(self):
        dest = _TaskRowsDestination(["api/ok", "api/other"])
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.record_pipeline_outcomes("exec-1", 0, {"api/ok": ("completed", None)})

        (insert,) = self._inserts(dest)
        assert "'api/other'" not in insert

    def test_task_status_still_applies_to_every_pipeline(self):
        dest = _TaskRowsDestination(["api/a", "api/b"])
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")

        manager.update_task_status("exec-1", 0, "running")

        (insert,) = self._inserts(dest)
        assert insert.count("'running'") == 2


def _sort_members(value):
    """A JSON value as a store that does not keep object member order returns it."""
    if isinstance(value, dict):
        return {key: _sort_members(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [_sort_members(item) for item in value]
    return value


class _ReorderingJsonDestination(_RecordingDestination):
    """A plans table whose JSON column sorts object members, for one pipeline.

    Serves the most recently inserted ``config_json`` cell back the way a driver
    that parses JSON cells does: an object as a dict with its members sorted, a
    JSON string as a ``str``.
    """

    def __init__(self, config: PipelineConfig):
        super().__init__()
        self._config = config
        self._cell = None

    def execute_sql(self, sql: str, schema: str = ""):
        from types import SimpleNamespace

        self.sql_calls.append(sql)
        if not sql.lstrip().startswith("SELECT"):
            literals = _extract_json_literals([sql])
            if literals:
                self._cell = _sort_members(json.loads(literals[-1]))
            return []
        return [
            SimpleNamespace(
                pipeline_type=self._config.pipeline_group,
                pipeline_identifier=self._config.identifier,
                table_name=self._config.table_name,
                config_json=self._cell,
                started_at=None,
                completed_at=None,
            )
        ]


@pytest.mark.unit
class TestStoredConfigKeyOrder:
    """A worker must read a config with its keys in the order they were written.

    ``columns:`` is a positional schema for a headerless CSV, so a store that
    reorders object members would load every field into the wrong column.
    """

    COLUMNS = {"zeta": {"data_type": "text"}, "app_id": {"data_type": "bigint"}}

    def _plan(self):
        config = _make_config("events", zulu=1, columns=self.COLUMNS, alpha=2)
        dest = _ReorderingJsonDestination(config)
        manager = ExecutionPlanManager(destination=dest, schema="dlt_orch")
        execution_id = manager.create_execution_plan([config])
        return manager, execution_id

    def _assigned(self, manager, execution_id) -> dict:
        (assigned,) = manager.get_task_assignment(execution_id, 0)
        return assigned.config_dict

    def test_worker_reads_keys_in_written_order(self):
        manager, execution_id = self._plan()

        config_dict = self._assigned(manager, execution_id)

        assert list(config_dict["columns"]) == ["zeta", "app_id"]
        assert list(config_dict)[:4] == [
            "write_disposition",
            "zulu",
            "columns",
            "alpha",
        ]

    def test_order_survives_a_status_update(self):
        """A retried task reads the row its own status update wrote."""
        manager, execution_id = self._plan()

        manager.update_task_status(execution_id, 0, "running")
        manager.update_task_status(execution_id, 0, "failed", "boom")

        config_dict = self._assigned(manager, execution_id)
        assert list(config_dict["columns"]) == ["zeta", "app_id"]

    def test_object_cell_written_before_the_encoding_is_still_read(self):
        manager, execution_id = self._plan()
        manager.destination._cell = {"columns": {"a": {}}, "pipeline_name": "api__x"}

        assert self._assigned(manager, execution_id)["pipeline_name"] == "api__x"


@pytest.mark.unit
class TestDecodeStoredConfig:
    CONFIG = {"zeta": 1, "app_id": {"b": 1, "a": 2}}

    def test_round_trip_keeps_order(self):
        decoded = decode_stored_config(encode_stored_config(self.CONFIG))

        assert list(decoded) == ["zeta", "app_id"]
        assert list(decoded["app_id"]) == ["b", "a"]

    def test_cell_already_unwrapped_by_the_driver(self):
        cell = json.loads(encode_stored_config(self.CONFIG))

        assert decode_stored_config(cell) == self.CONFIG

    def test_object_cell(self):
        assert decode_stored_config(self.CONFIG) == self.CONFIG

    @pytest.mark.parametrize("cell", [None, "[1, 2]", "null", 3])
    def test_non_object_cell_is_empty(self, cell):
        assert decode_stored_config(cell) == {}

    def test_invalid_json_raises(self):
        with pytest.raises(ValueError):
            decode_stored_config("{not json")
