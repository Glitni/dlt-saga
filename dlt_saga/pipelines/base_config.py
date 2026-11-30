"""Base configuration class for all pipeline sources.

This class defines generic fields that are common to all pipeline types
and control pipeline execution and source extraction behavior.
"""

from dataclasses import dataclass, field, fields
from typing import Any, Dict, List, Optional, Self

from dlt_saga.utility.filters import filter_field_metadata as _filter_field_metadata


@dataclass
class BaseConfig:
    """Base configuration for all pipeline sources.

    All source-specific config classes (GSheetsConfig, FilesystemConfig, etc.)
    should inherit from this class. This ensures type safety and validation
    for generic pipeline configuration fields.

    These fields control:
    1. Pipeline execution control (enabled, tags, task_group)
    2. Source extraction behavior (incremental loading)

    Destination-related fields (destination_type, gcp_project_id, schema_name, etc.)
    belong in TargetConfig since they control how/where data is loaded to the destination.
    """

    # =========================================================================
    # Pipeline Execution Control
    # =========================================================================

    enabled: bool = field(
        default=True, metadata={"description": "Whether this pipeline is enabled"}
    )

    tags: List[str] = field(
        default_factory=list,
        metadata={
            "description": "Tags for filtering and scheduling pipelines. Simple tags (e.g., 'daily') run at all times. Schedule tags with values (e.g., 'hourly: [1, 10]', 'daily: [monday]') run only at specified times.",
            "$ref": "dlt_common.json#/$defs/tags",
        },
    )

    task_group: Optional[str] = field(
        default=None,
        metadata={
            "description": "Optional group name for pipelines that should run together in the same Cloud Run task"
        },
    )

    task_concurrency: Optional[int] = field(
        default=None,
        metadata={
            "description": "Maximum number of this pipeline's task_group that run at the same time, in local and orchestrated runs (e.g. 1 for a source that allows one request at a time). Every member of the group must set the same value — set it once through folder defaults in saga_project.yml. Requires task_group.",
            "minimum": 1,
        },
    )

    adapter: Optional[str] = field(
        default=None,
        metadata={
            "description": "Pipeline adapter to use. Format: <namespace>.<path> (e.g., 'dlt_saga.api.genesyscloud', 'local.api.my_custom'). The namespace maps to a package, and the path resolves to a pipeline.py module within it. If omitted, falls back to folder-structure-based resolution.",
        },
    )

    meta: Optional[Dict[str, Any]] = field(
        default=None,
        metadata={
            "description": (
                "Free-form user metadata for documentation and governance "
                "(e.g. data_owner, source_system, sla, pii_columns). Arbitrary "
                "nested keys are allowed; the runtime does not interpret them. "
                "A sanctioned home for custom annotations so they validate "
                "instead of tripping schema validation. Mirrors dbt's 'meta'."
            ),
        },
    )

    notifications: Optional[Dict[str, Any]] = field(
        default=None,
        metadata={
            "description": (
                "Per-pipeline notification settings, same shape as the "
                "'notifications:' block in saga_project.yml. 'slack.mentions' "
                "(a string or list of Slack mention tokens) is appended to this "
                "pipeline's line in a failure digest — for reaching whoever "
                "owns or is on call for it. 'slack.enabled: false' leaves the "
                "pipeline out of Slack digests altogether (saga notify and "
                "on_run_complete alike); saga report still shows its real "
                "state. 'slack.repeat_after_hours' sets how often saga notify "
                "reminds about this pipeline while it keeps failing, over the "
                "project value. 'slack.channel' (a string or list) routes this "
                "pipeline's lines to those channels instead of the project "
                "channel — name the project channel to keep it; needs the "
                "bot-token transport. Transport "
                "settings (token, webhook_url, on_run_complete) are "
                "project-level only. Inherits through the usual "
                "saga_project.yml 'pipelines:' hierarchy."
            ),
        },
    )

    filters: Optional[List[Dict[str, Any]]] = field(
        default=None,
        metadata=_filter_field_metadata(
            "Declarative row filters applied during ingest (AND-joined). "
            "Each entry: {column, path?, op?, value?}. Operators: eq (default), "
            "ne, in, not_in, is_null, is_not_null, matches. Path-based filters "
            "drill into JSON columns and compare as strings. With the "
            "dlt_saga.native_load adapter the filter is pushed down into the "
            "load SELECT; otherwise it evaluates per row in Python."
        ),
    )

    # =========================================================================
    # Source Extraction Behavior (Incremental Loading)
    # =========================================================================

    incremental: bool = field(
        default=False,
        metadata={
            "description": "Enable incremental loading (track state and load only new/changed data)"
        },
    )

    incremental_column: Optional[str] = field(
        default=None,
        metadata={
            "description": "Column name to use for incremental loading (e.g., 'updated_at', 'partitiondate', 'id')"
        },
    )

    initial_value: Optional[str] = field(
        default=None,
        metadata={
            "description": "Initial value for incremental loading on first run (e.g., start date in YYYY-MM-DD format, or numeric ID)"
        },
    )

    start_value_override: Optional[str] = field(
        default=None,
        metadata={
            "description": "Override start value for incremental pipelines (format depends on pipeline type, default: YYYY-MM-DD)",
        },
    )

    end_value_override: Optional[str] = field(
        default=None,
        metadata={
            "description": "Override end value for incremental pipelines (format depends on pipeline type, default: YYYY-MM-DD)",
        },
    )

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> Self:
        """Build this config from a pipeline config dict.

        Keys the dataclass doesn't declare are ignored: a pipeline config also
        carries target, destination and naming keys that belong to other layers.
        """
        known = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in data.items() if k in known})

    def __post_init__(self):
        """Validate configuration after initialization."""
        # Convert single tag string to list
        if isinstance(self.tags, str):
            self.tags = [self.tags]
        elif self.tags is None:
            self.tags = []

        # Validate incremental configuration
        if self.incremental and not self.incremental_column:
            raise ValueError("incremental_column is required when incremental=True")
