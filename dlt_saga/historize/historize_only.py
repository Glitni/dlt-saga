"""Config of a historize-only pipeline (``write_disposition: historize``)."""

from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from dlt_saga.pipeline_config.base_config import resolve_write_disposition
from dlt_saga.pipelines.base_config import BaseConfig

HISTORIZE_ONLY_WRITE_DISPOSITION = "historize"


def is_historize_only(config_dict: Dict[str, Any]) -> bool:
    """Whether a pipeline config historizes a table it does not ingest."""
    return resolve_write_disposition(config_dict) == HISTORIZE_ONLY_WRITE_DISPOSITION


@dataclass
class HistorizeOnlyConfig(BaseConfig):
    """Source location of a pipeline that historizes a table it does not ingest.

    A historize-only pipeline has no adapter, so this class takes the place an
    adapter's config class has for an ingesting pipeline: it declares the keys
    that only such a config carries.
    """

    source_database: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Database (project or catalog) of the table to historize. "
                "Defaults to the destination's own."
            )
        },
    )

    source_schema: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Schema (dataset) of the table to historize. Required when "
                "source_table is set."
            )
        },
    )

    source_table: Optional[str] = field(
        default=None,
        metadata={
            "description": (
                "Table to historize. When omitted, the pipeline's own table "
                "name in its own schema is read."
            )
        },
    )

    def __post_init__(self):
        """Validate configuration after initialization."""
        super().__post_init__()
        if self.source_table and not self.source_schema:
            raise ValueError(
                "External source requires both source_schema and source_table. "
                "source_schema is missing."
            )
