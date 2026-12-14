"""Cross-pipeline rules for ``historize.deletion_keys``.

A pipeline listing ``deletion_keys`` reads key sweeps another pipeline loads.
That makes two things a property of the pair rather than of either config:
what the key pipeline must look like for its loads to be sweeps, and that the
two run in one task when orchestrated, so the sweep a run ingests is the one
its historization reads.
"""

from typing import Dict, List

from dlt_saga.pipeline_config import ConfigSource, PipelineConfig
from dlt_saga.utility.collisions import discover_enabled_configs

SWEEP_WRITE_DISPOSITIONS = ("append", "replace")


def deletion_key_pipelines(config: PipelineConfig) -> List[str]:
    """Names of the pipelines ``config`` reads key sweeps from.

    Reads the raw config leniently: a malformed block is reported by the
    config's own validation, and names nothing here.
    """
    historize = config.config_dict.get("historize")
    entries = historize.get("deletion_keys") if isinstance(historize, dict) else None
    if not isinstance(entries, list):
        return []
    names = []
    for entry in entries:
        name = entry.get("pipeline") if isinstance(entry, dict) else None
        if isinstance(name, str) and name.strip():
            names.append(name.strip())
    return names


def key_pipeline_problems(key_config: PipelineConfig) -> List[str]:
    """Why ``key_config``'s loads can't be read as key sweeps; empty when they can.

    Every distinct load stamp must be one complete sweep: an upsert stamps
    rows per key, and a load split into batches stamps each batch on its own.
    """
    name = key_config.pipeline_name
    problems = []
    if (
        not key_config.ingest_enabled
        or key_config.dlt_write_disposition not in SWEEP_WRITE_DISPOSITIONS
    ):
        problems.append(
            f"deletion_keys pipeline '{name}' has write_disposition "
            f"'{key_config.raw_write_disposition}': each load must be one "
            f"complete sweep, so it has to be append or replace"
        )
    if key_config.config_dict.get("load_batch_days"):
        problems.append(
            f"deletion_keys pipeline '{name}' sets load_batch_days: each batch "
            f"is loaded with its own timestamp and would be read as a complete "
            f"sweep. Remove it from that pipeline"
        )
    return problems


def deletion_key_problems(
    selected_configs: List[PipelineConfig], source: ConfigSource
) -> Dict[str, List[str]]:
    """Problems with the pipelines each selected config's ``deletion_keys`` name.

    Keyed by the name of the config that lists them.
    """
    referencing = {
        config.pipeline_name: deletion_key_pipelines(config)
        for config in selected_configs
    }
    if not any(referencing.values()):
        return {}
    project_configs = discover_enabled_configs(source) or list(selected_configs)
    by_name = {config.pipeline_name: config for config in project_configs}

    problems: Dict[str, List[str]] = {}
    for name, key_names in referencing.items():
        for key_name in key_names:
            if key_name == name:
                message = [
                    f"historize.deletion_keys names '{key_name}', the pipeline "
                    f"itself: list a pipeline that loads the source's keys"
                ]
            elif key_name not in by_name:
                message = [
                    f"historize.deletion_keys names pipeline '{key_name}', "
                    f"which is not an enabled pipeline of this project"
                ]
            else:
                message = key_pipeline_problems(by_name[key_name])
            if message:
                problems.setdefault(name, []).extend(message)
    return problems


def merge_key_pipeline_units(
    units: List[List[PipelineConfig]],
) -> List[List[PipelineConfig]]:
    """Put each pipeline's ``deletion_keys`` pipelines in its task unit.

    A task ingests all its pipelines before it historizes any, so sharing a
    unit is what lets a run read the sweep it just loaded. Pipelines outside
    ``units`` are not pulled in.
    """
    unit_of = {id(config): unit for unit in units for config in unit}
    by_name = {config.pipeline_name: config for unit in units for config in unit}
    for config in [config for unit in units for config in unit]:
        for key_name in deletion_key_pipelines(config):
            key_config = by_name.get(key_name)
            if key_config is None:
                continue
            home, other = unit_of[id(config)], unit_of[id(key_config)]
            if other is home:
                continue
            home.extend(other)
            for moved in other:
                unit_of[id(moved)] = home
            other.clear()
    return [unit for unit in units if unit]
