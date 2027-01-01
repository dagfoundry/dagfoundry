"""Write the model as JSON that changes only when the model does."""

import json
from collections.abc import Iterable
from dataclasses import MISSING, fields
from datetime import date, timedelta

from dagfoundry.core.duration import format_duration
from dagfoundry.core.models import (
    TASK_SETTINGS,
    AssetCondition,
    AssetSchedule,
    AssetSpec,
    ObjectValue,
    OutputRef,
    ParamSpec,
    PipelineSpec,
    ScheduleSpec,
    TaskSpec,
)

# Raise this when the layout of the JSON changes, so that a comparison can refuse an older plan.
PLAN_VERSION = 1
# These came after the first plans. They are left out when they are not set, so that a plan
# without them stays the same.
_OPTIONAL_TASK_FIELDS = {"bindings", "inlets", "outlets", *TASK_SETTINGS} - {"retries"}
# In the same way, a plan leaves these out when they have their default. The comparison of two
# plans fills them in again.
PIPELINE_DEFAULTS = {
    field.name: field.default for field in fields(PipelineSpec) if field.default is not MISSING
}


def render_plan(pipelines: Iterable[PipelineSpec]) -> str:
    """Return the canonical plan of some pipelines, whatever order they come in."""
    document = {
        "plan_version": PLAN_VERSION,
        "pipelines": sorted(pipelines, key=lambda pipeline: pipeline.dag_id),
    }
    # The default escapes everything outside ASCII, so the bytes never depend on an encoding.
    return json.dumps(document, indent=2, allow_nan=False, default=_to_json) + "\n"


def _to_json(value: object) -> object:
    if isinstance(value, OutputRef):
        name = {} if value.output is None else {"output": value.output}
        return {"$output_ref": {"from": value.producer, **name}}
    if isinstance(value, ScheduleSpec):
        return {"uses": value.uses, "with": dict(value.parameters.fields)}
    if isinstance(value, AssetSpec):
        # A plan writes an asset as a pipeline file does.
        return value.name if value.name == value.uri else {"name": value.name, "uri": value.uri}
    if isinstance(value, AssetCondition):
        return {value.kind: value.parts}
    if isinstance(value, AssetSchedule):
        time = {} if value.combine is None else {f"{value.combine}_time": value.time}
        return {"assets": value.assets, **time}
    if isinstance(value, ObjectValue):
        return dict(value.fields)
    if isinstance(value, TaskSpec):
        return {
            field.name: getattr(value, field.name)
            for field in fields(value)
            if field.name not in _OPTIONAL_TASK_FIELDS
            or getattr(value, field.name) not in (None, (), ObjectValue(()))
        }
    if isinstance(value, PipelineSpec):
        document = {field.name: getattr(value, field.name) for field in fields(value)}
        tasks = document.pop("tasks")
        chosen = {
            name: item
            for name, item in document.items()
            if name not in PIPELINE_DEFAULTS or item != PIPELINE_DEFAULTS[name]
        }
        return {**chosen, "tasks": tasks}
    if isinstance(value, ParamSpec):
        return {"name": value.name, **dict(value.definition.fields)}
    if isinstance(value, timedelta):
        return format_duration(value)
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(f"A plan cannot hold a value of type {type(value).__name__}.")
