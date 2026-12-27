"""Write the model as JSON that changes only when the model does."""

import json
from collections.abc import Iterable
from dataclasses import fields
from datetime import date

from dagfoundry.core.models import ObjectValue, PipelineSpec, TaskSpec

# Raise this when the layout of the JSON changes, so that a comparison can refuse an older plan.
PLAN_VERSION = 1


def render_plan(pipelines: Iterable[PipelineSpec]) -> str:
    """Return the canonical plan of some pipelines, whatever order they come in."""
    document = {
        "plan_version": PLAN_VERSION,
        "pipelines": sorted(pipelines, key=lambda pipeline: pipeline.dag_id),
    }
    # The default escapes everything outside ASCII, so the bytes never depend on an encoding.
    return json.dumps(document, indent=2, allow_nan=False, default=_to_json) + "\n"


def _to_json(value: object) -> object:
    if isinstance(value, ObjectValue):
        return dict(value.fields)
    if isinstance(value, PipelineSpec | TaskSpec):
        return {field.name: getattr(value, field.name) for field in fields(value)}
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(f"A plan cannot hold a value of type {type(value).__name__}.")
