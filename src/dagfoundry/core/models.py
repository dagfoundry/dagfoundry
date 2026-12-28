"""The immutable pipeline model, and the source map that is kept apart from it.

The model says what a pipeline does. Two files that mean the same have equal models, whatever
their layout, comments and order of fields. The source map says where each field was written.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from typing import TypeAlias

from dagfoundry.core.diagnostics import LogicalPath, SourceLocation


@dataclass(frozen=True)
class OutputRef:
    """A typed reference to a named output port of an upstream task."""

    producer: str
    output: str


@dataclass(frozen=True)
class ObjectValue:
    """An immutable mapping. The fields are sorted by name, and each name is used once."""

    fields: tuple[tuple[str, "Value"], ...]


# A tuple is a list from the file, so an empty list and an empty mapping stay different.
Value: TypeAlias = str | int | float | bool | None | OutputRef | ObjectValue | tuple["Value", ...]


@dataclass(frozen=True)
class TaskSpec:
    """One task. A setting is None where the file leaves the choice to Airflow."""

    task_id: str
    operation: str
    operation_version: int
    parameters: ObjectValue
    dependencies: tuple[str, ...]
    retries: int | None
    bindings: ObjectValue = ObjectValue(())
    retry_delay: timedelta | None = None
    retry_exponential_backoff: float | None = None
    execution_timeout: timedelta | None = None
    trigger_rule: str | None = None
    pool: str | None = None
    pool_slots: int | None = None
    queue: str | None = None
    priority_weight: int | None = None
    depends_on_past: bool | None = None
    max_active_tis_per_dag: int | None = None
    doc_md: str | None = None

    @property
    def settings(self) -> dict[str, object]:
        """The settings that the file chooses, by the name of the operator argument."""
        chosen = {name: getattr(self, name) for name in TASK_SETTINGS}
        return {name: value for name, value in chosen.items() if value is not None}


# The task fields that every Airflow operator takes as an argument with the same name.
TASK_SETTINGS = (
    "retries",
    "retry_delay",
    "retry_exponential_backoff",
    "execution_timeout",
    "trigger_rule",
    "pool",
    "pool_slots",
    "queue",
    "priority_weight",
    "depends_on_past",
    "max_active_tis_per_dag",
    "doc_md",
)


@dataclass(frozen=True)
class ScheduleSpec:
    """A structured schedule backed by a registered timetable."""

    uses: str
    parameters: ObjectValue = ObjectValue(())


@dataclass(frozen=True)
class PipelineSpec:
    """One pipeline. Tasks, dependencies and tags are sorted, because their order means nothing.

    Python counts 1, 1.0 and True as equal, so compare the canonical plan of two models to find
    a change from one of these to another.
    """

    dag_id: str
    schedule: str | ScheduleSpec | None
    start_date: date
    timezone: str
    catchup: bool
    owner: str | None
    tags: tuple[str, ...]
    tasks: tuple[TaskSpec, ...]


@dataclass(frozen=True)
class FieldKey:
    """Names a field of a pipeline, or of one of its tasks. The path uses the names in the file."""

    dag_id: str
    task_id: str | None
    path: LogicalPath


SourceMap: TypeAlias = Mapping[FieldKey, SourceLocation]


def freeze_mapping(mapping: Mapping[str, object]) -> ObjectValue:
    """Make an immutable copy of a mapping."""
    return ObjectValue(tuple((name, freeze_value(mapping[name])) for name in sorted(mapping)))


def freeze_value(value: object) -> Value:
    """Make an immutable copy of a value that a JSON file could hold."""
    if isinstance(value, OutputRef):
        return value
    if isinstance(value, dict):
        return freeze_mapping(value)
    if isinstance(value, list):
        return tuple(freeze_value(item) for item in value)
    if value is None or isinstance(value, str | int | float):
        return value
    raise TypeError(f"A model cannot hold a value of type {type(value).__name__}.")


def thaw_value(value: Value) -> object:
    """Return new dictionaries and lists with the content of an immutable value."""
    if isinstance(value, OutputRef):
        return value
    if isinstance(value, ObjectValue):
        return {name: thaw_value(item) for name, item in value.fields}
    if isinstance(value, tuple):
        return [thaw_value(item) for item in value]
    return value
