"""The immutable pipeline model, and the source map that is kept apart from it.

The model says what a pipeline does. Two files that mean the same have equal models, whatever
their layout, comments and order of fields. The source map says where each field was written.
"""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from typing import TypeAlias

from dagfoundry.core.diagnostics import LogicalPath, SourceLocation


@dataclass(frozen=True)
class OutputRef:
    """A reference to an output of an upstream task, which has its value only in a run.

    Without a name it is the whole value that the task returns.
    """

    producer: str
    output: str | None = None


@dataclass(frozen=True)
class ObjectValue:
    """An immutable mapping. The fields are sorted by name, and each name is used once."""

    fields: tuple[tuple[str, "Value"], ...]


# A tuple is a list from the file, so an empty list and an empty mapping stay different.
Value: TypeAlias = str | int | float | bool | None | OutputRef | ObjectValue | tuple["Value", ...]


@dataclass(frozen=True)
class AssetSpec:
    """An Airflow asset. A file that writes a single text uses it as the name and as the URI."""

    name: str
    uri: str


@dataclass(frozen=True)
class AssetCondition:
    """A condition on two or more different parts, which are sorted. Their order means nothing."""

    kind: str  # "all" or "any"
    parts: tuple["AssetSpec | AssetCondition", ...]


def asset_order(part: AssetSpec | AssetCondition) -> tuple[str, str, str]:
    """Return what to sort assets and conditions by. A condition comes after the assets."""
    return ("", part.name, part.uri) if isinstance(part, AssetSpec) else (part.kind, repr(part), "")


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
    # The assets that the task reads and produces. Their order means nothing, so they are sorted.
    inlets: tuple[AssetSpec, ...] = ()
    outlets: tuple[AssetSpec, ...] = ()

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
class AssetSchedule:
    """A schedule that starts a run when the assets in a condition have been updated.

    With a time, a run starts at each of the two if `combine` is "or". If it is "and", a run that
    is due waits for the assets.
    """

    assets: AssetSpec | AssetCondition
    time: str | ScheduleSpec | None = None
    combine: str | None = None


@dataclass(frozen=True)
class ParamSpec:
    """One param of a pipeline. The definition holds the fields that the file sets."""

    name: str
    definition: ObjectValue

    @property
    def arguments(self) -> dict[str, object]:
        """The arguments of the Airflow Param. A default of null makes the param optional."""
        arguments = {name: thaw_value(value) for name, value in self.definition.fields}
        if "default" in arguments and arguments["default"] is None:
            arguments["type"] = ["null", arguments["type"]]
            values = arguments.get("enum")
            if isinstance(values, list):
                arguments["enum"] = [*values, None]
        return arguments


# What Airflow ships with. An installation can change its own defaults, and then the same file
# would behave differently there.
MAX_ACTIVE_RUNS = 16
MAX_ACTIVE_TASKS = 16
IS_PAUSED_UPON_CREATION = True


@dataclass(frozen=True)
class PipelineSpec:
    """One pipeline. Tasks, dependencies and tags are sorted, because their order means nothing.

    Params keep the order of the file, which is the order in Airflow's trigger form.

    Python counts 1, 1.0 and True as equal, so compare the canonical plan of two models to find
    a change from one of these to another.
    """

    dag_id: str
    schedule: str | ScheduleSpec | AssetSchedule | None
    start_date: date
    timezone: str
    catchup: bool
    owner: str | None
    tags: tuple[str, ...]
    tasks: tuple[TaskSpec, ...]
    description: str | None = None
    doc_md: str | None = None
    end_date: date | None = None
    max_active_runs: int = MAX_ACTIVE_RUNS
    max_active_tasks: int = MAX_ACTIVE_TASKS
    dagrun_timeout: timedelta | None = None
    is_paused_upon_creation: bool = IS_PAUSED_UPON_CREATION
    params: tuple[ParamSpec, ...] = ()

    @property
    def tasks_with_named_outputs(self) -> frozenset[str]:
        """The IDs of the tasks that another task takes an output from by its name."""
        return frozenset(
            ref.producer
            for task in self.tasks
            for ref in find_output_refs(task.parameters)
            if ref.output is not None
        )

    @property
    def doc_text(self) -> str | None:
        """The notes as Airflow must get them.

        Airflow opens a file when the text ends like the name of one. A space prevents that.
        """
        text = self.doc_md
        return f"{text} " if text is not None and text.endswith(".md") else text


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


def find_output_refs(value: Value) -> Iterator[OutputRef]:
    """Find every reference in a value, at any depth."""
    if isinstance(value, OutputRef):
        yield value
    elif isinstance(value, ObjectValue):
        for _, item in value.fields:
            yield from find_output_refs(item)
    elif isinstance(value, tuple):
        for item in value:
            yield from find_output_refs(item)


def thaw_value(value: Value) -> object:
    """Return new dictionaries and lists with the content of an immutable value."""
    if isinstance(value, OutputRef):
        return value
    if isinstance(value, ObjectValue):
        return {name: thaw_value(item) for name, item in value.fields}
    if isinstance(value, tuple):
        return [thaw_value(item) for item in value]
    return value
