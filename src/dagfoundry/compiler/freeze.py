"""Turn a checked file into the immutable model and its source map."""

from collections.abc import Collection
from typing import Any

from dagfoundry.compiler.inheritance import Origins
from dagfoundry.core.diagnostics import SourceLocation
from dagfoundry.core.models import (
    TASK_SETTINGS,
    FieldKey,
    OutputRef,
    ParamSpec,
    PipelineSpec,
    ScheduleSpec,
    SourceMap,
    TaskSpec,
    freeze_mapping,
)
from dagfoundry.parsers.yaml import ParsedFile
from dagfoundry.registry.operations import Operation, find_operation
from dagfoundry.validation.schema import PipelineFile, ScheduleSettings, TaskSettings


def build_model(content: PipelineFile, catalog: Collection[Operation] = ()) -> PipelineSpec:
    """Build the model of a file that has passed every check and has its defaults applied."""
    settings = content.pipeline
    schedule: str | ScheduleSpec | None
    if isinstance(settings.schedule, ScheduleSettings):
        schedule = ScheduleSpec(
            uses=settings.schedule.uses,
            parameters=freeze_mapping(settings.schedule.parameters),
        )
    else:
        schedule = settings.schedule
    # Airflow allows no more than one run at a time with this schedule.
    max_active_runs = 1 if schedule == "@continuous" else settings.max_active_runs
    return PipelineSpec(
        dag_id=settings.name,
        schedule=schedule,
        start_date=settings.start_date,
        timezone=settings.timezone,
        catchup=settings.catchup,
        owner=settings.owner,
        tags=tuple(sorted(set(settings.tags))),
        tasks=tuple(
            _build_task(task_id, content.tasks[task_id], catalog)
            for task_id in sorted(content.tasks)
        ),
        description=settings.description,
        doc_md=settings.doc_md,
        end_date=settings.end_date,
        max_active_runs=max_active_runs,
        max_active_tasks=settings.max_active_tasks,
        dagrun_timeout=settings.dagrun_timeout,
        is_paused_upon_creation=settings.is_paused_upon_creation,
        params=tuple(
            ParamSpec(name, freeze_mapping(param.model_dump(exclude_unset=True)))
            for name, param in settings.params.items()
        ),
    )


def _build_task(task_id: str, task: TaskSettings, catalog: Collection[Operation]) -> TaskSpec:
    operation_id, _, version = task.uses.partition("@")
    resolved_op = find_operation(task.uses, catalog) if catalog else None
    parameters: dict[str, object] = dict(task.parameters)
    implied_deps: set[str] = set()

    if isinstance(resolved_op, Operation) and resolved_op.input_ports:
        for port in resolved_op.input_ports:
            if port.name not in parameters:
                continue
            raw = parameters[port.name]
            if port.is_list and isinstance(raw, list):
                refs: list[OutputRef] = []
                for item in raw:
                    if isinstance(item, dict) and item.keys() == {"from", "output"}:
                        ref = OutputRef(str(item["from"]), str(item["output"]))
                        refs.append(ref)
                        implied_deps.add(ref.producer)
                parameters[port.name] = refs
            elif isinstance(raw, dict) and raw.keys() == {"from", "output"}:
                ref = OutputRef(str(raw["from"]), str(raw["output"]))
                parameters[port.name] = ref
                implied_deps.add(ref.producer)

    settings: dict[str, Any] = {name: getattr(task, name) for name in TASK_SETTINGS}
    return TaskSpec(
        task_id=task_id,
        operation=operation_id,
        operation_version=int(version),
        parameters=freeze_mapping(parameters),
        dependencies=tuple(sorted(set(task.needs) | implied_deps)),
        bindings=freeze_mapping(task.bindings),
        **settings,
    )


def build_source_map(dag_id: str, source: ParsedFile, inherited: Origins) -> SourceMap:
    """Return where each field is written, by pipeline, task and path.

    An inherited setting is a field of the task, with a location in a `defaults` block.
    """
    result: dict[FieldKey, SourceLocation] = {}
    for path in source.value_locations:
        match path:
            case ("pipeline", *rest) if rest:
                key = FieldKey(dag_id, None, tuple(rest))
            case ("tasks", str(task_id), *rest):
                key = FieldKey(dag_id, task_id, tuple(rest))
            case _:
                continue
        result[key] = source.locate(path)
    for (task_id, name), location in inherited.items():
        result[FieldKey(dag_id, task_id, (name,))] = location
    return result
