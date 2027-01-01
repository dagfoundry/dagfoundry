"""Turn a checked file into the immutable model and its source map."""

from collections.abc import Collection, Mapping
from dataclasses import replace
from typing import Any

from dagfoundry.compiler.inheritance import Origins
from dagfoundry.core.diagnostics import LogicalPath, SourceLocation
from dagfoundry.core.groups import find_name, resolve_groups, split_path
from dagfoundry.core.models import (
    TASK_SETTINGS,
    AssetSchedule,
    FieldKey,
    OutputRef,
    ParamSpec,
    PipelineSpec,
    ScheduleSpec,
    SourceMap,
    TaskSpec,
    asset_order,
    freeze_mapping,
)
from dagfoundry.parsers.yaml import ParsedFile
from dagfoundry.registry.operations import (
    Operation,
    ParameterType,
    find_operation,
    is_output_reference,
)
from dagfoundry.validation.schema import (
    GroupSettings,
    PipelineFile,
    ScheduleSettings,
    TaskSettings,
    walk_tasks,
)


def build_model(content: PipelineFile, catalog: Collection[Operation] = ()) -> PipelineSpec:
    """Build the model of a file that has passed every check and has its defaults applied."""
    settings = content.pipeline
    schedule: str | ScheduleSpec | AssetSchedule | None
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
        tasks=tuple(_build_tasks(dict(walk_tasks(content)), catalog)[0]),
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


def _build_tasks(
    entries: Mapping[str, TaskSettings | GroupSettings], catalog: Collection[Operation]
) -> tuple[list[TaskSpec], dict[str, dict[str, str]]]:
    """Build the tasks of every group, and find the tasks that each of them needs.

    For each of those the result says which task or group has the entry in `needs`.
    """
    tasks: dict[str, TaskSpec] = {}
    needs: dict[str, dict[str, str]] = {}
    for owner, entry in entries.items():
        names = (find_name(name, owner, entries.keys()) or name for name in entry.needs)
        needs[owner] = dict.fromkeys(names, owner)
        if isinstance(entry, TaskSettings):
            tasks[owner] = _build_task(owner, entry, catalog, entries.keys())
            needs[owner].update(dict.fromkeys(tasks[owner].dependencies, owner))
    edges = resolve_groups(needs, entries.keys() - tasks.keys())
    models = [
        replace(tasks[task_id], dependencies=tuple(sorted(edges[task_id])))
        for task_id in sorted(tasks)
    ]
    return models, edges


def _build_task(
    task_id: str, task: TaskSettings, catalog: Collection[Operation], known: Collection[str]
) -> TaskSpec:
    """Build a task whose dependencies are only the tasks that it takes an output from."""
    operation_id, _, version = task.uses.partition("@")
    resolved_op = find_operation(task.uses, catalog) if catalog else None
    parameters: dict[str, object] = dict(task.parameters)
    implied_deps: set[str] = set()

    def reference(raw: dict[str, object]) -> OutputRef:
        written = str(raw["from"])
        output = str(raw["output"]) if "output" in raw else None
        ref = OutputRef(find_name(written, task_id, known) or written, output)
        implied_deps.add(ref.producer)
        return ref

    def link(value: object) -> object:
        """Copy a value with a reference in place of each mapping that is one."""
        if isinstance(value, dict):
            return (
                reference(value)
                if is_output_reference(value)
                else {name: link(item) for name, item in value.items()}
            )
        return [link(item) for item in value] if isinstance(value, list) else value

    if isinstance(resolved_op, Operation):
        for parameter in resolved_op.parameters:
            if parameter.accepts_outputs and parameter.name in parameters:
                parameters[parameter.name] = link(parameters[parameter.name])
            if parameter.type is ParameterType.TASK_NAMES:
                names: Any = parameters[parameter.name]
                parameters[parameter.name] = [
                    find_name(name, task_id, known) or name for name in names
                ]
        for port in resolved_op.input_ports:
            if port.name not in parameters:
                continue
            raw = parameters[port.name]
            if port.is_list and isinstance(raw, list):
                parameters[port.name] = [
                    reference(item)
                    for item in raw
                    if isinstance(item, dict) and item.keys() == {"from", "output"}
                ]
            elif isinstance(raw, dict) and raw.keys() == {"from", "output"}:
                parameters[port.name] = reference(raw)

    settings: dict[str, Any] = {name: getattr(task, name) for name in TASK_SETTINGS}
    return TaskSpec(
        task_id=task_id,
        operation=operation_id,
        operation_version=int(version),
        parameters=freeze_mapping(parameters),
        dependencies=tuple(sorted(implied_deps)),
        bindings=freeze_mapping(task.bindings),
        inlets=tuple(sorted(set(task.inlets), key=asset_order)),
        outlets=tuple(sorted(set(task.outlets), key=asset_order)),
        **settings,
    )


def build_source_map(
    content: PipelineFile,
    source: ParsedFile,
    inherited: Origins,
    catalog: Collection[Operation] = (),
) -> SourceMap:
    """Return where each field is written, by pipeline, task and path.

    An inherited setting is a field of the task, with a location in a `defaults` block. A task that
    a group makes wait has the task that it waits for behind `needs` in the path, with the location
    of the `needs` of that group.
    """
    dag_id = content.pipeline.name
    entries = dict(walk_tasks(content))
    paths: dict[str, LogicalPath] = {}
    result: dict[FieldKey, SourceLocation] = {}
    for path in source.value_locations:
        match path:
            case ("pipeline", *rest) if rest:
                key = FieldKey(dag_id, None, tuple(rest))
            case ("tasks", _, *_):
                name, inner = split_path(path)
                if inner == ():
                    paths[name] = path
                if isinstance(entries[name], GroupSettings):
                    continue
                key = FieldKey(dag_id, name, inner)
            case _:
                continue
        result[key] = source.locate(path)
    for (task_id, name), location in inherited.items():
        result[FieldKey(dag_id, task_id, (name,))] = location
    for task_id, needs in _build_tasks(entries, catalog)[1].items():
        for needed, owner in needs.items():
            if owner != task_id:
                location = source.locate((*paths[owner], "needs"))
                result[FieldKey(dag_id, task_id, ("needs", needed))] = location
                result.setdefault(FieldKey(dag_id, task_id, ("needs",)), location)
    return result
