"""Turn a checked file into the immutable model and its source map."""

from dagfoundry.core.diagnostics import SourceLocation
from dagfoundry.core.models import FieldKey, PipelineSpec, SourceMap, TaskSpec, freeze_mapping
from dagfoundry.parsers.yaml import ParsedFile
from dagfoundry.validation.schema import PipelineFile, TaskSettings


def build_model(content: PipelineFile) -> PipelineSpec:
    """Build the model of a file that has passed every check."""
    settings = content.pipeline
    return PipelineSpec(
        dag_id=settings.name,
        schedule=settings.schedule,
        start_date=settings.start_date,
        timezone=settings.timezone,
        catchup=settings.catchup,
        owner=settings.owner,
        tags=tuple(sorted(set(settings.tags))),
        tasks=tuple(
            _build_task(task_id, content.tasks[task_id]) for task_id in sorted(content.tasks)
        ),
    )


def _build_task(task_id: str, task: TaskSettings) -> TaskSpec:
    operation, _, version = task.uses.partition("@")
    return TaskSpec(
        task_id=task_id,
        operation=operation,
        operation_version=int(version),
        parameters=freeze_mapping(task.parameters),
        dependencies=tuple(sorted(set(task.needs))),
        retries=task.retries,
    )


def build_source_map(dag_id: str, source: ParsedFile) -> SourceMap:
    """Return where each field is written, by pipeline, task and path."""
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
    return result
