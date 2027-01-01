"""Check what pipelines need from each other: assets, runs that they start and runs they wait for.

Everything here is a warning. A system outside these files can update an asset, and a DAG can be
written in Python.
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from itertools import pairwise

from dagfoundry.core.diagnostics import (
    Diagnostic,
    DiagnosticCollector,
    LogicalPath,
    RelatedLocation,
    Severity,
    SourceLocation,
)
from dagfoundry.core.graph import find_cycles
from dagfoundry.core.models import PipelineSpec, TaskSpec
from dagfoundry.core.wording import closest, did_you_mean
from dagfoundry.registry.builtin import DAG_TRIGGER, DAG_WAIT
from dagfoundry.validation.assets import normalized_uri
from dagfoundry.validation.schema import CheckedFile
from dagfoundry.validation.semantic import written_assets

# Comes between a DAG ID and a task ID. Neither can contain it.
_SEPARATOR = "/"


@dataclass(frozen=True)
class _Place:
    """Where a pipeline says that it needs another one, or starts it."""

    location: SourceLocation
    path: LogicalPath
    label: str


def check_links(
    pipelines: Sequence[tuple[CheckedFile, PipelineSpec]],
    collector: DiagnosticCollector,
    *,
    is_complete: bool,
) -> None:
    """Report loops between pipelines, and names that no pipeline has.

    Without all files nobody can tell whether a name is missing, so `is_complete` says whether to
    report those.
    """
    if is_complete:
        _check_assets(pipelines, collector)
        _check_dag_ids(pipelines, collector)
    _check_start_loops(pipelines, collector)
    _check_wait_loops(pipelines, collector)


def _other_dag(task: TaskSpec, *references: str) -> str | None:
    """Return the DAG that a task names, if it uses one of some operations.

    A template has its value only in a run.
    """
    if f"{task.operation}@{task.operation_version}" not in references:
        return None
    dag = dict(task.parameters.fields).get("dag")
    return dag if isinstance(dag, str) and "{" not in dag else None


def _check_assets(
    pipelines: Sequence[tuple[CheckedFile, PipelineSpec]], collector: DiagnosticCollector
) -> None:
    outlets = [asset for _, model in pipelines for task in model.tasks for asset in task.outlets]
    names = sorted({asset.name for asset in outlets})
    # An asset with the same URI and another name has an error of its own.
    uris = {normalized_uri(asset.uri) for asset in outlets}
    for file, _ in pipelines:
        reported: set[str] = set()
        for path, asset in written_assets(file):
            is_known = asset.name in names or normalized_uri(asset.uri) in uris
            if is_known or asset.name in reported:
                continue
            reported.add(asset.name)
            effect = ", so it does not start this one" if path[0] == "pipeline" else ""
            collector.add(
                Diagnostic(
                    code="DF104",
                    severity=Severity.WARNING,
                    location=file.source.locate_value(path),
                    path=path,
                    message=f'No pipeline here produces the asset "{asset.name}"{effect}.',
                    suggestion=did_you_mean(closest(asset.name, names)),
                )
            )


def _check_dag_ids(
    pipelines: Sequence[tuple[CheckedFile, PipelineSpec]], collector: DiagnosticCollector
) -> None:
    known = sorted(model.dag_id for _, model in pipelines)
    for file, model in pipelines:
        for task in model.tasks:
            dag_id = _other_dag(task, DAG_TRIGGER.reference, DAG_WAIT.reference)
            if dag_id is None or dag_id in known:
                continue
            path = _path_of_dag(file, task)
            collector.add(
                Diagnostic(
                    code="DF101",
                    severity=Severity.WARNING,
                    location=file.source.locate_value(path),
                    path=path,
                    message=f'No pipeline here has the DAG ID "{dag_id}".',
                    suggestion=did_you_mean(closest(dag_id, known)),
                )
            )


def _path_of_dag(file: CheckedFile, task: TaskSpec) -> LogicalPath:
    return (*file.tasks[task.task_id].path, "with", "dag")


def _check_start_loops(
    pipelines: Sequence[tuple[CheckedFile, PipelineSpec]], collector: DiagnosticCollector
) -> None:
    """Report pipelines whose runs start each other, through assets and `dag.trigger@1`."""
    producers: dict[str, set[str]] = {}
    for _, model in pipelines:
        for task in model.tasks:
            for asset in task.outlets:
                producers.setdefault(asset.name, set()).add(model.dag_id)

    # For each pipeline, the ones that start it.
    starts: dict[str, dict[str, _Place]] = {model.dag_id: {} for _, model in pipelines}
    for file, model in pipelines:
        for path, asset in written_assets(file):
            # Only the assets of the schedule start anything.
            if path[0] != "pipeline":
                continue
            for producer in producers.get(asset.name, ()):
                label = f'{model.dag_id} runs after the asset "{asset.name}" of {producer}'
                place = _Place(file.source.locate_value(path), path, label)
                starts[model.dag_id].setdefault(producer, place)
        for task in model.tasks:
            dag_id = _other_dag(task, DAG_TRIGGER.reference)
            if dag_id in starts:
                path = _path_of_dag(file, task)
                label = f'{model.dag_id} starts {dag_id} in the task "{task.task_id}"'
                place = _Place(file.source.locate_value(path), path, label)
                starts[dag_id].setdefault(model.dag_id, place)
    for cycle in find_cycles(starts):
        places = [starts[started][starter] for starter, started in _edges(cycle)]
        _report_loop(
            collector,
            f"Pipelines start each other: {' → '.join((*cycle, cycle[0]))}"
            if len(cycle) > 1
            else f'Pipeline "{cycle[0]}" starts itself.',
            "Each run can start the next one without end. Remove one of the links.",
            places,
        )


def _check_wait_loops(
    pipelines: Sequence[tuple[CheckedFile, PipelineSpec]], collector: DiagnosticCollector
) -> None:
    """Report tasks that can never start, because they wait for something that comes after them.

    Two pipelines can wait for tasks of each other without such a loop, so this follows tasks.
    """
    waits: dict[tuple[str, str], _Place] = {}
    needs: dict[str, set[str]] = {}
    dag_ids = {model.dag_id for _, model in pipelines}
    for file, model in pipelines:
        for task in model.tasks:
            waiting = _node(model.dag_id, task.task_id)
            needs[waiting] = {_node(model.dag_id, name) for name in task.dependencies}
            dag_id = _other_dag(task, DAG_WAIT.reference)
            parameters = dict(task.parameters.fields)
            # With an offset it waits for an earlier run, which does not wait for this one.
            if dag_id not in dag_ids or parameters.get("offset") is not None:
                continue
            awaited = str(parameters.get("task") or "")
            path = _path_of_dag(file, task)
            what = f'the task "{awaited}" of {dag_id}' if awaited else dag_id
            waits[waiting, _node(str(dag_id), awaited)] = _Place(
                file.source.locate_value(path),
                path,
                f'{model.dag_id} waits for {what} in the task "{task.task_id}"',
            )
            needs[waiting].add(_node(str(dag_id), awaited))
    if not waits:
        return
    for _, model in pipelines:
        # A whole run ends after all of its tasks.
        needs[_node(model.dag_id, "")] = {_node(model.dag_id, task.task_id) for task in model.tasks}
    for cycle in find_cycles(needs):
        edges = [(after, before) for before, after in _edges(cycle) if (after, before) in waits]
        names = [before.partition(_SEPARATOR)[0] for _, before in edges]
        _report_loop(
            collector,
            f"Pipelines wait for each other: {' → '.join((*names, names[0]))}"
            if len(names) > 1
            else f'Pipeline "{names[0]}" waits for itself.',
            "These tasks wait until their timeout. Remove one of the waits.",
            [waits[edge] for edge in edges],
        )


def _node(dag_id: str, task_id: str) -> str:
    """Name a task, or the end of a whole run if the task ID is empty."""
    return f"{dag_id}{_SEPARATOR}{task_id}"


def _edges(cycle: tuple[str, ...]) -> Iterable[tuple[str, str]]:
    """Yield each member of a cycle with the one after it, which needs it."""
    return pairwise((*cycle, cycle[0]))


def _report_loop(
    collector: DiagnosticCollector, message: str, suggestion: str, places: Sequence[_Place]
) -> None:
    *others, closing = places
    collector.add(
        Diagnostic(
            code="DF205",
            severity=Severity.WARNING,
            location=closing.location,
            path=closing.path,
            message=message,
            suggestion=suggestion,
            related=tuple(RelatedLocation(place.location, place.label) for place in others),
        )
    )
