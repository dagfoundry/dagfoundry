"""Check that every `needs` entry names a task, and that no tasks need each other in a loop."""

from collections.abc import Collection, Iterator, Mapping
from itertools import pairwise

from dagfoundry.core.diagnostics import (
    Diagnostic,
    DiagnosticCollector,
    LogicalPath,
    RelatedLocation,
    SourceLocation,
)
from dagfoundry.core.graph import find_cycles
from dagfoundry.core.wording import closest, did_you_mean
from dagfoundry.registry.operations import Operation, find_operation
from dagfoundry.validation.schema import CheckedFile, UsableTask

# With more tasks than this, a list of them is too long to help.
_MAX_LISTED_TASKS = 10


def check_dependencies(
    file: CheckedFile,
    collector: DiagnosticCollector,
    catalog: Collection[Operation] = (),
) -> None:
    """Report each unknown task in `needs` or port refs, and one cycle per loop."""
    # Where each task names each task it needs.
    entries: dict[str, dict[str, SourceLocation]] = {}
    for task_id, task in file.tasks.items():
        entries[task_id] = {}
        # The schema check has already reported a problem with `needs` if it is None.
        for index, needed in enumerate(task.needs or ()):
            path: LogicalPath = ("tasks", task_id, "needs", index)
            location = file.source.locate(path)
            if needed in file.tasks:
                entries[task_id].setdefault(needed, location)
            else:
                collector.add(
                    Diagnostic(
                        code="DF101",
                        location=location,
                        path=path,
                        message=f'Unknown task "{needed}".',
                        # A task cannot need itself, so its own ID is never the right correction.
                        suggestion=suggest_task(needed, sorted(file.tasks.keys() - {task_id})),
                    )
                )
        for producer, path in _port_producers(task_id, task, catalog):
            location = file.source.locate_value(path)
            if producer in file.tasks:
                entries[task_id].setdefault(producer, location)
            else:
                collector.add(
                    Diagnostic(
                        code="DF101",
                        location=location,
                        path=path,
                        message=f'Unknown task "{producer}".',
                        suggestion=suggest_task(producer, sorted(file.tasks.keys() - {task_id})),
                    )
                )

    for cycle in find_cycles(entries):
        collector.add(describe_cycle(cycle, entries, ("tasks", cycle[-1], "needs")))


def describe_cycle(
    cycle: tuple[str, ...],
    entries: Mapping[str, Mapping[str, SourceLocation]],
    path: LogicalPath,
) -> Diagnostic:
    """Describe a cycle, given where each task names each task it needs."""
    *others, closing = (
        RelatedLocation(entries[task_id][needed], f"{task_id} needs {needed}")
        for needed, task_id in pairwise((cycle[-1], *cycle))
    )
    return Diagnostic(
        code="DF203",
        location=closing.location,
        path=path,
        message=f"Dependency cycle: {' → '.join((*cycle, cycle[0]))}",
        related=tuple(others),
    )


def _port_producers(
    task_id: str, task: UsableTask, catalog: Collection[Operation]
) -> Iterator[tuple[str, LogicalPath]]:
    """Yield `(producer, path)` for every `{from, output}` reference in a declared input port."""
    if not catalog or task.uses is None or task.parameters is None:
        return
    operation = find_operation(task.uses, catalog)
    if not isinstance(operation, Operation) or not operation.input_ports:
        return
    for port in operation.input_ports:
        if port.name not in task.parameters:
            continue
        value = task.parameters[port.name]
        if port.is_list and isinstance(value, list):
            for index, item in enumerate(value):
                if (
                    isinstance(item, dict)
                    and item.keys() == {"from", "output"}
                    and isinstance(item["from"], str)
                ):
                    yield item["from"], ("tasks", task_id, "with", port.name, index, "from")
        elif (
            isinstance(value, dict)
            and value.keys() == {"from", "output"}
            and isinstance(value["from"], str)
        ):
            yield value["from"], ("tasks", task_id, "with", port.name, "from")


def suggest_task(needed: str, others: list[str]) -> str | None:
    """Suggest what an unknown task name could have meant."""
    if option := closest(needed, others):
        return did_you_mean(option)
    if 0 < len(others) <= _MAX_LISTED_TASKS:
        names = ", ".join(f'"{task_id}"' for task_id in others)
        return f"Other tasks in the file: {names}."
    return None
