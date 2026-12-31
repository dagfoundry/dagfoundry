"""Check that every `needs` entry names a task, and that no tasks need each other in a loop."""

from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass
from itertools import pairwise

from dagfoundry.core.diagnostics import (
    Diagnostic,
    DiagnosticCollector,
    LogicalPath,
    RelatedLocation,
    SourceLocation,
)
from dagfoundry.core.graph import find_cycles
from dagfoundry.core.groups import (
    find_name,
    group_of,
    groups_around,
    is_inside,
    project_edges,
    resolve_groups,
)
from dagfoundry.core.wording import closest, did_you_mean
from dagfoundry.registry.operations import (
    Operation,
    ParameterType,
    find_operation,
    find_output_references,
)
from dagfoundry.validation.schema import CheckedFile, UsableGroup, UsableTask

# With more tasks than this, a list of them is too long to help.
_MAX_LISTED_TASKS = 10


@dataclass(frozen=True)
class _Written:
    """Where a file says that a task or a group needs something."""

    location: SourceLocation
    # The `needs` of the task or the group, or the name in a reference to an output.
    path: LogicalPath


def check_dependencies(
    file: CheckedFile,
    collector: DiagnosticCollector,
    catalog: Collection[Operation] = (),
) -> None:
    """Report each unknown name in `needs` or in a reference to an output, and one cycle per loop."""
    known = {*file.tasks, *file.groups}
    # Where each task or group names each thing it needs.
    entries: dict[str, dict[str, _Written]] = {}

    def report(code: str, path: LogicalPath, message: str, suggestion: str | None) -> None:
        # The name of an entry in `needs` is the entry itself.
        locate = file.source.locate if "needs" in path[-2:] else file.source.locate_value
        collector.add(
            Diagnostic(
                code=code,
                location=locate(path),
                path=path,
                message=message,
                suggestion=suggestion,
            )
        )

    def add(owner: str, written: str, path: LogicalPath, location: SourceLocation) -> None:
        """Note one dependency, or report why it cannot be one."""
        needed = find_name(written, owner, known)
        if needed is None:
            # Nothing can need itself, so its own ID is never the right correction.
            others = sorted(_names_from(owner, known))
            report("DF101", path, f'Unknown task "{written}".', suggest_task(written, others))
        elif is_inside(owner, needed):
            message = f'Task "{owner}" needs the group that it is in, "{needed}".'
            if owner in file.groups:
                message = f'Group "{owner}" needs a group that it is in, "{needed}".'
            report("DF203", path, message, "Name the tasks that come before it.")
        elif owner in file.groups and (needed == owner or is_inside(needed, owner)):
            what = "itself" if needed == owner else f'"{needed}", which is in it'
            report("DF203", path, f'Group "{owner}" needs {what}.', "Remove it.")
        elif path[-2] != "needs" and needed in file.groups:
            message = f'"{written}" is a group, and only a task has an output.'
            report("DF101", path, message, "Name one of its tasks.")
        else:
            field = path[:-1] if path[-2] == "needs" else path
            entries[owner].setdefault(needed, _Written(location, field))

    owners: list[tuple[str, UsableTask | UsableGroup]] = [
        *file.tasks.items(),
        *file.groups.items(),
    ]
    for owner, entry in owners:
        entries[owner] = {}
        # The schema check has already reported a problem with `needs` if it is None.
        for index, needed in enumerate(entry.needs or ()):
            path: LogicalPath = (*entry.path, "needs", index)
            add(owner, needed, path, file.source.locate(path))
        if isinstance(entry, UsableTask):
            for producer, path in _producers(entry, catalog):
                add(owner, producer, path, file.source.locate_value(path))

    edges = resolve_groups(entries, file.groups.keys())
    _check_cycles(edges, known, collector)
    for owner, task in file.tasks.items():
        choices = tuple(_choices(task, catalog))
        found = {path: find_name(name, owner, known) for name, path in choices}
        for name, path in choices:
            if found[path] is None:
                others = sorted(_names_from(owner, known))
                report("DF101", path, f'Unknown task "{name}".', suggest_task(name, others))
        _check_branch(owner, choices, found, edges, report, collector)


def _choices(task: UsableTask, catalog: Collection[Operation]) -> Iterator[tuple[str, LogicalPath]]:
    """Yield the name and the path of each task that a branch can choose."""
    operation = find_operation(task.uses, catalog) if catalog and task.uses is not None else None
    if not isinstance(operation, Operation) or task.parameters is None:
        return
    for parameter in operation.parameters:
        names = task.parameters.get(parameter.name)
        if parameter.type is ParameterType.TASK_NAMES and isinstance(names, list):
            for index, name in enumerate(names):
                if isinstance(name, str):
                    yield name, (*task.path, "with", parameter.name, index)


def _check_branch(
    branch: str,
    choices: Sequence[tuple[str, LogicalPath]],
    found: Mapping[LogicalPath, str | None],
    edges: Mapping[str, Mapping[str, _Written]],
    report: Callable[[str, LogicalPath, str, str | None], None],
    collector: DiagnosticCollector,
) -> None:
    """Report a choice that does not come right after its branch, and a task that never runs."""
    can_run: set[str] = set()
    for name, path in choices:
        chosen = found[path]
        if chosen is None:
            continue
        # Airflow starts a group with the tasks that need no other task in it.
        inside = {task for task in edges if is_inside(task, chosen)}
        first = {task for task in inside if inside.isdisjoint(edges[task])} or {chosen}
        can_run |= first
        if any(branch not in edges.get(task, ()) for task in first):
            message = f'"{branch}" can choose "{name}", which does not come right after it.'
            suggestion = None if chosen == branch else f'Add "{branch}" to the "needs" of "{name}".'
            report("DF204", path, message, suggestion)
    if not choices or None in found.values():
        return
    # What comes after a chosen task runs too, also if it needs the branch itself.
    while more := {task for task in edges if not can_run.isdisjoint(edges[task])} - can_run:
        can_run |= more
    for task in edges:
        if branch in edges[task] and task not in can_run:
            written = edges[task][branch]
            collector.add(
                Diagnostic(
                    code="DF204",
                    location=written.location,
                    path=written.path,
                    message=f'Task "{task}" never runs, because "{branch}" cannot choose it.',
                    suggestion=f'Add it to the "choices" of "{branch}".',
                )
            )


def _names_from(owner: str, known: Collection[str]) -> Iterator[str]:
    """Yield the shortest name for everything that a task or a group could need."""
    around = {group_of(owner), *groups_around(owner), ""}
    for name in known:
        if name != owner and name not in around and not is_inside(name, owner):
            yield name.rpartition(".")[2] if group_of(name) in around else name


def _check_cycles(
    edges: Mapping[str, Mapping[str, _Written]],
    known: set[str],
    collector: DiagnosticCollector,
) -> None:
    """Report tasks that need each other in a loop, and groups that do."""

    def place(task: str, needed: str) -> RelatedLocation:
        return RelatedLocation(edges[task][needed].location, f"{task} needs {needed}")

    in_cycle: set[str] = set()
    for cycle in find_cycles(edges):
        in_cycle.update(cycle)
        places = [place(task, needed) for needed, task in pairwise((cycle[-1], *cycle))]
        path = edges[cycle[-1]][cycle[-2] if len(cycle) > 1 else cycle[0]].path
        collector.add(describe_cycle(cycle, places, path))

    # A task can come between two tasks of a group without a loop of tasks. Airflow 3.4 warns about
    # that, and 3.5 will refuse it.
    for _, neighbours in sorted(project_edges(edges).items()):
        for cycle in find_cycles(neighbours):
            # A name with a dot is not valid, and looks like a group that does not exist.
            if not known.issuperset(cycle) or any(
                task == name or is_inside(task, name) for task in in_cycle for name in cycle
            ):
                continue
            examples = [neighbours[name][needed] for needed, name in pairwise((cycle[-1], *cycle))]
            collector.add(
                describe_cycle(
                    cycle,
                    [place(*example) for example in examples],
                    edges[examples[-1][0]][examples[-1][1]].path,
                    "Airflow 3.5 will refuse a group that has to start before and after "
                    "something else. Move a task out of the group.",
                )
            )


def describe_cycle(
    cycle: tuple[str, ...],
    places: Sequence[RelatedLocation],
    path: LogicalPath,
    suggestion: str | None = None,
) -> Diagnostic:
    """Describe a cycle, given where each member needs the one before it, the first one first."""
    *others, closing = places
    return Diagnostic(
        code="DF203",
        location=closing.location,
        path=path,
        message=f"Dependency cycle: {' → '.join((*cycle, cycle[0]))}",
        suggestion=suggestion,
        related=tuple(others),
    )


def _producers(
    task: UsableTask, catalog: Collection[Operation]
) -> Iterator[tuple[str, LogicalPath]]:
    """Yield the task and the path of every reference to an output, where one is accepted."""
    if not catalog or task.uses is None or task.parameters is None:
        return
    operation = find_operation(task.uses, catalog)
    if not isinstance(operation, Operation):
        return
    for place, reference in find_output_references(operation, task.parameters):
        if isinstance(reference["from"], str):
            yield reference["from"], (*task.path, "with", *place, "from")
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
                    yield item["from"], (*task.path, "with", port.name, index, "from")
        elif (
            isinstance(value, dict)
            and value.keys() == {"from", "output"}
            and isinstance(value["from"], str)
        ):
            yield value["from"], (*task.path, "with", port.name, "from")


def suggest_task(needed: str, others: list[str]) -> str | None:
    """Suggest what an unknown task name could have meant."""
    if option := closest(needed, others):
        return did_you_mean(option)
    if 0 < len(others) <= _MAX_LISTED_TASKS:
        names = ", ".join(f'"{task_id}"' for task_id in others)
        return f"Other tasks in the file: {names}."
    return None
