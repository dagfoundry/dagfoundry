"""Check that every `needs` entry names a task, and that no tasks need each other in a loop."""

from itertools import pairwise

from dagfoundry.core.diagnostics import (
    Diagnostic,
    DiagnosticCollector,
    RelatedLocation,
    SourceLocation,
)
from dagfoundry.core.graph import find_cycles
from dagfoundry.core.wording import closest, did_you_mean
from dagfoundry.validation.schema import CheckedFile

# With more tasks than this, a list of them is too long to help.
_MAX_LISTED_TASKS = 10


def check_dependencies(file: CheckedFile, collector: DiagnosticCollector) -> None:
    """Report each unknown task in `needs`, and one cycle per group of tasks in a loop."""
    # Where each task names each task it needs.
    entries: dict[str, dict[str, SourceLocation]] = {}
    for task_id, task in file.tasks.items():
        entries[task_id] = {}
        # The schema check has already reported a problem with `needs` if it is None.
        for index, needed in enumerate(task.needs or ()):
            path = ("tasks", task_id, "needs", index)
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
                        suggestion=_suggest(needed, sorted(file.tasks.keys() - {task_id})),
                    )
                )

    for cycle in find_cycles(entries):
        *others, closing = (
            RelatedLocation(entries[task_id][needed], f"{task_id} needs {needed}")
            for needed, task_id in pairwise((cycle[-1], *cycle))
        )
        collector.add(
            Diagnostic(
                code="DF203",
                location=closing.location,
                path=("tasks", cycle[-1], "needs"),
                message=f"Dependency cycle: {' → '.join((*cycle, cycle[0]))}",
                related=tuple(others),
            )
        )


def _suggest(needed: str, others: list[str]) -> str | None:
    if option := closest(needed, others):
        return did_you_mean(option)
    if 0 < len(others) <= _MAX_LISTED_TASKS:
        names = ", ".join(f'"{task_id}"' for task_id in others)
        return f"Other tasks in the file: {names}."
    return None
