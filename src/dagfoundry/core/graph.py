"""Find cycles in a graph of tasks or pipelines, and what a change in one of them can affect."""

from collections import deque
from collections.abc import Collection, Mapping
from graphlib import CycleError, TopologicalSorter


def find_cycles(dependencies: Mapping[str, Collection[str]]) -> tuple[tuple[str, ...], ...]:
    """Find the cycles in a graph that maps each task to the tasks it needs.

    Tasks that all depend on each other can form a huge number of cycles. Such a group gives only
    one: the shortest cycle through its smallest task ID. The cycle starts with that task and
    follows the direction of execution, so each task needs the one before it, and the first needs
    the last. The order of the input makes no difference.
    """
    dependents: dict[str, list[str]] = {}
    for task, needs in dependencies.items():
        for needed in needs:
            dependents.setdefault(needed, []).append(task)

    cycles: list[tuple[str, ...]] = []
    remaining = dict(dependencies)
    while True:
        try:
            TopologicalSorter(remaining).prepare()
        except CycleError as error:
            # Which cycle this is depends on the input order, so only use it to find the group.
            member = error.args[1][0]
        else:
            return tuple(sorted(cycles))
        group = _reachable(member, dependencies) & _reachable(member, dependents)
        cycles.append(_shortest_cycle(min(group), dependencies))
        remaining = {task: needs for task, needs in remaining.items() if task not in group}


def find_causes(
    dependencies: Mapping[str, Collection[str]], changed: Collection[str]
) -> dict[str, tuple[str, ...]]:
    """Find what needs something that changed, directly or through others, without the changed.

    `dependencies` maps each name to what it needs. The result is sorted, and gives for each name
    the changed ones that it needs.
    """
    dependents: dict[str, list[str]] = {}
    for name, needs in dependencies.items():
        for needed in needs:
            dependents.setdefault(needed, []).append(name)
    causes: dict[str, list[str]] = {}
    for origin in sorted(changed):
        for name in _reachable(origin, dependents) - set(changed):
            causes.setdefault(name, []).append(origin)
    return {name: tuple(causes[name]) for name in sorted(causes)}


def _reachable(start: str, edges: Mapping[str, Collection[str]]) -> set[str]:
    """Return a task and everything that its edges lead to."""
    found = {start}
    stack = [start]
    while stack:
        new = set(edges.get(stack.pop(), ())) - found
        found |= new
        stack += new
    return found


def _shortest_cycle(start: str, dependencies: Mapping[str, Collection[str]]) -> tuple[str, ...]:
    """Search breadth first from a task that is in a cycle until the search is back at it."""
    needed_by: dict[str, str] = {}
    queue = deque([start])
    while start not in needed_by:
        task = queue.popleft()
        # Sorted, so that the choice between cycles of the same length is always the same.
        for needed in sorted(dependencies.get(task, ())):
            if needed not in needed_by:
                needed_by[needed] = task
                queue.append(needed)
    cycle = [start]
    while (task := needed_by[cycle[-1]]) != start:
        cycle.append(task)
    return tuple(cycle)
