"""Names inside task groups, and what a dependency on a group means for its tasks.

The ID of a task in a group starts with the names of its groups, such as `load.orders`, as it does
in Airflow. The names themselves have no dots, so an ID always says which groups a task is in.
"""

from collections.abc import Collection, Iterable, Iterator, Mapping
from typing import TypeVar

from dagfoundry.core.diagnostics import LogicalPath

_T = TypeVar("_T")


def join_id(group: str, name: str) -> str:
    """Return the ID of a task or a group in a group. At the top of a file the group is empty."""
    return f"{group}.{name}" if group else name


def group_of(name: str) -> str:
    """Return the ID of the closest group around a task or a group, or empty text."""
    return name.rpartition(".")[0]


def groups_around(name: str) -> Iterator[str]:
    """Yield the ID of each group around a task or a group, the closest one first."""
    while name := group_of(name):
        yield name


def find_groups(task_ids: Iterable[str]) -> list[str]:
    """Return the IDs of all groups around some tasks. A group comes before those inside it."""
    return sorted({group for task_id in task_ids for group in groups_around(task_id)})


def is_inside(name: str, group: str) -> bool:
    """Say whether a group contains a task or a group. Every name is inside the empty group."""
    return not group or name.startswith(f"{group}.")


def split_path(path: LogicalPath) -> tuple[str, LogicalPath]:
    """Split a path that starts at `tasks` into the ID of a task or group, and the rest."""
    name = ""
    while len(path) > 1 and path[0] == "tasks":
        name = join_id(name, str(path[1]))
        path = path[2:]
    return name, path


def find_name(written: str, owner: str, known: Collection[str]) -> str | None:
    """Return the ID that a name means where a task or a group needs it, or None.

    The search starts among the neighbours of the owner and goes outwards, so a task names its
    neighbours without the group, and anything else in the file by its whole ID. The owner and the
    groups around it are found last, because nothing can need those.
    """
    around = tuple(groups_around(owner))
    found = [name for group in (*around, "") if (name := join_id(group, written)) in known]
    return next((name for name in found if name != owner and name not in around), None) or next(
        iter(found), None
    )


def resolve_groups(
    needs: Mapping[str, Mapping[str, _T]], groups: Collection[str]
) -> dict[str, dict[str, _T]]:
    """Turn what tasks and groups need into the tasks that each task needs.

    A group waits by its first tasks, which need no other task in the group. What needs a group
    waits for its last tasks, which no other task in the group needs. Each dependency keeps the
    value that `needs` has for it. Nothing in `needs` may name a group around itself.
    """
    edges: dict[str, dict[str, _T]] = {name: {} for name in needs if name not in groups}
    members: dict[str, list[str]] = {name: [] for name in groups}
    for task in edges:
        for around in groups_around(task):
            # A name with a dot is not valid, but `validate` looks at what it needs all the same.
            if around in members:
                members[around].append(task)
    ends: dict[str, tuple[list[str], list[str]]] = {}

    def first_and_last(name: str) -> tuple[list[str], list[str]]:
        if name not in groups:
            return [name], [name]
        if name not in ends:
            inside = set(members[name])
            needed = {item for task in inside for item in edges[task] if item in inside}
            ends[name] = (
                [task for task in members[name] if inside.isdisjoint(edges[task])],
                [task for task in members[name] if task not in needed],
            )
        return ends[name]

    # Deepest first, because the ends of a group depend on every dependency inside it.
    written = sorted(
        ((name, needed) for name, items in needs.items() for needed in items),
        key=lambda pair: -_depth(common_group(*pair)),
    )
    for name, needed in written:
        for task in first_and_last(name)[0]:
            for last in first_and_last(needed)[1]:
                edges[task].setdefault(last, needs[name][needed])
    return edges


def common_group(first: str, second: str) -> str:
    """Return the ID of the closest group that is around both, or empty text."""
    others = {group_of(second), *groups_around(second)}
    return next((name for name in (group_of(first), *groups_around(first)) if name in others), "")


def _depth(group: str) -> int:
    return group.count(".") + 1 if group else 0


def project_edges(
    edges: Mapping[str, Collection[str]],
) -> dict[str, dict[str, dict[str, tuple[str, str]]]]:
    """Return what the neighbours in each group need from each other, through any of their tasks.

    The result has, by group, what each neighbour needs, with one dependency of a task as example.
    """
    result: dict[str, dict[str, dict[str, tuple[str, str]]]] = {}
    for task, needs in edges.items():
        for needed in needs:
            group = common_group(task, needed)
            sides = [_neighbour(name, group) for name in (task, needed)]
            result.setdefault(group, {}).setdefault(sides[0], {}).setdefault(
                sides[1], (task, needed)
            )
    return result


def _neighbour(name: str, group: str) -> str:
    """Return the task or group directly inside a group that is, or contains, a task."""
    rest = name.removeprefix(f"{group}.") if group else name
    return join_id(group, rest.partition(".")[0])
