"""Checks on names in task groups, and on what a dependency on a group means."""

import pytest

from dagfoundry.core.groups import (
    find_groups,
    find_name,
    groups_around,
    is_inside,
    project_edges,
    resolve_groups,
    split_path,
)


def edges(needs: dict[str, list[str]], *groups: str) -> dict[str, list[str]]:
    written = {owner: dict.fromkeys(names, owner) for owner, names in needs.items()}
    return {task: sorted(found) for task, found in resolve_groups(written, groups).items()}


def test_the_groups_around_a_task_come_from_its_id() -> None:
    assert list(groups_around("a.b.c")) == ["a.b", "a"]
    assert list(groups_around("a")) == []
    assert find_groups(["a.b.c", "d", "a.e"]) == ["a", "a.b"]
    assert is_inside("a.b", "a") and is_inside("a", "")
    assert not is_inside("ab.c", "a") and not is_inside("a", "a")


def test_a_path_in_a_file_gives_the_id_of_the_task() -> None:
    assert split_path(("tasks", "a", "tasks", "b", "needs", 0)) == ("a.b", ("needs", 0))
    # A task can have the name of a field.
    assert split_path(("tasks", "tasks", "tasks", "with")) == ("tasks.with", ())
    assert split_path(("tasks", "a", "tasks")) == ("a", ("tasks",))


@pytest.mark.parametrize(
    ("written", "owner", "expected"),
    [
        ("b", "g.a", "g.b"),
        # The closest one wins.
        ("x", "g.h.c", "g.x"),
        ("x", "a", "x"),
        ("h.c", "g.a", "g.h.c"),
        ("g.h.c", "g.a", "g.h.c"),
        # A task cannot need itself, so this is the one outside the group.
        ("x", "g.x", "x"),
        ("b", "a", None),
        # Nothing else has the name, so the checks have something to report.
        ("b", "g.b", "g.b"),
        ("g", "g.a", "g"),
    ],
)
def test_a_name_is_looked_up_from_the_inside_out(
    written: str, owner: str, expected: str | None
) -> None:
    known = {"a", "x", "g", "g.a", "g.b", "g.x", "g.h", "g.h.c"}
    assert find_name(written, owner, known) == expected


def test_a_group_waits_by_its_first_tasks_and_ends_with_its_last_ones() -> None:
    needs = {"s": [], "g": ["s"], "g.a": [], "g.b": ["g.a"], "g.c": ["g.a"], "e": ["g"]}
    assert edges(needs, "g") == {
        "s": [],
        "g.a": ["s"],
        "g.b": ["g.a"],
        "g.c": ["g.a"],
        "e": ["g.b", "g.c"],
    }


@pytest.mark.parametrize("backwards", [False, True])
def test_dependencies_inside_a_group_count_before_those_around_it(backwards: bool) -> None:
    """The last tasks of `g` are known only after `g.h` and `g.b` have their dependencies."""
    needs = {"e": ["g"], "g": ["s"], "g.h": ["g.b"], "g.h.c": [], "g.b": [], "s": []}
    if backwards:
        needs = dict(reversed(needs.items()))
    assert edges(needs, "g", "g.h") == {"e": ["g.h.c"], "g.h.c": ["g.b"], "g.b": ["s"], "s": []}


def test_a_first_task_can_also_need_something_outside_the_group() -> None:
    needs = {"s": [], "t": [], "g": ["s"], "g.a": ["t"]}
    assert edges(needs, "g")["g.a"] == ["s", "t"]


def test_neighbours_are_compared_group_by_group() -> None:
    found = project_edges({"g.a": ["x"], "g.h.b": ["g.a"], "g.h.c": ["g.h.b"], "x": []})
    assert found == {
        "": {"g": {"x": ("g.a", "x")}},
        "g": {"g.h": {"g.a": ("g.h.b", "g.a")}},
        "g.h": {"g.h.c": {"g.h.b": ("g.h.c", "g.h.b")}},
    }
