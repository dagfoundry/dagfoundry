"""Checks on finding cycles."""

from graphlib import CycleError, TopologicalSorter
from itertools import pairwise
from random import Random

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dagfoundry.core.graph import find_cycles

Graph = dict[str, list[str]]

# Few names, so that cycles are common. One is empty, which is a possible key in a YAML file.
NAMES = st.sampled_from(["", "a", "b", "c", "d", "e", "f"])
GRAPHS = st.dictionaries(NAMES, st.lists(NAMES, max_size=4))


def groups(graph: Graph) -> set[frozenset[str]]:
    """Find the tasks that all depend on each other, by following every edge until nothing new."""
    needs = {task: set(graph[task]) for task in graph}
    for _ in graph:
        for found in needs.values():
            found |= {further for task in found for further in needs.get(task, ())}
    return {
        frozenset(other for other in needs[task] if task in needs.get(other, ()))
        for task in graph
        if task in needs[task]
    }


@pytest.mark.parametrize(
    ("graph", "cycles"),
    [
        ({}, ()),
        ({"extract": [], "load": ["extract"]}, ()),
        ({"load": ["left", "right"], "left": ["start"], "right": ["start"], "start": []}, ()),
        ({"load": ["missing"]}, ()),
        ({"extract": ["extract"]}, (("extract",),)),
        (
            {"transform": ["extract"], "load": ["transform"], "extract": ["load"]},
            (("extract", "transform", "load"),),
        ),
        # A task before the cycle and a task after it are not part of it.
        ({"a": [], "b": ["a", "c"], "c": ["b"], "d": ["c"]}, (("b", "c"),)),
        # Two cycles, and the second needs the first.
        ({"c": ["d", "a"], "d": ["c"], "a": ["b"], "b": ["a"]}, (("a", "b"), ("c", "d"))),
        # Two cycles that share a task are one group.
        ({"a": ["b"], "b": ["a", "c"], "c": ["b"]}, (("a", "b"),)),
        # The shorter of two cycles through the smallest task.
        ({"a": ["b", "c"], "b": ["a"], "c": ["d"], "d": ["a"]}, (("a", "b"),)),
    ],
)
def test_the_cycles_of_a_graph(graph: Graph, cycles: tuple[tuple[str, ...], ...]) -> None:
    assert find_cycles(graph) == cycles


@given(GRAPHS)
def test_a_cycle_is_found_exactly_when_the_graph_cannot_be_sorted(graph: Graph) -> None:
    try:
        TopologicalSorter(graph).prepare()
    except CycleError:
        assert find_cycles(graph)
    else:
        assert find_cycles(graph) == ()


@given(GRAPHS)
def test_each_task_in_a_cycle_needs_the_one_before_it(graph: Graph) -> None:
    for cycle in find_cycles(graph):
        assert len(set(cycle)) == len(cycle)
        for needed, task in pairwise((cycle[-1], *cycle)):
            assert needed in graph[task]


@given(GRAPHS)
def test_each_group_gives_one_cycle_from_its_smallest_task(graph: Graph) -> None:
    cycles = find_cycles(graph)
    expected = groups(graph)
    assert [cycle[0] for cycle in cycles] == sorted(min(group) for group in expected)
    assert all(any(group.issuperset(cycle) for group in expected) for cycle in cycles)


@given(GRAPHS, st.randoms())
def test_the_order_of_the_input_makes_no_difference(graph: Graph, random: Random) -> None:
    shuffled = {
        task: random.sample(graph[task], len(graph[task]))
        for task in random.sample(list(graph), len(graph))
    }
    assert find_cycles(shuffled) == find_cycles(graph)


def test_long_chains_and_long_cycles_are_handled() -> None:
    tasks = [f"task_{number:04}" for number in range(5000)]
    chain = {task: [needed] for needed, task in pairwise(tasks)}
    assert find_cycles(chain) == ()
    assert find_cycles({**chain, tasks[0]: [tasks[-1]]}) == (tuple(tasks),)
