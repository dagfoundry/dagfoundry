"""Checks on the `needs` entries of a pipeline file."""

import io
from itertools import permutations
from pathlib import Path

import pytest
from rich.console import Console

from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector, render_text
from dagfoundry.parsers.yaml import parse_yaml
from dagfoundry.validation.dependencies import check_dependencies
from dagfoundry.validation.schema import check_pipeline_file

HEADER = """\
version: 1
pipeline: {name: a, schedule: null, start_date: 2026-01-01}
tasks:
"""


def check(folder: Path, tasks: str) -> tuple[Diagnostic, ...]:
    """Check a file whose first task is on line 4. Include what the schema check reports."""
    file = folder / "pipeline.yaml"
    file.write_text(HEADER + tasks, encoding="utf-8")
    collector = DiagnosticCollector()
    parsed = parse_yaml(file, collector)
    assert parsed is not None, collector.diagnostics
    checked = check_pipeline_file(parsed, collector)
    assert checked is not None, collector.diagnostics
    check_dependencies(checked, collector)
    return collector.diagnostics


def task(task_id: str, *needs: str) -> str:
    """Write a task on one line."""
    return f"  {task_id}: {{uses: empty.run@1, needs: [{', '.join(needs)}]}}\n"


def rendered(diagnostics: tuple[Diagnostic, ...], folder: Path) -> str:
    output = io.StringIO()
    render_text(diagnostics, Console(file=output))
    return output.getvalue().replace(f"{folder.as_posix()}/", "")


def test_an_unknown_task_is_located_and_the_closest_name_suggested(tmp_path: Path) -> None:
    (diagnostic,) = check(
        tmp_path,
        "  transform:\n"
        "    uses: empty.run@1\n"
        "    needs:\n"
        "      - load\n"
        "      - extractt\n"
        "  extract: {uses: empty.run@1}\n"
        "  load: {uses: empty.run@1}\n",
    )
    assert (diagnostic.location.line, diagnostic.location.column) == (8, 9)
    assert rendered((diagnostic,), tmp_path) == (
        "DF101  pipeline.yaml:8  tasks.transform.needs[1]\n"
        '       Unknown task "extractt". Did you mean "extract"?\n'
        "1 error in 1 file.\n"
    )


def test_a_task_can_need_a_later_one(tmp_path: Path) -> None:
    assert check(tmp_path, task("load", "extract") + task("extract")) == ()


@pytest.mark.parametrize(
    ("other_tasks", "suggestion"),
    [
        ((), None),
        (("load", "extract"), 'Other tasks in the file: "extract", "load".'),
        (tuple(f"step_{number}" for number in range(11)), None),
    ],
)
def test_a_few_tasks_are_listed_when_none_is_close(
    tmp_path: Path, other_tasks: tuple[str, ...], suggestion: str | None
) -> None:
    tasks = task("report", "xyz") + "".join(task(other) for other in other_tasks)
    (diagnostic,) = check(tmp_path, tasks)
    assert (diagnostic.message, diagnostic.suggestion) == ('Unknown task "xyz".', suggestion)


def test_a_task_is_not_suggested_to_itself(tmp_path: Path) -> None:
    (diagnostic,) = check(tmp_path, task("extract_2", "extract_3") + task("extract_1"))
    assert diagnostic.suggestion == 'Did you mean "extract_1"?'


def test_a_cycle_is_reported_once_with_the_place_of_every_edge(tmp_path: Path) -> None:
    diagnostics = check(
        tmp_path,
        "  extract:\n"
        "    uses: empty.run@1\n"
        "    needs: [load]\n"
        "  transform:\n"
        "    uses: empty.run@1\n"
        "    needs: [extract]\n"
        "  start: {uses: empty.run@1}\n"
        "  load:\n"
        "    uses: empty.run@1\n"
        "    needs:\n"
        "      - start\n"
        "      - transform\n",
    )
    assert rendered(diagnostics, tmp_path) == (
        "DF203  pipeline.yaml:15  tasks.load.needs\n"
        "       Dependency cycle: extract → transform → load → extract\n"
        "       pipeline.yaml:6  extract needs load\n"
        "       pipeline.yaml:9  transform needs extract\n"
        "1 error in 1 file.\n"
    )


def test_a_task_that_needs_itself_is_a_cycle(tmp_path: Path) -> None:
    diagnostics = check(tmp_path, task("extract", "extract"))
    assert rendered(diagnostics, tmp_path) == (
        "DF203  pipeline.yaml:4  tasks.extract.needs\n"
        "       Dependency cycle: extract → extract\n"
        "1 error in 1 file.\n"
    )


def test_separate_cycles_are_reported_separately(tmp_path: Path) -> None:
    tasks = task("a", "b") + task("b", "a") + task("c", "d", "a") + task("d", "c")
    assert [(d.location.line, d.message) for d in check(tmp_path, tasks)] == [
        (5, "Dependency cycle: a → b → a"),
        (7, "Dependency cycle: c → d → c"),
    ]


def test_a_task_listed_twice_is_harmless(tmp_path: Path) -> None:
    assert check(tmp_path, task("load", "extract", "extract") + task("extract")) == ()


def test_a_cycle_through_a_task_listed_twice_is_reported_at_the_first_entry(
    tmp_path: Path,
) -> None:
    (diagnostic,) = check(tmp_path, task("a", "b") + task("b", "a", "a"))
    assert (diagnostic.location.line, diagnostic.location.column) == (5, 34)


def test_the_order_of_the_tasks_does_not_change_what_is_reported(tmp_path: Path) -> None:
    tasks = (task("a", "b", "c"), task("b", "a", "c"), task("c", "a", "b"), task("d", "c", "x"))
    for order in permutations(tasks):
        diagnostics = check(tmp_path, "".join(order))
        # The two problems are listed in the order of their lines.
        assert {(d.path, d.message, d.suggestion) for d in diagnostics} == {
            (("tasks", "b", "needs"), "Dependency cycle: a → b → a", None),
            (
                ("tasks", "d", "needs", 1),
                'Unknown task "x".',
                'Other tasks in the file: "a", "b", "c".',
            ),
        }


def test_a_problem_with_a_task_does_not_make_it_unknown(tmp_path: Path) -> None:
    tasks = "  no_uses: {retries: 1}\n  not_a_task: 7\n  bad.name: {uses: empty.run@1}\n" + task(
        "load", "no_uses", "not_a_task", "bad.name"
    )
    assert {diagnostic.code for diagnostic in check(tmp_path, tasks)} == {"DF007", "DF008"}


def test_a_needs_field_with_a_problem_is_not_checked_again(tmp_path: Path) -> None:
    (diagnostic,) = check(tmp_path, task("a", "b", "unknown", "1") + task("b", "a"))
    assert (diagnostic.code, diagnostic.path) == ("DF008", ("tasks", "a", "needs", 2))


def test_an_unknown_task_does_not_hide_a_cycle(tmp_path: Path) -> None:
    diagnostics = check(tmp_path, task("a", "b", "c") + task("b", "a"))
    assert [(d.code, d.path) for d in diagnostics] == [
        ("DF101", ("tasks", "a", "needs", 1)),
        ("DF203", ("tasks", "b", "needs")),
    ]
