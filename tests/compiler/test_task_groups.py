"""Checks on task groups: their IDs, dependencies, defaults and places in the plan."""

import json
from pathlib import Path

import pytest

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.diff import compare_paths, render_diff_markdown, render_diff_text
from dagfoundry.compiler.planner import render_plan
from dagfoundry.core.diagnostics import Diagnostic, format_path
from dagfoundry.core.models import FieldKey, OutputRef
from dagfoundry.exporters.python import render_python_dag

GOLDEN = Path(__file__).parents[1] / "golden/task_groups"
HEADER = """\
version: 1
pipeline: {name: orders, schedule: null, start_date: "2026-01-01"}
tasks:
"""
LOAD = """\
  start: {uses: empty.run@1}
  load:
    needs: [start]
    defaults: {retries: 3}
    tasks:
      orders: {uses: empty.run@1}
      items: {uses: empty.run@1, needs: [orders]}
  publish: {uses: empty.run@1, needs: [load]}
"""


def write(folder: Path, tasks: str) -> Path:
    folder.mkdir(exist_ok=True)
    file = folder / "orders.yaml"
    file.write_text(HEADER + tasks, encoding="utf-8")
    return file


def compiled(file: Path) -> CompiledPipeline:
    compilation = compile_pipelines([file])
    assert compilation.diagnostics == ()
    return compilation.pipelines[0]


def problems(folder: Path, tasks: str) -> tuple[Diagnostic, ...]:
    return compile_pipelines([write(folder, tasks)]).diagnostics


def needs(pipeline: CompiledPipeline) -> dict[str, tuple[str, ...]]:
    return {task.task_id: task.dependencies for task in pipeline.model.tasks}


# The golden files


def test_the_plan_is_the_recorded_one() -> None:
    plan = render_plan([compiled(GOLDEN / "pipeline.yaml").model])
    assert plan == (GOLDEN / "plan.json").read_text(encoding="utf-8")


def test_the_exported_file_is_the_recorded_one() -> None:
    pipeline = compiled(GOLDEN / "pipeline.yaml")
    source, _, _ = render_python_dag(pipeline, output_dir=pipeline.file.parent)
    assert source == (GOLDEN / "dag.py.txt").read_text(encoding="utf-8")


# Names and dependencies


def test_what_needs_a_group_waits_for_its_last_tasks(tmp_path: Path) -> None:
    assert needs(compiled(write(tmp_path, LOAD))) == {
        "load.items": ("load.orders",),
        "load.orders": ("start",),
        "publish": ("load.items",),
        "start": (),
    }


def test_a_task_can_have_the_name_of_one_outside_its_group(tmp_path: Path) -> None:
    file = write(
        tmp_path,
        "  start: {uses: empty.run@1}\n"
        "  load: {tasks: {start: {uses: empty.run@1, needs: [start]}}}\n",
    )
    assert needs(compiled(file)) == {"load.start": ("start",), "start": ()}


def test_a_reference_to_an_output_finds_its_task_from_inside_a_group(tmp_path: Path) -> None:
    catalog = {
        "protocol": 1,
        "operations": {
            name: {
                "outputs": outputs,
                "request": {
                    "$defs": {
                        "Empty": {"type": "object", "properties": {}},
                        "Inputs": {"type": "object", **inputs},
                    },
                    "type": "object",
                    "properties": {
                        "arguments": {"$ref": "#/$defs/Empty"},
                        "bindings": {"$ref": "#/$defs/Empty"},
                        "inputs": {"$ref": "#/$defs/Inputs"},
                    },
                },
            }
            for name, outputs, inputs in (
                ("x.make@1", PORTS, {"properties": {}}),
                ("x.use@1", PORTS, {key: PORTS[key] for key in ("properties", "required")}),
            )
        },
    }
    (tmp_path / "catalog.json").write_text(json.dumps(catalog), encoding="utf-8")
    (tmp_path / "dagfoundry.yaml").write_text(
        "version: 1\ncatalogs: [catalog.json]\n", encoding="utf-8"
    )
    tasks = (
        "  load:\n    tasks:\n"
        "      make: {uses: x.make@1}\n"
        "      use: {uses: x.use@1, with: {rows: {from: make, output: rows}}}\n"
        "  after: {uses: empty.run@1, needs: [load]}\n"
    )
    pipeline = compiled(write(tmp_path, tasks))
    assert needs(pipeline) == {
        "after": ("load.use",),
        "load.make": (),
        "load.use": ("load.make",),
    }
    assert pipeline.model_parameter("load.use", "rows") == OutputRef("load.make", "rows")

    (problem,) = problems(tmp_path, tasks.replace("from: make", "from: other.make") + OTHER)
    assert (problem.code, problem.message) == ("DF101", 'Unknown task "other.make".')
    (problem,) = problems(tmp_path, tasks.replace("from: make", "from: other") + OTHER)
    assert problem.message == '"other" is a group, and only a task has an output.'
    assert format_path(problem.path) == "tasks.load.tasks.use.with.rows.from"


PORTS = {
    "$defs": {"Rows": {"type": "object", "title": "Rows"}},
    "type": "object",
    "properties": {"rows": {"$ref": "#/$defs/Rows"}},
    "required": ["rows"],
    "additionalProperties": False,
}
OTHER = "  other: {tasks: {t: {uses: empty.run@1}}}\n"


# Defaults


def test_a_closer_group_wins_over_the_ones_around_it(tmp_path: Path) -> None:
    (tmp_path / "dagfoundry.yaml").write_text(
        "version: 1\ndefaults: {retries: 1, queue: q}\n", encoding="utf-8"
    )
    pipeline = compiled(
        write(
            tmp_path,
            "  a:\n"
            "    defaults: {retries: 3, pool: outer}\n"
            "    tasks:\n"
            "      b:\n"
            "        defaults: {pool: null}\n"
            "        tasks:\n"
            "          c: {uses: empty.run@1}\n"
            "          d: {uses: empty.run@1, pool: own}\n"
            "      e: {uses: empty.run@1}\n"
            "  f: {uses: empty.run@1}\n",
        )
    )
    assert {task.task_id: task.settings for task in pipeline.model.tasks} == {
        "a.b.c": {"retries": 3, "queue": "q"},
        "a.b.d": {"retries": 3, "queue": "q", "pool": "own"},
        "a.e": {"retries": 3, "queue": "q", "pool": "outer"},
        "f": {"retries": 1, "queue": "q"},
    }
    places = {
        (task_id, name): pipeline.source_map[FieldKey("orders", task_id, (name,))].line
        for task_id, name in (("a.b.c", "retries"), ("a.b.c", "pool"), ("a.b.d", "pool"))
    }
    assert places == {("a.b.c", "retries"): 5, ("a.b.c", "pool"): 8, ("a.b.d", "pool"): 11}


# Mistakes


def test_a_cycle_through_a_group_names_the_place_of_each_edge(tmp_path: Path) -> None:
    tasks = LOAD.replace("start: {uses: empty.run@1}", "start: {uses: empty.run@1, needs: [end]}")
    (problem,) = problems(tmp_path, tasks + "  end: {uses: empty.run@1, needs: [publish]}\n")
    assert problem.code == "DF203"
    assert problem.message == (
        "Dependency cycle: end → start → load.orders → load.items → publish → end"
    )
    places = [(place.location.line, place.label) for place in problem.related]
    assert (problem.location.line, sorted(places)) == (
        11,
        [
            (4, "start needs end"),
            # The group makes its first task wait.
            (6, "load.orders needs start"),
            (10, "load.items needs load.orders"),
            (12, "end needs publish"),
        ],
    )


def test_a_task_between_two_tasks_of_a_group_is_a_cycle_too(tmp_path: Path) -> None:
    (problem,) = problems(
        tmp_path,
        "  load:\n"
        "    tasks:\n"
        "      a: {uses: empty.run@1}\n"
        "      b: {uses: empty.run@1, needs: [middle]}\n"
        "  middle: {uses: empty.run@1, needs: [load.a]}\n",
    )
    assert problem.message == "Dependency cycle: load → middle → load"
    assert problem.location.line == 8
    assert [(place.location.line, place.label) for place in problem.related] == [
        (7, "load.b needs middle")
    ]
    assert problem.suggestion is not None and "Airflow 3.5" in problem.suggestion


@pytest.mark.parametrize(
    ("tasks", "expected"),
    [
        (
            "  g: {tasks: {a: {uses: empty.run@1, needs: [g]}}}\n",
            [("DF203", 'Task "g.a" needs the group that it is in, "g".')],
        ),
        (
            "  g: {tasks: {h: {needs: [g], tasks: {a: {uses: empty.run@1}}}}}\n",
            [("DF203", 'Group "g.h" needs a group that it is in, "g".')],
        ),
        (
            "  g: {needs: [g.a], tasks: {a: {uses: empty.run@1}}}\n",
            [("DF203", 'Group "g" needs "g.a", which is in it.')],
        ),
        (
            "  g: {needs: [g], tasks: {a: {uses: empty.run@1}}}\n",
            [("DF203", 'Group "g" needs itself.')],
        ),
        ("  g: {tasks: {}}\n", [("DF008", "A group needs at least one task.")]),
        ("  g: {tasks: null}\n", [("DF008", "Expected a mapping, found null.")]),
        (
            "  g: {tasks: {a: {uses: empty.run@1}}, retries: 3}\n",
            [("DF006", 'Unknown field "retries".')],
        ),
        # One mistake, although an entry without "tasks" is a task, which needs "uses".
        ("  g: {taks: {a: {uses: empty.run@1}}}\n", [("DF006", 'Unknown field "taks".')]),
        (
            "  g: {tasks: {a: {uses: empty.run@1, retires: 1}}}\n",
            [("DF006", 'Unknown field "retires".')],
        ),
        (
            f"  {'g' * 201}: {{tasks: {{a: {{uses: empty.run@1}}}}}}\n",
            [("DF008", "The name of the group is longer than 200 characters.")],
        ),
        (
            f"  {'g' * 200}: {{tasks: {{{'a' * 50}: {{uses: empty.run@1}}}}}}\n",
            [("DF008", f'The ID "{"g" * 200}.{"a" * 50}" is longer than 250 characters.')],
        ),
    ],
)
def test_a_mistake_in_a_group(tmp_path: Path, tasks: str, expected: list[tuple[str, str]]) -> None:
    assert [(item.code, item.message) for item in problems(tmp_path, tasks)] == expected


def test_the_longest_id_is_allowed(tmp_path: Path) -> None:
    file = write(tmp_path, f"  {'g' * 200}: {{tasks: {{{'a' * 49}: {{uses: empty.run@1}}}}}}\n")
    assert len(compiled(file).model.tasks[0].task_id) == 250


def test_an_unknown_name_gets_the_shortest_correct_one_as_suggestion(tmp_path: Path) -> None:
    inside, outside = problems(
        tmp_path,
        LOAD.replace("[orders]", "[ordrs]").replace("needs: [load]", "needs: [load.item]"),
    )
    assert (inside.message, inside.suggestion) == (
        'Unknown task "ordrs".',
        'Did you mean "orders"?',
    )
    assert format_path(inside.path) == "tasks.load.tasks.items.needs[0]"
    assert outside.suggestion == 'Did you mean "load.items"?'


def test_the_parameters_of_a_task_in_a_group_are_checked(tmp_path: Path) -> None:
    (problem,) = problems(
        tmp_path, "  g:\n    tasks:\n      a: {uses: shell.run@1, with: {comand: ls}}\n"
    )
    assert (problem.location.line, format_path(problem.path)) == (6, "tasks.g.tasks.a.with.comand")


def test_airflow_operator_cannot_set_the_group_itself(tmp_path: Path) -> None:
    (problem,) = problems(
        tmp_path,
        "  a: {uses: airflow.operator@1, with: {class: x.Y, arguments: {task_group: g}}}\n",
    )
    assert problem.code == "DF304"
    assert problem.suggestion == 'Put the task in a group under "tasks".'


# The plan


def test_the_report_puts_the_changes_of_a_group_together(tmp_path: Path) -> None:
    base = write(tmp_path / "base", LOAD)
    proposed = write(
        tmp_path / "new",
        LOAD.replace("retries: 3", "retries: 2")
        .replace("needs: [start]", "needs: [start, extra]")
        .replace("  publish:", "  extra: {uses: empty.run@1}\n  publish:"),
    )
    diff = compare_paths([base], [proposed]).diff
    assert diff is not None
    text = render_diff_text(diff).replace(f"{tmp_path.as_posix()}/", "")
    assert text.splitlines()[:13] == [
        "~ DAG orders (modified)",
        "    + task extra  new/orders.yaml:11",
        "    group load",
        "      ~ task load.items",
        "          retries: 3 -> 2  [fewer-retries]",
        "            base/orders.yaml:7 -> new/orders.yaml:7",
        "      ~ task load.orders",
        '          dependencies: ["start"] -> ["extra", "start"]',
        # The group has the entry, and not the task.
        "            base/orders.yaml:6 -> new/orders.yaml:6",
        "          retries: 3 -> 2  [fewer-retries]",
        "            base/orders.yaml:7 -> new/orders.yaml:7",
        "    downstream tasks to review:",
        "      * publish (upstream changed: extra, load.items, load.orders)",
    ]
    markdown = render_diff_markdown(diff).splitlines()
    assert "- Group `load`" in markdown
    assert "  - Modified task `load.items` (`retries`)" in markdown
    assert "    - `retries`: `3` → `2`  **[fewer-retries]**" in markdown
    dag = diff.to_dict()["modified_dags"][0]
    assert dag["task_groups"] == {"load.items": "load", "load.orders": "load"}


def test_a_task_that_moves_into_a_group_is_renamed(tmp_path: Path) -> None:
    base = write(tmp_path / "base", "  a: {uses: empty.run@1}\n  b: {uses: empty.run@1}\n")
    new = "  g: {tasks: {a: {uses: empty.run@1}}}\n  b: {uses: empty.run@1}\n"
    diff = compare_paths([base], [write(tmp_path / "new", new)]).diff
    assert diff is not None
    assert diff.modified_dags[0].renamed_tasks == {"a": "g.a"}


# The export


def test_the_variable_of_a_group_is_not_taken_by_a_task(tmp_path: Path) -> None:
    pipeline = compiled(
        write(
            tmp_path,
            "  a_b: {uses: empty.run@1}\n"
            "  a: {tasks: {b: {tasks: {c: {uses: empty.run@1}}}, TaskGroup: {uses: empty.run@1}}}\n"
            "  TaskGroup: {uses: empty.run@1}\n",
        )
    )
    source, _, _ = render_python_dag(pipeline)
    assert "    a_b = TaskGroup(group_id='b', parent_group=a)\n" in source
    assert "    a_b_2 = EmptyOperator(\n        task_id='a_b',\n" in source
    assert "    TaskGroup_2 = EmptyOperator(\n        task_id='TaskGroup',\n" in source
