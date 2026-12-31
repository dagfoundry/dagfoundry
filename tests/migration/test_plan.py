"""Checks on `dagfoundry plan` for dag-factory files."""

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from dagfoundry.compiler.diff import (
    PlanDiff,
    render_diff_json,
    render_diff_markdown,
    render_diff_text,
)
from dagfoundry.compiler.risk import ChangeClass
from dagfoundry.migration.plan import compare_dag_factory

FIXTURE = (
    Path(__file__).parents[1] / "corpus/dagfactory/airflow3/example_dag_factory_default_config.yml"
)


def write(folder: Path, files: dict[str, str]) -> Path:
    for name, text in files.items():
        file = folder / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")
    return folder


def compare(tmp_path: Path, base: str | dict[str, str], proposed: str | dict[str, str]) -> PlanDiff:
    sides = [
        write(tmp_path / name, {"d.yml": files} if isinstance(files, str) else files)
        for name, files in (("base", base), ("proposed", proposed))
    ]
    comparison = compare_dag_factory([sides[0]], [sides[1]])
    assert comparison.diff is not None, comparison.diagnostics
    return comparison.diff


def changes(tmp_path: Path, diff: PlanDiff) -> list[tuple[Any, ...]]:
    """Return every change in the only modified DAG, with short places."""
    (dag,) = diff.modified_dags
    found = [("", change) for change in dag.pipeline_changes]
    found += [
        (f"{task.task_id}: ", change) for task in dag.modified_tasks for change in task.changes
    ]
    return [
        (
            task + change.field,
            change.before,
            change.after,
            *(
                [str(place).removeprefix(f"{tmp_path.as_posix()}/") for place in places]
                for places in (change.before_sources, change.after_sources)
            ),
        )
        for task, change in found
    ]


# The rows of the first acceptance scenario in docs/plan.md.


def test_an_edit_of_a_shared_default_shows_every_dag_that_inherits_it(tmp_path: Path) -> None:
    text = FIXTURE.read_text(encoding="utf-8")
    edited = text.replace('"echo transform"', '"echo transform --v2"')
    diff = compare(tmp_path, text, edited)
    assert [dag.dag_id for dag in diff.modified_dags] == [
        "artificial_intelligence",
        "data_science",
        "machine_learning",
    ]
    line = 1 + next(i for i, row in enumerate(edited.splitlines()) if "--v2" in row)
    for dag in diff.modified_dags:
        (task,) = dag.modified_tasks
        (change,) = task.changes
        assert (task.task_id, change.field) == ("transform", "bash_command")
        assert [place.line for place in change.after_sources] == [line]
        assert [(item.task_id, item.caused_by) for item in dag.downstream_review] == [
            ("load", ("transform",))
        ]


def test_an_edit_of_one_override_shows_one_dag(tmp_path: Path) -> None:
    text = FIXTURE.read_text(encoding="utf-8")
    diff = compare(tmp_path, text, text.replace("echo machine_larning", "echo ml"))
    (dag,) = diff.modified_dags
    assert dag.dag_id == "machine_learning"
    assert [task.task_id for task in dag.modified_tasks] == ["load"]
    assert dag.downstream_review == ()


def test_a_new_layout_is_not_a_change(tmp_path: Path) -> None:
    text = FIXTURE.read_text(encoding="utf-8")
    default, *dags = text.split("\n\n")
    moved = "# moved\n\n" + "\n\n".join([*reversed(dags), default])
    assert not compare(tmp_path, text, moved.replace('"', "'")).has_changes


def test_a_removed_dag_shows_where_it_was(tmp_path: Path) -> None:
    diff = compare(
        tmp_path,
        {"a.yml": "a: {}\nb: {}\n"},
        {"a.yml": "a: {}\n", "c.yml": "\nc: {catchup: false}\n"},
    )
    assert (diff.added_dags, diff.removed_dags) == (("c",), ("b",))
    text = render_diff_text(diff)
    assert f"+ DAG c (added)  {(tmp_path / 'proposed/c.yml').as_posix()}:2\n" in text
    assert f"- DAG b (removed)  {(tmp_path / 'base/a.yml').as_posix()}:2\n" in text
    assert json.loads(render_diff_json(diff))["dag_sources"]["b"] == {
        "file": (tmp_path / "base/a.yml").as_posix(),
        "line": 2,
    }


# Where a change comes from


def test_a_change_in_a_defaults_file_names_that_file(tmp_path: Path) -> None:
    dag = "d:\n  tasks:\n    t: {operator: a.B}\n"
    diff = compare(
        tmp_path,
        {"team/d.yml": dag, "defaults.yml": "default_args:\n  retries: 1\n"},
        {"team/d.yml": dag, "defaults.yml": "default_args:\n\n  retries: 3\n"},
    )
    assert changes(tmp_path, diff) == [
        ("default_args.retries", 1, 3, ["base/defaults.yml:2"], ["proposed/defaults.yml:3"])
    ]


def test_without_its_override_a_dag_shows_the_default(tmp_path: Path) -> None:
    default = "default:\n  schedule: '@daily'\n"
    diff = compare(tmp_path, f"{default}d:\n  schedule: '@hourly'\n", f"{default}d: {{}}\n")
    assert changes(tmp_path, diff) == [
        ("schedule", "@hourly", "@daily", ["base/d.yml:4"], ["proposed/d.yml:2"])
    ]


def test_only_the_parts_that_differ_are_named(tmp_path: Path) -> None:
    text = """\
d:
  tasks:
    a: {operator: a.B}
    b: {operator: a.B}
    t:
      operator: a.B
      dependencies:
        - a
      env:
        KEEP: x
        CHANGE: OLD
      pod:
        __type__: k.Pod
        image: OLD
        name: x
"""
    edited = text.replace("OLD", "NEW").replace("        - a\n", "        - b\n        - a\n")
    edited += "      retries: 2\n"
    pod = {"__type__": "k.Pod", "image": "OLD", "name": "x"}
    assert changes(tmp_path, compare(tmp_path, text, edited)) == [
        ("t: dependencies", ["a"], ["a", "b"], ["base/d.yml:7"], ["proposed/d.yml:8"]),
        ("t: env.CHANGE", "OLD", "NEW", ["base/d.yml:11"], ["proposed/d.yml:12"]),
        ("t: pod", pod, pod | {"image": "NEW"}, ["base/d.yml:14"], ["proposed/d.yml:15"]),
        ("t: retries", None, 2, [], ["proposed/d.yml:17"]),
    ]


def test_a_text_report_shows_a_side_without_the_field(tmp_path: Path) -> None:
    text = render_diff_text(compare(tmp_path, "d: {}", "d: {description: x}"))
    file = (tmp_path / "proposed/d.yml").as_posix()
    assert f'pipeline.description: null -> "x"\n      (not set) -> {file}:1\n' in text


# What counts as a change


@pytest.mark.parametrize(
    ("base", "proposed"),
    [
        ("tags: [b, a]", "tags: [a, b, a]"),
        ("start_date: 2024-01-01", "start_date: '2024-01-01'"),
        ("default_args: {start_date: 2024-01-01}", "default_args: {start_date: '2024-01-01'}"),
        ("catchup: no", "catchup: false"),
        ("tasks: {a: {operator: x.Y}}", "tasks: [{task_id: a, operator: x.Y, dependencies: []}]"),
        (
            "tasks: {a: {operator: x.Y}, b: {operator: x.Y}, c: {operator: x.Y, dependencies: [a, b]}}",
            "tasks: {c: {dependencies: [b, a], operator: x.Y}, b: {operator: x.Y}, a: {operator: x.Y}}",
        ),
        ("params: {a: .nan}", "params: {a: .NaN}"),
        ("params: {a: !!set {x, y}}", "params:\n    a: !!set\n      y:\n      x:"),
    ],
)
def test_two_spellings_of_the_same_dag_are_equal(tmp_path: Path, base: str, proposed: str) -> None:
    assert not compare(tmp_path, f"d:\n  {base}\n", f"d:\n  {proposed}\n").has_changes


@pytest.mark.parametrize(
    ("before", "after"),
    [
        ("1", "true"),
        ("1", "1.0"),
        ("2024-01-01", "'2024-01-01'"),
        ("[a, b]", "[b, a]"),
        ("$A", "'${A}'"),
        ("!!python/name:a.b ''", "!!python/name:a.c ''"),
        ("!!set {x}", "!!set {y}"),
        ("{__type__: a.B, x: 1}", "{x: 1}"),
    ],
)
def test_values_that_look_alike_are_a_change(tmp_path: Path, before: str, after: str) -> None:
    diff = compare(tmp_path, f"d: {{params: {{a: {before}}}}}", f"d: {{params: {{a: {after}}}}}")
    (change,) = changes(tmp_path, diff)
    assert change[0] == "params.a"
    json.loads(render_diff_json(diff))


# Tasks to review


@pytest.mark.parametrize(
    ("tasks", "groups", "downstream"),
    [
        # Through a group that the task is in, and one around it.
        (
            "a: {operator: x.Y, task_group_name: g}, b: {operator: x.Y}",
            "g: {dependencies: [t]}",
            "a",
        ),
        (
            "a: {operator: x.Y, task_group_name: h}, b: {operator: x.Y}",
            "g: {dependencies: [t]}, h: {parent_group_name: g}",
            "a",
        ),
        # A task that needs the group of the changed task.
        ("a: {operator: x.Y, dependencies: [own]}, b: {operator: x.Y}", "own: {}", "a"),
        # Outputs that a task reads.
        ("a: {decorator: x.y, value: +t}, b: {decorator: x.y, value: t}", "", "a"),
        ("""a: {decorator: x.y, value: '+t["key"]'}""", "", "a"),
        ("a: {decorator: x.y, partial: {p: 1}, expand: {x: +t}}", "", "a"),
        ("a: {operator: x.Y, expand: {x: t.output}}, b: {operator: x.Y, x: +t}", "", "a"),
        ("a: {operator: x.Y, expand: {x: XcomArg(t)}}", "", "a"),
        # The task is own.t in Airflow, and an operator has to name it like that.
        (
            "a: {operator: x.Y, expand: {x: own.t.output}}, b: {operator: x.Y, expand: {x: t}}",
            "own: {}",
            "a",
        ),
        (
            "a: {operator: x.Y, expand: {x: XcomArg(t)}}",
            "own: {prefix_group_id: false}",
            "a",
        ),
    ],
)
def test_downstream_tasks_are_found_through_groups_and_outputs(
    tmp_path: Path, tasks: str, groups: str, downstream: str
) -> None:
    text = f"""\
d:
  task_groups: {{{groups}}}
  tasks: {{t: {{operator: x.Y, command: OLD, task_group_name: own}}, {tasks}}}
"""
    if "own: " not in groups:
        text = text.replace(", task_group_name: own", "")
    (dag,) = compare(tmp_path, text, text.replace("OLD", "NEW")).modified_dags
    assert [item.task_id for item in dag.downstream_review] == [downstream]


def test_groups_in_a_circle_do_not_stop_the_report(tmp_path: Path) -> None:
    text = """\
d:
  task_groups: {g: {parent_group_name: h}, h: {parent_group_name: g}}
  tasks: {t: {operator: x.OLD, task_group_name: g}}
"""
    assert compare(tmp_path, text, text.replace("OLD", "NEW")).has_changes


# The class of a change


@pytest.mark.parametrize(
    ("base", "proposed", "expected"),
    [
        (
            "d: {tasks: {t: {operator: x.A}}}",
            "d: {tasks: {t: {operator: x.B}}}",
            "changed-operator",
        ),
        ("d: {schedule: '@daily'}", "d: {schedule: '@hourly'}", "changed-schedule"),
        ("d: {timetable: {callable: x.A}}", "d: {timetable: {callable: x.B}}", "changed-schedule"),
        ("d: {}", "d: {catchup: true}", "catchup-enabled"),
        ("d: {catchup: true}", "d: {}", "other"),
        ("d: {dagrun_timeout: 60}", "d: {}", "removed-timeout"),
        ("d: {dagrun_timeout: 60}", "d: {dagrun_timeout: 90}", "other"),
        # A date, a time and text are three ways to write a start date.
        ("d: {start_date: 2025-01-02}", "d: {start_date: '2025-01-01'}", "earlier-start-date"),
        (
            "d: {default_args: {start_date: 2025-01-02}}",
            "d: {default_args: {start_date: 2025-01-01 12:00:00}}",
            "earlier-start-date",
        ),
        ("d: {start_date: 2025-01-01}", "d: {start_date: 2025-01-02}", "other"),
        ("d: {start_date: 2 days}", "d: {start_date: 3 days}", "other"),
        # Defaults
        ("d: {default_args: {retries: 2}}", "d: {default_args: {retries: 1}}", "fewer-retries"),
        ("d: {default_args: {retries: 2}}", "d: {}", "fewer-retries"),
        ("d: {default_args: {execution_timeout: 9}}", "d: {}", "removed-timeout"),
        (
            "d: {task_groups: {g: {default_args: {retries: 2}}}}",
            "d: {task_groups: {g: {}}}",
            "fewer-retries",
        ),
        # A task that loses its own value gets the default, and the other way round.
        (
            "d: {default_args: {retries: 3}, tasks: {t: {operator: x.A, retries: 1}}}",
            "d: {default_args: {retries: 3}, tasks: {t: {operator: x.A}}}",
            "other",
        ),
        (
            "d: {default_args: {retries: 3}, tasks: {t: {operator: x.A}}}",
            "d: {default_args: {retries: 3}, tasks: {t: {operator: x.A, retries: 0}}}",
            "fewer-retries",
        ),
        (
            (
                "d: {default_args: {execution_timeout: 9}, tasks: {t: {operator: x.A, "
                "execution_timeout: 5}}}"
            ),
            "d: {default_args: {execution_timeout: 9}, tasks: {t: {operator: x.A}}}",
            "other",
        ),
        # The ID of a task in Airflow starts with its groups.
        (
            "d: {task_groups: {g: {}}, tasks: {t: {operator: x.A}}}",
            "d: {task_groups: {g: {}}, tasks: {t: {operator: x.A, task_group_name: g}}}",
            "renamed-task",
        ),
        (
            "d: {task_groups: {g: {}}, tasks: {t: {operator: x.A, task_group_name: g}}}",
            (
                "d: {task_groups: {g: {prefix_group_id: false}}, "
                "tasks: {t: {operator: x.A, task_group_name: g}}}"
            ),
            "renamed-task",
        ),
        ("d: {task_groups: {g: {}}}", "d: {task_groups: {g: {tooltip: x}}}", "other"),
        ("d: {tasks: {t: {operator: x.A}}}", "d: {tasks: {u: {operator: x.A}}}", "renamed-task"),
        ("d: {catchup: true}", "e: {catchup: true}", "renamed-dag"),
    ],
)
def test_the_class_of_a_change(tmp_path: Path, base: str, proposed: str, expected: str) -> None:
    diff = compare(tmp_path, base, proposed)
    assert diff.class_counts == {ChangeClass(expected): 1}


# The command


def plan(folder: Path, *arguments: str) -> subprocess.CompletedProcess[bytes]:
    command = [sys.executable, "-m", "dagfoundry.cli", "plan", *arguments]
    return subprocess.run(command, cwd=folder, check=False, capture_output=True)


def test_the_command_reads_dag_factory_files(tmp_path: Path) -> None:
    write(tmp_path, {"base/d.yml": "d: {tasks: {t: {decorator: x.y}}, catchup: no}"})
    write(tmp_path, {"dags/d.yml": "d: {tasks: {t: {decorator: x.y}}, catchup: yes}"})
    arguments = ["--base", "base", "dags", "--from", "dag-factory", "--format", "json"]
    result = plan(tmp_path, *arguments)
    assert result.returncode == 0
    assert json.loads(result.stdout)["summary"]["modified_dags"] == 1
    # A warning is about the files and not about the change, so it stays out of the report.
    assert b"The proposed files have 1 warning." in result.stderr


def test_an_error_in_either_revision_stops_the_command(tmp_path: Path) -> None:
    write(tmp_path, {"good/d.yml": "d: {}", "bad/d.yml": "d: {tasks: {t: {}}}"})
    for base, proposed in (("good", "bad"), ("bad", "good")):
        result = plan(tmp_path, "--base", base, proposed, "--from", "dag-factory")
        assert result.returncode == 1
        assert b"DF007" in result.stdout


def test_each_revision_has_its_own_defaults_folder(tmp_path: Path) -> None:
    for side, retries in (("base", 1), ("proposed", 2)):
        write(
            tmp_path / side,
            {"defaults.yml": f"default_args: {{retries: {retries}}}", "dags/d.yml": "d: {}"},
        )
    paths = ["--from", "dag-factory", "--base", "base/dags", "proposed/dags"]
    assert plan(tmp_path, *paths).stdout.startswith(b"No changes")
    folders = ["--base-defaults-folder", "base", "--defaults-folder", "proposed"]
    assert b"default_args.retries: 1 -> 2" in plan(tmp_path, *paths, *folders).stdout
    assert plan(tmp_path, *paths, *folders[:2]).returncode == 2
    assert plan(tmp_path, *paths[2:], *folders).returncode == 2


def test_sensitive_values_are_hidden(tmp_path: Path) -> None:
    text = """a:
  start_date: 2026-01-01
  params: {api_token: MARK}
  default_args: {conn: {password: MARK, user: ann}}
  tasks:
    password_reset:
      operator: acme.Send
      retries: COUNT
      region: MARK
      env_vars: [{name: DB_PASSWORD, value: MARK}]
"""
    project = "version: 1\nsensitive_names: [region]\n"
    base, proposed = (
        {
            "d.yml": text.replace("MARK", mark).replace("COUNT", count),
            "dagfoundry.yaml": project,
        }
        for mark, count in (("hunter2a", "3"), ("hunter2b", "4"))
    )
    diff = compare(tmp_path, base, proposed)
    found = {name: (before, after) for name, before, after, *_ in changes(tmp_path, diff)}
    hidden = ("(hidden)", "(hidden, changed)")
    assert found == {
        "params.api_token": hidden,
        "default_args.conn.password": hidden,
        # The name of the task is sensitive, but not the values in it.
        "password_reset: retries": (3, 4),
        "password_reset: region": hidden,
        "password_reset: env_vars": tuple(
            [{"name": "DB_PASSWORD", "value": value}] for value in hidden
        ),
    }
    for render in (render_diff_text, render_diff_json, render_diff_markdown):
        assert "hunter2" not in render(diff)


def test_a_broken_project_file_stops_the_plan(tmp_path: Path) -> None:
    files = {"d.yml": "a:\n  start_date: 2026-01-01\n  tasks: {t: {operator: acme.Send}}\n"}
    base = write(tmp_path / "base", files)
    proposed = write(tmp_path / "new", {**files, "dagfoundry.yaml": "version: 1\nsensitive: []\n"})
    comparison = compare_dag_factory([base], [proposed])
    assert comparison.diff is None and comparison.has_errors
