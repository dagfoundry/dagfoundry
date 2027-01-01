"""Checks on what pipelines need from each other, in validate and in plan."""

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from dagfoundry.cli.app import app
from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.compiler.diff import PlanDiff, compare_paths, render_diff_markdown, render_diff_text
from dagfoundry.compiler.links import LinkKind
from dagfoundry.compiler.planner import render_plan
from dagfoundry.core.diagnostics import Severity
from dagfoundry.exporters.python import export_pipelines

EMPTY = "{uses: empty.run@1}"


def write(folder: Path, dag_id: str, schedule: str = "null", **tasks: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    head = f'{{name: {dag_id}, schedule: {schedule}, start_date: "2026-01-01"}}'
    lines = [f"  {name}: {task}" for name, task in (tasks or {"run": EMPTY}).items()]
    text = "\n".join(("version: 1", f"pipeline: {head}", "tasks:", *lines, ""))
    (folder / f"{dag_id}.yaml").write_text(text, encoding="utf-8")
    return folder


def produce(*assets: str) -> str:
    return f"{{uses: empty.run@1, outlets: [{', '.join(assets)}]}}"


def after(*assets: str) -> str:
    return f"{{assets: [{', '.join(assets)}]}}"


def trigger(dag: str) -> str:
    return f'{{uses: dag.trigger@1, with: {{dag: "{dag}"}}}}'


def wait(values: str, *needs: str) -> str:
    return f"{{uses: dag.wait@1, with: {{{values}}}, needs: [{', '.join(needs)}]}}"


def warnings(*paths: Path) -> list[tuple[str, str, str | None]]:
    found = compile_pipelines(paths).diagnostics
    assert all(item.severity is Severity.WARNING for item in found)
    return [(item.code, item.message, item.suggestion) for item in found]


def compare(base: Path, proposed: Path) -> PlanDiff:
    diff = compare_paths([base], [proposed]).diff
    assert diff is not None
    return diff


# Names that no pipeline has


def test_a_renamed_asset_is_reported_at_its_consumer(tmp_path: Path) -> None:
    write(tmp_path, "orders", load=produce("orders_v2"))
    write(tmp_path, "report", after("orders"))
    assert warnings(tmp_path) == [
        (
            "DF104",
            'No pipeline here produces the asset "orders", so it does not start this one.',
            'Did you mean "orders_v2"?',
        )
    ]


def test_an_inlet_that_nothing_produces_is_reported(tmp_path: Path) -> None:
    write(tmp_path, "report", build="{uses: empty.run@1, inlets: [xyz]}")
    assert warnings(tmp_path) == [("DF104", 'No pipeline here produces the asset "xyz".', None)]


@pytest.mark.parametrize("task", [trigger("ordrs"), wait("dag: ordrs")])
def test_an_unknown_dag_is_reported(tmp_path: Path, task: str) -> None:
    write(write(tmp_path, "orders"), "report", other=task)
    assert warnings(tmp_path) == [
        ("DF101", 'No pipeline here has the DAG ID "ordrs".', 'Did you mean "orders"?')
    ]


def test_a_template_is_no_unknown_dag(tmp_path: Path) -> None:
    write(tmp_path, "report", go=trigger("{{ var.value.dag }}"))
    assert warnings(tmp_path) == []


def test_single_files_say_nothing_about_the_rest(tmp_path: Path) -> None:
    write(tmp_path, "report", after("orders"), go=trigger("other"))
    assert len(warnings(tmp_path)) == 2
    assert warnings(tmp_path / "report.yaml") == []


def test_nothing_is_missing_while_a_file_has_an_error(tmp_path: Path) -> None:
    write(write(tmp_path, "report", after("orders")), "orders", load="{uses: empty.rum@1}")
    assert [item.code for item in compile_pipelines([tmp_path]).diagnostics] == ["DF301"]


# Loops


def test_pipelines_that_start_each_other_are_a_loop(tmp_path: Path) -> None:
    write(tmp_path, "a", after("from_b"), go=trigger("b"))
    write(tmp_path, "b", load=produce("from_b"))
    (loop,) = compile_pipelines([tmp_path]).diagnostics
    assert (loop.code, loop.severity) == ("DF205", Severity.WARNING)
    assert loop.message == "Pipelines start each other: a → b → a"
    assert Path(loop.location.file).name == "a.yaml"
    assert [item.label for item in loop.related] == ['a starts b in the task "go"']


def test_a_pipeline_can_start_itself(tmp_path: Path) -> None:
    write(tmp_path, "a", after("x"), load=produce("x"))
    ((code, message, _),) = warnings(tmp_path)
    assert (code, message) == ("DF205", 'Pipeline "a" starts itself.')


def test_reading_an_asset_back_is_no_loop(tmp_path: Path) -> None:
    write(tmp_path, "a", after("y"), load="{uses: empty.run@1, inlets: [x], outlets: [x]}")
    write(tmp_path, "b", load="{uses: empty.run@1, inlets: [x], outlets: [y]}")
    assert warnings(tmp_path) == []


def test_starting_a_pipeline_and_waiting_for_it_is_no_loop(tmp_path: Path) -> None:
    write(write(tmp_path, "b"), "a", go=trigger("b"), done=wait("dag: b", "go"))
    assert warnings(tmp_path) == []


def test_whole_runs_that_wait_for_each_other_are_a_loop(tmp_path: Path) -> None:
    write(tmp_path, "a", first=wait("dag: b"))
    write(tmp_path, "b", first=wait("dag: a"))
    ((code, message, _),) = warnings(tmp_path)
    assert (code, message) == ("DF205", "Pipelines wait for each other: a → b → a")


def test_a_pipeline_can_wait_for_itself(tmp_path: Path) -> None:
    write(tmp_path, "a", first=wait("dag: a"))
    ((_, message, _),) = warnings(tmp_path)
    assert message == 'Pipeline "a" waits for itself.'
    write(tmp_path, "a", first=wait("dag: a, offset: 1d"))
    assert warnings(tmp_path) == []


def test_waits_for_tasks_are_a_loop_only_if_no_task_can_go_first(tmp_path: Path) -> None:
    write(tmp_path, "a", one=EMPTY, two=wait("dag: b, task: one", "one"))
    write(tmp_path, "b", one=EMPTY, two=wait("dag: a, task: one", "one"))
    assert warnings(tmp_path) == []
    write(tmp_path, "b", one=wait("dag: a, task: two"), two=EMPTY)
    ((code, _, _),) = warnings(tmp_path)
    assert code == "DF205"


# The plan


def test_the_plan_lists_the_consumer_of_a_renamed_asset(tmp_path: Path) -> None:
    base, proposed = tmp_path / "base", tmp_path / "proposed"
    for folder, asset in ((base, "orders"), (proposed, "orders_v2")):
        write(folder, "orders", load=produce(asset))
        write(folder, "report", after("orders"), build=produce("report"))
        write(folder, "summary", after("report"))
        write(folder, "other")
    diff = compare(base, proposed)
    report, summary = diff.downstream_pipelines
    assert (report.dag_id, report.caused_by) == ("report", ("orders",))
    assert [(link.kind, link.name) for link in report.links] == [(LinkKind.SCHEDULE, "orders")]
    assert report.lost_links == {*report.links}
    assert (summary.dag_id, summary.caused_by) == ("summary", ("orders",))
    assert summary.lost_links == frozenset()
    assert render_diff_text(diff).splitlines()[-6:-1] == [
        "Downstream pipelines to review:",
        "  * report (upstream changed: orders)",
        "      runs after asset orders of orders  [link lost]",
        "  * summary (upstream changed: orders)",
        "      runs after asset report of report",
    ]
    markdown = render_diff_markdown(diff)
    assert "| Downstream pipelines to review | 2 |" in markdown
    assert "  - runs after asset `orders` of `orders`  **[link lost]**" in markdown


def test_every_kind_of_link_is_followed(tmp_path: Path) -> None:
    for name, command in (("base", "one"), ("proposed", "two")):
        folder = tmp_path / name
        load = f"{{uses: shell.run@1, with: {{command: {command}}}, outlets: [x]}}"
        write(folder, "orders", load=load, go=trigger("started"))
        write(folder, "started")
        write(folder, "reads", build="{uses: empty.run@1, inlets: [x]}")
        write(folder, "waits", run=wait("dag: orders"), task=wait("dag: orders, task: load"))
    text = render_diff_text(compare(tmp_path / "base", tmp_path / "proposed"))
    assert [line.strip() for line in text.splitlines() if line.startswith("      ")][-4:] == [
        "reads asset x of orders",
        "is started by task go of orders",
        "waits for orders",
        "waits for task load of orders",
    ]


def test_a_removed_pipeline_has_downstream_ones_in_saved_plans_too(tmp_path: Path) -> None:
    base = write(write(tmp_path / "base", "orders"), "report", first=wait("dag: orders"))
    proposed = write(tmp_path / "proposed", "report", first=wait("dag: orders"))
    saved = []
    for folder in (base, proposed):
        models = [pipeline.model for pipeline in compile_pipelines([folder]).pipelines]
        saved.append(tmp_path / f"{folder.name}.json")
        saved[-1].write_text(render_plan(models), encoding="utf-8")
    diff = compare(*saved)
    assert diff.downstream_pipelines == compare(base, proposed).downstream_pipelines
    assert json.loads(json.dumps(diff.to_dict()))["downstream_pipelines"] == [
        {
            "dag_id": "report",
            "caused_by": ["orders"],
            "links": [{"upstream": "orders", "kind": "wait", "name": None, "is_lost": True}],
        }
    ]


def test_a_changed_pipeline_is_not_downstream(tmp_path: Path) -> None:
    for name in ("one", "two"):
        write(tmp_path / name, "orders", load=produce(name))
        write(tmp_path / name, "report", after(name))
    assert compare(tmp_path / "one", tmp_path / "two").downstream_pipelines == ()


# The commands


def test_warnings_do_not_stop_a_command(tmp_path: Path) -> None:
    folder = write(tmp_path / "pipelines", "report", after("orders"))
    assert not export_pipelines([folder]).has_errors
    run = CliRunner().invoke
    assert run(app, ["validate", str(folder)]).exit_code == 0
    output = str(tmp_path / "dist")
    for arguments in (["plan", "--base", str(folder)], ["export", "--output", output]):
        result = run(app, [*arguments, str(folder)])
        assert result.exit_code == 0
        assert "1 warning. Run dagfoundry validate" in result.stderr
    assert (tmp_path / "dist/report.py").is_file()
