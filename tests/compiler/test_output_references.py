"""Checks on outputs that one built-in operation passes to another."""

import json
from pathlib import Path

import pytest

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.diff import compare_paths
from dagfoundry.compiler.planner import render_plan
from dagfoundry.core.diagnostics import format_path
from dagfoundry.exporters.python import render_python_dag

GOLDEN = Path(__file__).parents[1] / "golden/output_references"
HEADER = """\
version: 1
pipeline: {name: passing, schedule: null, start_date: "2026-01-01"}
tasks:
  extract: {uses: python.call@1, with: {callable: job}}
  empty: {uses: empty.run@1}
  shell: {uses: shell.run@1, with: {command: date}}
  copy: {uses: table.copy@1}
  group: {tasks: {inner: {uses: python.call@1, with: {callable: job}}}}
"""
CATALOG = {
    "protocol": 1,
    "operations": {
        "table.copy@1": {
            "outputs": {
                "$defs": {"Records": {"type": "object", "title": "Records"}},
                "type": "object",
                "properties": {"records": {"$ref": "#/$defs/Records"}},
            },
            "request": {"type": "object", "properties": {}},
        }
    },
}


def write(folder: Path, value: str) -> Path:
    """Write a project where the task "load" has `value` as its argument "x"."""
    folder.mkdir(exist_ok=True)
    (folder / "catalog.json").write_text(json.dumps(CATALOG), encoding="utf-8")
    (folder / "dagfoundry.yaml").write_text(
        "version: 1\ncallables: {job: jobs:job}\ncatalogs: [catalog.json]\n", encoding="utf-8"
    )
    load = f"  load: {{uses: python.call@1, with: {{callable: job, arguments: {{x: {value}}}}}}}\n"
    file = folder / "passing.yaml"
    file.write_text(HEADER + load, encoding="utf-8")
    return file


def compiled(file: Path) -> CompiledPipeline:
    compilation = compile_pipelines([file])
    assert compilation.diagnostics == ()
    return compilation.pipelines[0]


def test_the_plan_is_the_recorded_one() -> None:
    plan = render_plan([compiled(GOLDEN / "pipeline.yaml").model])
    assert plan == (GOLDEN / "plan.json").read_text(encoding="utf-8")


def test_the_exported_file_is_the_recorded_one() -> None:
    pipeline = compiled(GOLDEN / "pipeline.yaml")
    source, _, _ = render_python_dag(pipeline, output_dir=pipeline.file.parent)
    assert source == (GOLDEN / "dag.py.txt").read_text(encoding="utf-8")


@pytest.mark.parametrize(
    ("value", "needs"),
    [
        ("{from: extract}", ("extract",)),
        ("{from: extract, output: rows}", ("extract",)),
        ("[1, {a: [{from: extract}, {from: group.inner}]}]", ("extract", "group.inner")),
        ("{from: copy, output: records}", ("copy",)),
        # These are ordinary data.
        ("{from: extract, to: b}", ()),
        ("{output: rows}", ()),
        ("extract.output", ()),
    ],
)
def test_a_reference_makes_the_task_wait(
    tmp_path: Path, value: str, needs: tuple[str, ...]
) -> None:
    tasks = {task.task_id: task for task in compiled(write(tmp_path, value)).model.tasks}
    assert tasks["load"].dependencies == needs


@pytest.mark.parametrize(
    ("value", "code", "path", "message", "suggestion"),
    [
        (
            "{from: extrct}",
            "DF101",
            ".from",
            'Unknown task "extrct".',
            'Did you mean "extract"?',
        ),
        (
            "[{from: group}]",
            "DF101",
            "[0].from",
            '"group" is a group, and only a task has an output.',
            "Name one of its tasks.",
        ),
        ("{from: load}", "DF203", ".from", "Dependency cycle: load \u2192 load", None),
        (
            "{from: empty}",
            "DF306",
            ".from",
            'Task "empty" has no output, because it uses "empty.run@1".',
            None,
        ),
        (
            "{from: shell, output: a}",
            "DF306",
            ".from",
            'Task "shell" has no output, because it uses "shell.run@1".',
            None,
        ),
        (
            "{from: copy}",
            "DF303",
            "",
            'Task "copy" has named outputs, and the reference names none.',
            'Add "output". Use "records".',
        ),
        (
            "{from: copy, output: rows}",
            "DF303",
            ".output",
            'Task "copy" has no output "rows".',
            'Use "records".',
        ),
        ("{from: 5}", "DF303", ".from", "Expected a task.", None),
        (
            '{from: extract, output: ""}',
            "DF303",
            ".output",
            "Expected the name of an output.",
            None,
        ),
    ],
)
def test_a_wrong_reference_is_reported_once_at_its_place(
    tmp_path: Path, value: str, code: str, path: str, message: str, suggestion: str | None
) -> None:
    (problem,) = compile_pipelines([write(tmp_path, value)]).diagnostics
    assert (problem.code, problem.message) == (code, message)
    assert format_path(problem.path) == f"tasks.load.with.arguments.x{path}"
    if suggestion is not None:
        assert problem.suggestion == suggestion


def test_a_reference_follows_a_renamed_task(tmp_path: Path) -> None:
    before = write(tmp_path / "before", "{from: extract}")
    after = write(tmp_path / "after", "{from: fetch}")
    text = after.read_text(encoding="utf-8").replace("extract:", "fetch:")
    after.write_text(text, encoding="utf-8")
    diff = compare_paths([before], [after]).diff
    assert diff is not None
    assert diff.modified_dags[0].renamed_tasks == {"extract": "fetch"}
