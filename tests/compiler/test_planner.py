"""Checks on the canonical plan."""

import dataclasses
import json
from datetime import date
from pathlib import Path

import pytest

from dagfoundry.compiler.freeze import build_model
from dagfoundry.compiler.planner import render_plan
from dagfoundry.core.diagnostics import DiagnosticCollector
from dagfoundry.core.models import ObjectValue, PipelineSpec, TaskSpec, freeze_mapping
from dagfoundry.parsers.yaml import parse_yaml
from dagfoundry.validation.schema import check_pipeline_file

ORIGINAL = """\
version: 1
pipeline:
  name: orders
  schedule: "@daily"
  start_date: "2026-01-01"
  tags: [b, a]
tasks:
  extract:
    uses: shell.run@1
    with:
      command: "echo é"
  load:
    uses: python.call@1
    with:
      callable: load
      arguments: {b: [1, 1.0, true, null], a: {}, c: []}
    needs: [extract]
    retries: 2
"""

REFORMATTED = """\
# The same pipeline in another layout.
tasks: {
  load: {
    retries: 2, needs: [extract, extract], uses: "python.call@1",
    with: {arguments: {c: [], a: {}, b: [1, 1.0, true, ~]}, callable: 'load'}}}
"""

EXPECTED = """\
{
  "plan_version": 1,
  "pipelines": [
    {
      "dag_id": "orders",
      "schedule": "@daily",
      "start_date": "2026-01-01",
      "timezone": "UTC",
      "catchup": false,
      "owner": null,
      "tags": [
        "a",
        "b"
      ],
      "tasks": [
        {
          "task_id": "extract",
          "operation": "shell.run",
          "operation_version": 1,
          "parameters": {
            "command": "echo \\u00e9"
          },
          "dependencies": [],
          "retries": null
        },
        {
          "task_id": "load",
          "operation": "python.call",
          "operation_version": 1,
          "parameters": {
            "arguments": {
              "a": {},
              "b": [
                1,
                1.0,
                true,
                null
              ],
              "c": []
            },
            "callable": "load"
          },
          "dependencies": [
            "extract"
          ],
          "retries": 2
        }
      ]
    }
  ]
}
"""

SPEC = PipelineSpec(
    dag_id="a",
    schedule=None,
    start_date=date(2026, 1, 1),
    timezone="UTC",
    catchup=False,
    owner=None,
    tags=(),
    tasks=(TaskSpec("t", "shell.run", 1, ObjectValue(()), (), None),),
)


def plan_of(file: Path, content: str) -> str:
    file.write_text(content, encoding="utf-8")
    collector = DiagnosticCollector()
    source = parse_yaml(file, collector)
    assert source is not None, collector.diagnostics
    checked = check_pipeline_file(source, collector)
    assert checked is not None and checked.content is not None, collector.diagnostics
    return render_plan([build_model(checked.content)])


def test_the_plan_has_this_layout(tmp_path: Path) -> None:
    # Any change here breaks comparisons with older plans. Raise PLAN_VERSION with it.
    assert plan_of(tmp_path / "a.yaml", ORIGINAL) == EXPECTED


def test_reformatting_the_yaml_gives_identical_json(tmp_path: Path) -> None:
    reformatted = REFORMATTED.rstrip().removesuffix("}") + (
        ",\n  extract: {with: {command: echo é}, uses: shell.run@1}}\n"
        "pipeline: {tags: [a, b, a], start_date: 2026-01-01, schedule: '@daily', name: orders}\n"
        "version: 1\n"
    )
    assert plan_of(tmp_path / "other name.yaml", reformatted) == EXPECTED


def test_the_order_of_the_pipelines_does_not_matter() -> None:
    other = dataclasses.replace(SPEC, dag_id="b")
    assert render_plan([SPEC, other]) == render_plan([other, SPEC])


@pytest.mark.parametrize(("before", "after"), [(1, 1.0), (1, True), ([], {}), (None, "null")])
def test_values_that_python_might_confuse_give_different_plans(
    before: object, after: object
) -> None:
    def plan(value: object) -> str:
        task = dataclasses.replace(SPEC.tasks[0], parameters=freeze_mapping({"x": value}))
        return render_plan([dataclasses.replace(SPEC, tasks=(task,))])

    assert plan(before) != plan(after)


def test_no_pipelines_give_a_valid_empty_plan() -> None:
    assert json.loads(render_plan([])) == {"plan_version": 1, "pipelines": []}
