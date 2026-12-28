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


def test_a_plan_holds_only_the_settings_that_are_set(tmp_path: Path) -> None:
    def task_of(settings: str) -> dict[str, object]:
        content = ORIGINAL.replace("    retries: 2\n", f"    retries: 2\n{settings}")
        plan = json.loads(plan_of(tmp_path / "a.yaml", content))
        found: dict[str, object] = plan["pipelines"][0]["tasks"][1]
        return found

    before = task_of("")
    after = task_of(
        "    execution_timeout: 90m\n    retry_exponential_backoff: 0\n    depends_on_past: false\n"
    )
    assert after == before | {
        "execution_timeout": "1h30m",
        "retry_exponential_backoff": 0.0,
        "depends_on_past": False,
    }
    # The same duration in another form is no change.
    assert task_of("    retry_delay: 60m\n") == task_of("    retry_delay: PT1H\n")


def test_a_plan_holds_only_the_pipeline_settings_that_are_not_the_default(tmp_path: Path) -> None:
    def plan(settings: str, schedule: str = '"@daily"') -> str:
        content = ORIGINAL.replace('  schedule: "@daily"\n', f"  schedule: {schedule}\n{settings}")
        return plan_of(tmp_path / "a.yaml", content)

    defaults = "  max_active_runs: 16\n  is_paused_upon_creation: true\n  params: {}\n"
    assert plan(defaults) == EXPECTED
    pipeline = json.loads(
        plan(
            "  end_date: 2026-12-31\n"
            "  dagrun_timeout: 90m\n"
            "  params:\n    b: {type: integer, default: null}\n    a: {type: string}\n",
            schedule="null",
        )
    )["pipelines"][0]
    assert list(pipeline)[-4:] == ["end_date", "dagrun_timeout", "params", "tasks"]
    assert pipeline["end_date"] == "2026-12-31"
    assert pipeline["dagrun_timeout"] == "1h30m"
    # The order of the file, which is the order in Airflow's form.
    assert pipeline["params"] == [
        {"name": "b", "default": None, "type": "integer"},
        {"name": "a", "type": "string"},
    ]
    continuous = json.loads(plan("", schedule='"@continuous"'))["pipelines"][0]
    assert continuous["max_active_runs"] == 1
