"""A plan of files with sensitive values shows that they changed, and never the values."""

import json
from pathlib import Path
from typing import Any

import pytest

from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.compiler.diff import (
    PlanDiff,
    compare_paths,
    render_diff_json,
    render_diff_markdown,
    render_diff_text,
)
from dagfoundry.compiler.planner import render_plan

# Every sensitive value of the fixture has this in it.
MARK = "hunter2"
CATALOG = {
    "protocol": 1,
    "operations": {
        "acme.login@1": {
            "outputs": {"type": "object", "properties": {}},
            "request": {
                "type": "object",
                "properties": {
                    "arguments": {
                        "type": "object",
                        "properties": {
                            "user": {"type": "string"},
                            "pin": {"type": "string", "format": "password", "writeOnly": True},
                            "mode_pin": {"enum": ["a", "b"], "writeOnly": True},
                        },
                        "additionalProperties": False,
                    }
                },
            },
        }
    },
}


def write(folder: Path, secret: str, *, names: str = "[customer_ref, query]") -> Path:
    folder.mkdir()
    (folder / "catalog.json").write_text(json.dumps(CATALOG), encoding="utf-8")
    (folder / f"{secret}.sql").write_text(f"SELECT '{secret}'", encoding="utf-8")
    (folder / "dagfoundry.yaml").write_text(
        f"""version: 1
catalogs: [catalog.json]
sensitive_names: {names}
container_runtime:
  image: acme:1
  registry_password: {secret}
  options: {{auth_token: {secret}}}
  environment_vars: {{MODE: {secret}}}
""",
        encoding="utf-8",
    )
    (folder / "a.yaml").write_text(
        f"""version: 1
pipeline:
  name: a
  schedule: null
  start_date: "2026-01-01"
  params:
    api_token: {{type: string, default: {secret}, enum: [{secret}]}}
tasks:
  login:
    uses: acme.login@1
    with: {{user: ann, pin: {secret}}}
  read:
    uses: sql.execute@1
    with: {{connection: warehouse, query: {secret}.sql}}
  send:
    uses: airflow.operator@1
    with:
      class: acme.Send
      arguments:
        url: https://example.com
        customer_ref: {secret}
        headers: {{X-Api-Key: {secret}}}
        env_vars: [{{name: DB_PASSWORD, value: {secret}}}]
""",
        encoding="utf-8",
    )
    return folder


def compare(base: Path, proposed: Path) -> PlanDiff:
    comparison = compare_paths([base], [proposed])
    assert comparison.diff is not None, comparison.diagnostics
    return comparison.diff


def assert_hidden(diff: PlanDiff) -> None:
    for render in (render_diff_text, render_diff_json, render_diff_markdown):
        report = render(diff)
        assert MARK not in report
        assert "(hidden, changed)" in report


def parameters(diff: PlanDiff, task_id: str) -> tuple[Any, Any]:
    (dag,) = diff.modified_dags
    (task,) = (task for task in dag.modified_tasks if task.task_id == task_id)
    (change,) = (change for change in task.changes if change.field == "parameters")
    return change.before, change.after


def test_no_report_holds_a_sensitive_value(tmp_path: Path) -> None:
    base, proposed = write(tmp_path / "base", f"{MARK}a"), write(tmp_path / "new", f"{MARK}b")
    diff = compare(base, proposed)
    assert_hidden(diff)

    # What is not sensitive is still there.
    assert parameters(diff, "login") == (
        {"user": "ann", "pin": "(hidden)"},
        {"user": "ann", "pin": "(hidden, changed)"},
    )
    changed = "(hidden, changed)"
    assert parameters(diff, "send")[1]["arguments"] == {
        "url": "https://example.com",
        "customer_ref": changed,
        "headers": {"X-Api-Key": changed},
        "env_vars": [{"name": "DB_PASSWORD", "value": changed}],
    }
    shown = {change.field: change.after for change in diff.modified_dags[0].pipeline_changes}
    assert shown == {
        "params.api_token": {"type": "string", "default": changed, "enum": changed},
        "container_runtime.registry_password": changed,
        "container_runtime.options": {"auth_token": changed},
        "container_runtime.environment_vars.MODE": changed,
    }


def test_the_report_still_names_the_line_of_a_hidden_value(tmp_path: Path) -> None:
    diff = compare(write(tmp_path / "base", f"{MARK}a"), write(tmp_path / "new", f"{MARK}b"))
    tasks = {task.task_id: task for task in diff.modified_dags[0].modified_tasks}
    lines = {
        (task_id, change.field): [place.line for place in change.after_sources]
        for task_id, task in tasks.items()
        for change in task.changes
    }
    assert lines["login", "parameters"] == [11]
    # The file has a sensitive name here, so the report names the parameter and not the file.
    assert lines["read", "query_file"] == [14]


@pytest.mark.parametrize("sides", [("json", "yaml"), ("yaml", "json"), ("json", "json")])
def test_a_saved_plan_is_hidden_too(tmp_path: Path, sides: tuple[str, str]) -> None:
    paths = []
    for side, letter in zip(sides, "ab", strict=True):
        folder = write(tmp_path / letter, f"{MARK}{letter}")
        if side == "json":
            # Its rules come from the project file closest to it.
            models = [pipeline.model for pipeline in compile_pipelines([folder]).pipelines]
            folder = folder / "plan.json"
            folder.write_text(render_plan(models), encoding="utf-8")
        paths.append(folder)
    assert_hidden(compare(*paths))


@pytest.mark.parametrize(
    "names", [("[]", "[customer_ref, query]"), ("[customer_ref, query]", "[]")]
)
def test_a_name_that_one_revision_hides_is_hidden_in_both(
    tmp_path: Path, names: tuple[str, str]
) -> None:
    base = write(tmp_path / "base", f"{MARK}a", names=names[0])
    assert_hidden(compare(base, write(tmp_path / "new", f"{MARK}b", names=names[1])))


def test_a_broken_project_file_next_to_a_saved_plan_is_an_error(tmp_path: Path) -> None:
    folder = write(tmp_path / "a", MARK)
    plan = folder / "plan.json"
    models = [pipeline.model for pipeline in compile_pipelines([folder]).pipelines]
    plan.write_text(render_plan(models), encoding="utf-8")
    (folder / "dagfoundry.yaml").write_text("version: 1\nsensitive: [a]\n", encoding="utf-8")
    # Without its names the report could show what they hide.
    comparison = compare_paths([plan], [plan])
    assert comparison.diff is None and comparison.has_errors


def test_validate_does_not_show_a_sensitive_value(tmp_path: Path) -> None:
    folder = write(tmp_path / "a", MARK)
    file = folder / "a.yaml"
    text = file.read_text(encoding="utf-8").replace(f"enum: [{MARK}]", f"enum: [{MARK}x]")
    file.write_text(text.replace("pin:", "mode_pin:"), encoding="utf-8")
    default, choice = compile_pipelines([folder]).diagnostics
    assert default.message == 'The default is not in "enum".'
    assert "found a string" in choice.message
    assert MARK not in f"{default} {choice}"
