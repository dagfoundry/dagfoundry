"""Checks on the settings that a task inherits, and on where each of them came from."""

import json
from datetime import timedelta
from pathlib import Path

import pytest

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.diff import compare_paths
from dagfoundry.compiler.planner import render_plan
from dagfoundry.core.models import FieldKey

PROJECT = """\
version: 1
defaults:
  retries: 2
  retry_delay: 5m
  pool: warehouse
"""
PIPELINE = """\
version: 1
pipeline: {name: orders, schedule: null, start_date: "2026-01-01"}
defaults:
  retries: 3
tasks:
  extract: {uses: empty.run@1}
  load:
    uses: empty.run@1
    retries: 5
    pool: null
"""


def write(folder: Path, project: str | None = PROJECT, pipeline: str = PIPELINE) -> Path:
    folder.mkdir(exist_ok=True)
    if project is not None:
        (folder / "dagfoundry.yaml").write_text(project, encoding="utf-8")
    (folder / "orders.yaml").write_text(pipeline, encoding="utf-8")
    return folder


def compiled(folder: Path) -> CompiledPipeline:
    compilation = compile_pipelines([folder])
    assert compilation.diagnostics == ()
    (pipeline,) = compilation.pipelines
    return pipeline


def settings(pipeline: CompiledPipeline) -> dict[str, dict[str, object]]:
    return {task.task_id: task.settings for task in pipeline.model.tasks}


def origin(pipeline: CompiledPipeline, task_id: str, name: str) -> tuple[str, int | None] | None:
    location = pipeline.source_map.get(FieldKey("orders", task_id, (name,)))
    return None if location is None else (Path(location.file).name, location.line)


def test_a_task_wins_over_its_pipeline_and_a_pipeline_over_the_project(tmp_path: Path) -> None:
    pipeline = compiled(write(tmp_path))
    delay = timedelta(minutes=5)
    assert settings(pipeline) == {
        "extract": {"retries": 3, "retry_delay": delay, "pool": "warehouse"},
        "load": {"retries": 5, "retry_delay": delay},
    }


def test_the_source_map_says_where_each_value_came_from(tmp_path: Path) -> None:
    pipeline = compiled(write(tmp_path))
    found = {
        (task, name): origin(pipeline, task, name)
        for task in ("extract", "load")
        for name in ("retries", "retry_delay", "pool", "queue")
    }
    assert found == {
        ("extract", "retries"): ("orders.yaml", 4),
        ("extract", "retry_delay"): ("dagfoundry.yaml", 4),
        ("extract", "pool"): ("dagfoundry.yaml", 5),
        ("extract", "queue"): None,
        ("load", "retries"): ("orders.yaml", 9),
        ("load", "retry_delay"): ("dagfoundry.yaml", 4),
        # The line that removed the value.
        ("load", "pool"): ("orders.yaml", 10),
        ("load", "queue"): None,
    }


def test_a_retry_count_of_the_project_reaches_a_task(tmp_path: Path) -> None:
    pipeline = compiled(write(tmp_path, pipeline=PIPELINE.replace("  retries: 3", "  queue: q")))
    assert settings(pipeline)["extract"]["retries"] == 2
    assert origin(pipeline, "extract", "retries") == ("dagfoundry.yaml", 3)


def test_a_pipeline_can_remove_a_default_of_the_project(tmp_path: Path) -> None:
    pipeline = compiled(write(tmp_path, pipeline=PIPELINE.replace("retries: 3", "retries: null")))
    assert "retries" not in settings(pipeline)["extract"]
    assert settings(pipeline)["load"]["retries"] == 5
    assert origin(pipeline, "extract", "retries") == ("orders.yaml", 4)


@pytest.mark.parametrize(
    ("name", "value"), [("retries", 0), ("depends_on_past", False), ("priority_weight", 0)]
)
def test_a_value_that_counts_as_false_is_not_a_missing_one(
    tmp_path: Path, name: str, value: object
) -> None:
    text = json.dumps(value)
    project = f"version: 1\ndefaults: {{{name}: {json.dumps(value or 1)}}}\n"
    tasks = f"tasks: {{t: {{uses: empty.run@1, {name}: {text}}}, u: {{uses: empty.run@1}}}}\n"
    content = f"{PIPELINE.split('defaults')[0]}{tasks}"
    if name == "depends_on_past":
        project = project.replace("1}", "true}")
    found = settings(compiled(write(tmp_path, project, content)))
    assert found["t"][name] is value
    assert found["u"][name] is not value


def test_only_the_closest_project_file_gives_defaults(tmp_path: Path) -> None:
    write(tmp_path)
    (tmp_path / "orders.yaml").unlink()
    inner = write(tmp_path / "team", "version: 1\ndefaults: {queue: large}\n")
    assert settings(compiled(inner))["extract"] == {"retries": 3, "queue": "large"}


def test_two_pipelines_of_a_project_do_not_share_their_own_defaults(tmp_path: Path) -> None:
    write(tmp_path)
    other = PIPELINE.replace("name: orders", "name: other").replace("retries: 3", "queue: large")
    (tmp_path / "other.yaml").write_text(other, encoding="utf-8")
    orders, second = compile_pipelines([tmp_path]).pipelines
    delay = timedelta(minutes=5)
    assert settings(orders)["extract"] == {"retries": 3, "retry_delay": delay, "pool": "warehouse"}
    assert settings(second)["extract"] == {
        "retries": 2, "retry_delay": delay, "pool": "warehouse", "queue": "large",
    }  # fmt: skip


def test_a_plan_has_the_resolved_values_and_no_origins(tmp_path: Path) -> None:
    written = PIPELINE.replace("defaults:\n  retries: 3\n", "").replace("    pool: null\n", "")
    written = written.replace(
        "extract: {uses: empty.run@1}",
        "extract: {uses: empty.run@1, retries: 3, retry_delay: 5m, pool: warehouse}",
    ).replace("    retries: 5\n", "    retries: 5\n    retry_delay: 5m\n")
    with_defaults = compiled(write(tmp_path / "defaults")).model
    without = compiled(write(tmp_path / "written", None, written)).model
    assert render_plan([with_defaults]) == render_plan([without])


def test_a_changed_default_is_a_change_of_the_tasks_that_inherit_it(tmp_path: Path) -> None:
    base = write(tmp_path / "base")
    proposed = write(tmp_path / "proposed", pipeline=PIPELINE.replace("retries: 3", "retries: 4"))
    diff = compare_paths([base], [proposed]).diff
    assert diff is not None
    (dag,) = diff.modified_dags
    assert {
        task.task_id: [(change.field, change.before, change.after) for change in task.changes]
        for task in dag.modified_tasks
    } == {"extract": [("retries", 3, 4)]}


def test_a_problem_in_the_project_defaults_is_reported_once(tmp_path: Path) -> None:
    write(tmp_path, PROJECT.replace("retries: 2", "retries: null"))
    other = PIPELINE.replace("name: orders", "name: other")
    (tmp_path / "other.yaml").write_text(other, encoding="utf-8")
    compilation = compile_pipelines([tmp_path])
    (diagnostic,) = compilation.diagnostics
    assert diagnostic.message == "There is no inherited value for null to remove."
    assert (Path(diagnostic.location.file).name, diagnostic.location.line) == ("dagfoundry.yaml", 3)
    # Without the defaults nobody knows what the tasks mean.
    assert compilation.pipelines == ()
