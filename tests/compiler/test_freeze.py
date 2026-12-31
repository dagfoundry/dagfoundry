"""Checks on the model and the source map of a whole file."""

import dataclasses
from datetime import date
from pathlib import Path

import pytest

from dagfoundry.compiler.freeze import build_model, build_source_map
from dagfoundry.core.diagnostics import DiagnosticCollector
from dagfoundry.core.models import FieldKey, ObjectValue, PipelineSpec, SourceMap, TaskSpec
from dagfoundry.parsers.yaml import parse_yaml
from dagfoundry.validation.schema import check_pipeline_file

CUSTOMER = Path(__file__).parents[2] / "examples/customer.yaml"

# The same pipeline as the customer example, written in another way.
REWRITTEN = """
tasks:
  transform: {needs: [extract, extract], with: {"command": 'python transform.py'}, uses: shell.run@1}

  extract:
    with: {query: sql/extract.sql, connection: postgres_default}   # Another order.
    needs: []
    uses: "sql.execute@1"
pipeline:
  tags:
    - ingestion
    - customers
    - customers
  start_date: 2026-01-01
  schedule: 0 2 * * *
  owner: data-engineering
  name: customer_pipeline
version: 1
"""


def build(file: Path) -> tuple[PipelineSpec, SourceMap]:
    collector = DiagnosticCollector()
    source = parse_yaml(file, collector)
    assert source is not None
    checked = check_pipeline_file(source, collector)
    assert collector.diagnostics == ()
    assert checked is not None and checked.content is not None
    model = build_model(checked.content)
    return model, build_source_map(checked.content, source, {})


def test_the_model_of_the_customer_example() -> None:
    model, _ = build(CUSTOMER)
    assert model == PipelineSpec(
        dag_id="customer_pipeline",
        schedule="0 2 * * *",
        start_date=date(2026, 1, 1),
        timezone="UTC",
        catchup=False,
        owner="data-engineering",
        tags=("customers", "ingestion"),
        tasks=(
            TaskSpec(
                task_id="extract",
                operation="sql.execute",
                operation_version=1,
                parameters=ObjectValue(
                    (("connection", "postgres_default"), ("query", "sql/extract.sql"))
                ),
                dependencies=(),
                retries=None,
            ),
            TaskSpec(
                task_id="transform",
                operation="shell.run",
                operation_version=1,
                parameters=ObjectValue((("command", "python transform.py"),)),
                dependencies=("extract",),
                retries=None,
            ),
        ),
    )


def test_two_builds_are_equal_and_cannot_be_changed() -> None:
    model, _ = build(CUSTOMER)
    assert build(CUSTOMER)[0] == model
    # Only a value that is immutable all the way down has a hash.
    assert hash(build(CUSTOMER)[0]) == hash(model)
    with pytest.raises(dataclasses.FrozenInstanceError):
        model.schedule = None  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        model.tasks[0].retries = 3  # type: ignore[misc]


def test_another_layout_gives_the_same_model(tmp_path: Path) -> None:
    file = tmp_path / "rewritten.yaml"
    file.write_text(REWRITTEN, encoding="utf-8")
    assert build(file)[0] == build(CUSTOMER)[0]


def test_moving_a_line_changes_only_the_source_map(tmp_path: Path) -> None:
    file = tmp_path / "customer.yaml"
    text = CUSTOMER.read_text(encoding="utf-8")
    file.write_text(text, encoding="utf-8")
    model, before = build(file)
    file.write_text(text.replace("tasks:\n", "\n# A new comment.\ntasks:\n"), encoding="utf-8")
    moved_model, after = build(file)

    assert moved_model == model
    assert after.keys() == before.keys()
    command = FieldKey("customer_pipeline", "transform", ("with", "command"))
    assert (before[command].line, after[command].line) == (23, 25)
    schedule = FieldKey("customer_pipeline", None, ("schedule",))
    assert (before[schedule].line, after[schedule].line) == (7, 7)


def test_the_source_map_has_every_field_of_the_pipeline_and_its_tasks() -> None:
    _, source_map = build(CUSTOMER)
    keys = {(key.task_id, *key.path) for key in source_map}
    assert keys == {
        (None, "name"),
        (None, "owner"),
        (None, "schedule"),
        (None, "start_date"),
        (None, "timezone"),
        (None, "catchup"),
        (None, "tags"),
        (None, "tags", 0),
        (None, "tags", 1),
        ("extract",),
        ("extract", "uses"),
        ("extract", "with"),
        ("extract", "with", "connection"),
        ("extract", "with", "query"),
        ("transform",),
        ("transform", "uses"),
        ("transform", "with"),
        ("transform", "with", "command"),
        ("transform", "needs"),
        ("transform", "needs", 0),
    }
    assert {key.dag_id for key in source_map} == {"customer_pipeline"}
