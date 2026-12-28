"""Checks on whole DAGs built from the model. They need Airflow, but no scheduler or database."""

import json
import os
import subprocess
import sys
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

pytest.importorskip("airflow")

from airflow.sdk import DAG
from airflow.serialization.serialized_objects import DagSerialization

from dagfoundry.airflow.builder import build_dag
from dagfoundry.compiler.freeze import build_model
from dagfoundry.core.diagnostics import DiagnosticCollector
from dagfoundry.core.models import OutputRef, ParamSpec, PipelineSpec, TaskSpec, freeze_mapping
from dagfoundry.parsers.yaml import parse_yaml
from dagfoundry.registry.builtin import EMPTY, PYTHON_CALLABLE, SHELL, SQL
from dagfoundry.registry.operations import CallableRegistry, Operation
from dagfoundry.validation.schema import check_pipeline_file

CUSTOMER = Path(__file__).parents[2] / "examples/customer.yaml"

# Runs in a new interpreter, because Airflow reads some of its settings only once.
DESCRIBE_DAG = """
import json
from datetime import date
from pathlib import Path

from dagfoundry.airflow.builder import build_dag
from dagfoundry.core.models import ObjectValue, PipelineSpec, TaskSpec
from dagfoundry.registry.operations import CallableRegistry

tasks = tuple(
    TaskSpec(name, "empty.run", 1, ObjectValue(()), (), retries)
    for name, retries in [("chosen", 0), ("left_to_airflow", None)]
)
pipeline = PipelineSpec(
    "orders", "0 2 * * *", date(2026, 1, 1), "Europe/Paris", False, None, (), tasks
)
dag = build_dag(pipeline, CallableRegistry(), Path())
print(json.dumps({
    "timetable": type(dag.timetable).__name__,
    "timezone": str(dag.timezone),
    "start_date": dag.start_date.isoformat(),
    "catchup": dag.catchup,
    "retries": {task.task_id: task.retries for task in dag.tasks},
    "owner": dag.owner,
    "max_active_runs": dag.max_active_runs,
    "max_active_tasks": dag.max_active_tasks,
    "is_paused_upon_creation": dag.is_paused_upon_creation,
}))
"""


def task(task_id: str, operation: Operation = EMPTY, *needs: str, **parameters: object) -> TaskSpec:
    return TaskSpec(
        task_id, operation.id, operation.version, freeze_mapping(parameters), needs, None
    )


ORDERS = PipelineSpec(
    dag_id="orders",
    schedule="0 2 * * *",
    start_date=date(2026, 1, 1),
    timezone="UTC",
    # Without this the next run depends on the time of the test.
    catchup=True,
    owner=None,
    tags=(),
    tasks=(task("run"),),
)


def build(pipeline: PipelineSpec) -> DAG:
    return build_dag(pipeline, CallableRegistry(), Path())


def edges(dag: DAG) -> set[tuple[str, str]]:
    return {(task.task_id, after) for task in dag.tasks for after in task.downstream_task_ids}


def first_runs(dag: DAG, timezone: str, count: int) -> list[str]:
    """Ask the copy of a DAG that the scheduler uses for its first runs, in local time."""
    scheduled = DagSerialization.from_dict(DagSerialization.to_dict(dag))
    runs = []
    last = None
    for _ in range(count):
        last = scheduled.next_dagrun_info(last_automated_run_info=last)
        if last is None:
            break
        runs.append(last.run_after.astimezone(ZoneInfo(timezone)).isoformat())
    return runs


def test_the_customer_example_becomes_a_dag() -> None:
    collector = DiagnosticCollector()
    source = parse_yaml(CUSTOMER, collector)
    assert source is not None
    checked = check_pipeline_file(source, collector)
    assert checked is not None and checked.content is not None

    dag: Any = build_dag(build_model(checked.content), CallableRegistry(), CUSTOMER.parent)
    dag.validate()

    assert dag.dag_id == "customer_pipeline"
    assert dag.task_ids == ["extract", "transform"]
    assert edges(dag) == {("extract", "transform")}
    assert dag.start_date == datetime(2026, 1, 1, tzinfo=UTC)
    assert str(dag.timezone) == "UTC"
    assert dag.catchup is False
    assert dag.tags == {"customers", "ingestion"}
    assert {task.owner for task in dag.tasks} == {"data-engineering"}
    assert "FROM customers\n" in dag.get_task("extract").sql
    assert dag.get_task("transform").bash_command == "python transform.py"


def test_output_references_require_producers_during_construction() -> None:
    source = task("source")
    clean = task("clean", EMPTY, "source", data=OutputRef("source", "rows"))
    load = task("load", EMPTY, "clean", data=[OutputRef("clean", "rows")])
    dag = build(replace(ORDERS, tasks=(load, clean, source)))
    assert dag.task_ids == ["source", "clean", "load"]
    assert edges(dag) == {("source", "clean"), ("clean", "load")}


def test_three_tasks_keep_their_ids_and_edges() -> None:
    # "clean" is created before "extract", the task it needs.
    tasks = (
        task("clean", EMPTY, "extract"),
        task("extract"),
        task("load", EMPTY, "clean", "extract"),
    )
    dag = build(replace(ORDERS, tasks=tasks))
    assert dag.task_ids == ["clean", "extract", "load"]
    assert edges(dag) == {("extract", "clean"), ("clean", "load"), ("extract", "load")}


@pytest.mark.parametrize(
    ("timezone", "day", "expected"),
    [
        ("UTC", date(2026, 1, 1), datetime(2026, 1, 1, tzinfo=UTC)),
        ("Europe/Paris", date(2026, 1, 1), datetime(2025, 12, 31, 23, tzinfo=UTC)),
        ("Europe/Paris", date(2026, 7, 1), datetime(2026, 6, 30, 22, tzinfo=UTC)),
        # This day starts at 01:00, because the clock skips midnight.
        ("Africa/Cairo", date(2026, 4, 24), datetime(2026, 4, 23, 22, tzinfo=UTC)),
    ],
)
def test_the_start_date_is_midnight_in_the_time_zone_of_the_pipeline(
    timezone: str, day: date, expected: datetime
) -> None:
    dag = build(replace(ORDERS, timezone=timezone, start_date=day))
    assert dag.start_date == expected
    assert str(dag.timezone) == timezone


@pytest.mark.parametrize(
    ("start_date", "expected"),
    [
        (
            date(2026, 3, 28),
            [
                "2026-03-28T02:00:00+01:00",
                "2026-03-29T03:00:00+02:00",  # The clock skips 02:00 on this day.
                "2026-03-30T02:00:00+02:00",
            ],
        ),
        (
            date(2026, 10, 24),
            [
                "2026-10-24T02:00:00+02:00",
                "2026-10-25T02:00:00+01:00",  # 02:00 comes twice, and the DAG runs once.
                "2026-10-26T02:00:00+01:00",
            ],
        ),
    ],
)
def test_a_cron_schedule_follows_local_time(start_date: date, expected: list[str]) -> None:
    dag = build(replace(ORDERS, timezone="Europe/Paris", start_date=start_date))
    assert first_runs(dag, "Europe/Paris", 3) == expected


@pytest.mark.parametrize(
    ("schedule", "expected"),
    [
        ("@daily", ["2026-01-01T00:00:00+01:00", "2026-01-02T00:00:00+01:00"]),
        ("@quarterly", ["2026-01-01T00:00:00+01:00", "2026-04-01T00:00:00+02:00"]),
        ("@once", ["2026-01-01T00:00:00+01:00"]),
        (None, []),
    ],
)
def test_presets_and_null(schedule: str | None, expected: list[str]) -> None:
    dag = build(replace(ORDERS, schedule=schedule, timezone="Europe/Paris"))
    assert first_runs(dag, "Europe/Paris", 2) == expected


def test_only_what_the_file_leaves_open_depends_on_the_installation() -> None:
    settings = {
        "AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS": "True",
        "AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT": "True",
        "AIRFLOW__CORE__DEFAULT_TIMEZONE": "Asia/Tokyo",
        "AIRFLOW__CORE__DEFAULT_TASK_RETRIES": "5",
        "AIRFLOW__OPERATORS__DEFAULT_OWNER": "platform",
        "AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG": "3",
        "AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG": "4",
        "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "False",
    }
    result = subprocess.run(
        [sys.executable, "-c", DESCRIBE_DAG],
        check=False,
        capture_output=True,
        text=True,
        env=os.environ | settings,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout.splitlines()[-1]) == {
        "timetable": "CronTriggerTimetable",
        "timezone": "Europe/Paris",
        "start_date": "2025-12-31T23:00:00+00:00",
        "catchup": False,
        "retries": {"chosen": 0, "left_to_airflow": 5},
        "owner": "platform",
        "max_active_runs": 16,
        "max_active_tasks": 16,
        "is_paused_upon_creation": True,
    }


def test_two_builds_have_the_same_structure() -> None:
    callables = CallableRegistry()
    callables.register("copy", "copy:deepcopy")
    tasks = (
        task("clean", PYTHON_CALLABLE, "extract", callable="copy", arguments={"x": [1, {}]}),
        task("extract", SQL, connection="postgres_default", query="SELECT 1"),
        task("load", SHELL, "clean", "extract", command="python load.py"),
    )
    pipeline = replace(ORDERS, owner="sales", tags=("daily", "orders"), tasks=tasks)
    first, second = (
        DagSerialization.to_dict(build_dag(pipeline, callables, Path())) for _ in range(2)
    )
    assert first == second


def test_the_settings_of_the_pipeline_reach_the_dag() -> None:
    dag: Any = build(
        replace(
            ORDERS,
            timezone="Europe/Paris",
            description="Loads the orders.",
            doc_md="# Orders",
            end_date=date(2026, 1, 3),
            max_active_runs=2,
            max_active_tasks=5,
            dagrun_timeout=timedelta(hours=1),
            is_paused_upon_creation=False,
        )
    )
    assert (dag.description, dag.doc_md) == ("Loads the orders.", "# Orders")
    assert (dag.max_active_runs, dag.max_active_tasks) == (2, 5)
    assert dag.dagrun_timeout == timedelta(hours=1)
    assert dag.is_paused_upon_creation is False
    # The end date is a midnight, so the run of 02:00 on that day does not start.
    assert dag.end_date == datetime(2026, 1, 2, 23, tzinfo=UTC)
    assert first_runs(dag, "Europe/Paris", 5) == [
        "2026-01-01T02:00:00+01:00",
        "2026-01-02T02:00:00+01:00",
    ]


def test_notes_that_end_like_a_file_name_stay_text(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "orders.md").write_text("wrong", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    dag: Any = build(replace(ORDERS, doc_md="orders.md"))
    assert dag.doc_md.strip() == "orders.md"


def test_airflow_stores_the_params_for_its_trigger_form() -> None:
    params: dict[str, dict[str, object]] = {
        "size": {"type": "integer", "minimum": 1, "maximum": 9, "default": 5},
        "region": {"type": "string", "enum": ["eu", "us"], "default": None, "description": "x"},
        "day": {"type": "string"},
    }
    specs = tuple(ParamSpec(name, freeze_mapping(fields)) for name, fields in params.items())
    dag: Any = build(replace(ORDERS, schedule=None, params=specs))
    found: Any = DagSerialization.from_dict(DagSerialization.to_dict(dag)).params
    assert list(found) == ["size", "region", "day"]
    assert {name: found.get_param(name).schema for name in params} == {
        "size": {"type": "integer", "minimum": 1, "maximum": 9},
        "region": {"type": ["null", "string"], "enum": ["eu", "us", None]},
        "day": {"type": "string"},
    }
    assert (found["size"], found["region"]) == (5, None)
    assert found.get_param("region").description == "x"
    # The form asks for a param that has no value and does not allow null.
    assert not dag.params.get_param("day").has_value


def test_the_continuous_preset() -> None:
    dag: Any = build(replace(ORDERS, schedule="@continuous", max_active_runs=1))
    assert type(dag.timetable).__name__ == "ContinuousTimetable"
