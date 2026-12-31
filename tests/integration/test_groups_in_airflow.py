"""Checks that task groups in Airflow are the ones that the plan shows. They need Airflow."""

import json
import runpy
import shutil
import warnings
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, TaskGroup
from airflow.sdk.exceptions import TaskGroupCycleDeprecationWarning
from airflow.serialization.serialized_objects import DagSerialization

from dagfoundry import DAGFactory
from dagfoundry.exporters.python import export_pipelines

GOLDEN = Path(__file__).parents[1] / "golden/task_groups"


@pytest.fixture
def dags(tmp_path: Path) -> tuple[Any, Any]:
    """Return the DAG that DAGFactory builds from the golden file, and that of its export."""
    shutil.copy(GOLDEN / "pipeline.yaml", tmp_path / "pipeline.yaml")
    assert not export_pipelines([tmp_path], output_dir=tmp_path / "exported").has_errors
    exported = runpy.run_path(str(tmp_path / "exported/warehouse.py"))["dag"]
    return DAGFactory(tmp_path).build_all()["warehouse"], exported


def edges(dag: Any) -> dict[str, list[str]]:
    return {task.task_id: sorted(task.upstream_task_ids) for task in dag.tasks}


def tree(group: Any) -> dict[str, Any]:
    return {
        name: tree(child) if isinstance(child, TaskGroup) else None
        for name, child in sorted(group.children.items())
    }


def test_airflow_has_the_tasks_and_edges_of_the_plan(dags: tuple[Any, Any]) -> None:
    (planned,) = json.loads((GOLDEN / "plan.json").read_text(encoding="utf-8"))["pipelines"]
    for dag in dags:
        with warnings.catch_warnings():
            warnings.simplefilter("error", TaskGroupCycleDeprecationWarning)
            dag.validate()
            dag.check_cycle()
        assert edges(dag) == {task["task_id"]: task["dependencies"] for task in planned["tasks"]}
        assert tree(dag.task_group) == {
            "alert": None,
            "audit": None,
            "load": {
                "load.checks": {"load.checks.count": None, "load.checks.total": None},
                "load.items": None,
                "load.orders": None,
            },
            "publish": {"publish.checks": None, "publish.report": None},
            "start": None,
        }
        # The graph view shows the name without the groups.
        assert dag.get_task("load.checks.count").label == "count"
        assert {
            task.task_id: (task.retries, task.pool)
            for task in dag.tasks
            if task.task_id.startswith("load.")
        } == {
            "load.orders": (3, "warehouse"),
            "load.items": (3, "warehouse"),
            "load.checks.count": (3, "default_pool"),
            "load.checks.total": (0, "default_pool"),
        }


def test_the_export_is_stored_like_the_dag_of_the_factory(dags: tuple[Any, Any]) -> None:
    def stored(dag: Any) -> Any:
        document = json.loads(json.dumps(DagSerialization.to_dict(dag)["dag"]))
        del document["fileloc"]
        document["tasks"] = {task["__var"]["task_id"]: task for task in document["tasks"]}
        return document

    built, exported = dags
    assert stored(exported) == stored(built)


def test_airflow_draws_the_same_edges_from_a_group(dags: tuple[Any, Any]) -> None:
    """The same DAG by hand, where Airflow itself works out what a group waits for."""
    with DAG("by_hand", schedule=None) as dag:
        start, audit, alert = (EmptyOperator(task_id=name) for name in ("start", "audit", "alert"))
        with TaskGroup("load") as load:
            orders, items = EmptyOperator(task_id="orders"), EmptyOperator(task_id="items")
            with TaskGroup("checks") as checks:
                count, _ = EmptyOperator(task_id="count"), EmptyOperator(task_id="total")
            orders >> items >> checks
        with TaskGroup("publish") as publish:
            report, last = EmptyOperator(task_id="report"), EmptyOperator(task_id="checks")
            [report, count] >> last
        start >> load
        orders >> audit
        checks >> alert
        [load, audit] >> publish
    assert edges(dag) == edges(dags[0])
