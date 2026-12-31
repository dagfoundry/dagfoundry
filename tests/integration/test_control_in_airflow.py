"""Checks that Airflow gets the branches and waits that the plan shows. They need Airflow."""

import json
import runpy
import shutil
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.providers.standard.operators.python import BranchPythonOperator, ShortCircuitOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import XComArg
from airflow.serialization.serialized_objects import DagSerialization

from dagfoundry import DAGFactory
from dagfoundry.exporters.python import export_pipelines

GOLDEN = Path(__file__).parents[1] / "golden/control"
JOBS = """\
def choose(day):
    return "changes"


def is_open():
    return True
"""


@pytest.fixture
def dags(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any]:
    """Return the DAG that DAGFactory builds from the golden file, and that of its export."""
    for name in ("pipeline.yaml", "dagfoundry.yaml"):
        shutil.copy(GOLDEN / name, tmp_path)
    (tmp_path / "control_jobs.py").write_text(JOBS, encoding="utf-8")
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.delitem(sys.modules, "control_jobs", raising=False)
    assert not export_pipelines([tmp_path], output_dir=tmp_path / "exported").has_errors
    exported = runpy.run_path(str(tmp_path / "exported/control.py"))["dag"]
    return DAGFactory(tmp_path).build_all()["control"], exported


def test_each_operation_has_its_airflow_operator(dags: tuple[Any, Any]) -> None:
    (planned,) = json.loads((GOLDEN / "plan.json").read_text(encoding="utf-8"))["pipelines"]
    for dag in dags:
        assert {task.task_id: sorted(task.upstream_task_ids) for task in dag.tasks} == {
            task["task_id"]: task["dependencies"] for task in planned["tasks"]
        }
        choose = dag.get_task("choose")
        assert type(choose) is BranchPythonOperator
        assert choose.op_kwargs == {"day": "{{ ds }}"}
        assert type(dag.get_task("is_open")) is ShortCircuitOperator
        trigger = dag.get_task("start_export")
        assert type(trigger) is TriggerDagRunOperator
        assert trigger.trigger_dag_id == "export"
        assert trigger.conf == {"is_open": XComArg(dag.get_task("is_open")), "day": "{{ ds }}"}
        assert trigger.wait_for_completion is True
        task, run = dag.get_task("wait_for_orders"), dag.get_task("wait_for_stock")
        assert type(task) is type(run) is ExternalTaskSensor
        assert (task.external_dag_id, task.external_task_ids) == ("orders", ["load.items"])
        assert task.execution_delta == timedelta(hours=1, minutes=30)
        assert (task.timeout, task.mode) == (7200, "reschedule")
        assert (task.failed_states, task.skipped_states) == (
            ["failed", "upstream_failed"],
            ["skipped"],
        )
        assert (run.external_task_ids, run.failed_states) == (None, ["failed"])


def test_the_export_is_stored_like_the_dag_of_the_factory(dags: tuple[Any, Any]) -> None:
    def stored(dag: Any) -> Any:
        document = json.loads(json.dumps(DagSerialization.to_dict(dag)["dag"]))
        del document["fileloc"]
        document["tasks"] = {task["__var"]["task_id"]: task for task in document["tasks"]}
        return document

    built, exported = dags
    assert stored(exported) == stored(built)
