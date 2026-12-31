"""Checks on the sensors, requests and pods that Airflow gets. They need Airflow."""

import json
import runpy
import shutil
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.standard.sensors.date_time import DateTimeSensor, DateTimeSensorAsync
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sdk import XComArg
from airflow.sdk.definitions.xcom_arg import PlainXComArg
from airflow.serialization.serialized_objects import DagSerialization
from packaging.requirements import Requirement

from dagfoundry import DAGFactory
from dagfoundry.airflow.operators import DagBuildError
from dagfoundry.exporters.python import export_pipelines
from dagfoundry.registry.builtin import BUILTIN_OPERATIONS

GOLDEN = Path(__file__).parents[1] / "golden/waits"
JOBS = "def has_rows(response):\n    return bool(response.json())\n"


@pytest.fixture
def dags(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any]:
    """Return the DAG that DAGFactory builds from the golden file, and that of its export."""
    for name in ("pipeline.yaml", "dagfoundry.yaml"):
        shutil.copy(GOLDEN / name, tmp_path)
    (tmp_path / "wait_jobs.py").write_text(JOBS, encoding="utf-8")
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.delitem(sys.modules, "wait_jobs", raising=False)
    assert not export_pipelines([tmp_path], output_dir=tmp_path / "exported").has_errors
    exported = runpy.run_path(str(tmp_path / "exported/waits.py"))["dag"]
    return DAGFactory(tmp_path).build_all()["waits"], exported


def test_each_sensor_has_its_settings(dags: tuple[Any, Any]) -> None:
    dag: Any
    for dag in dags:
        file = dag.get_task("wait_for_file")
        assert type(file) is FileSensor
        assert (file.filepath, file.fs_conn_id) == ("orders/{{ ds }}/*.csv", "landing")
        assert (file.mode, file.poke_interval, file.timeout) == ("reschedule", 300, 7200)
        assert file.deferrable is False
        opening = dag.get_task("wait_for_opening")
        assert (type(opening), opening.mode) == (DateTimeSensor, "poke")
        assert opening.target_time == "{{ data_interval_end.replace(hour=8) }}"
        assert type(dag.get_task("wait_for_night")) is DateTimeSensorAsync
        settle = dag.get_task("let_data_settle")
        assert type(settle) is TimeDeltaSensor
        assert (settle.delta, settle.deferrable) == (timedelta(minutes=15), True)
        api = dag.get_task("wait_for_api")
        assert (api.http_conn_id, api.endpoint) == ("orders_api", "health")
        assert api.request_params == {"day": "{{ ds }}"}
        assert api.response_check.__name__ == "has_rows"
        assert type(api) is HttpSensor


def test_a_request_and_a_pod_have_their_arguments(dags: tuple[Any, Any]) -> None:
    dag: Any
    for dag in dags:
        fetch, send = dag.get_task("fetch"), dag.get_task("send")
        assert (fetch.method, fetch.headers) == ("GET", {"Accept": "application/json"})
        assert (send.method, send.data) == ("POST", XComArg(fetch))
        assert type(fetch) is type(send) is HttpOperator
        pod = dag.get_task("transform")
        assert pod.image == "registry.example.com/transform:1.4.0"
        assert pod.cmds == ["python", "-m", "transform"]
        assert pod.arguments == ["--orders", XComArg(fetch)]
        assert pod.env_vars == {"DAY": "{{ ds }}"}
        assert (pod.name, pod.namespace) == ("transform-orders", "data")
        assert pod.service_account_name == "transform"
        assert pod.container_resources.requests == {"cpu": "500m", "memory": "1Gi"}
        assert pod.container_resources.limits == {"memory": "2Gi"}
        assert (pod.startup_timeout_seconds, pod.deferrable) == (300, True)
        assert type(pod) is KubernetesPodOperator


def test_a_pod_gets_the_output_of_a_task_as_text(
    dags: tuple[Any, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Only a real run has outputs, and only a cluster has a connection.
    monkeypatch.setattr(PlainXComArg, "resolve", lambda *_, **__: "42")
    monkeypatch.setattr(KubernetesPodOperator, "hook", SimpleNamespace(is_in_cluster=True))
    dag: Any
    for dag in dags:
        pod = dag.get_task("transform")
        pod.render_template_fields({"ds": "2026-01-01"})
        container = pod.build_pod_request_obj().spec.containers[0]
        assert container.args == ["--orders", "42"]
        assert {item.name: item.value for item in container.env} == {"DAY": "2026-01-01"}
        assert container.resources.limits == {"memory": "2Gi"}


def test_the_export_is_stored_like_the_dag_of_the_factory(dags: tuple[Any, Any]) -> None:
    def stored(dag: Any) -> Any:
        document = json.loads(json.dumps(DagSerialization.to_dict(dag)["dag"]))
        del document["fileloc"]
        document["tasks"] = {task["__var"]["task_id"]: task for task in document["tasks"]}
        return document

    built, exported = dags
    assert stored(exported) == stored(built)


def test_a_time_with_an_offset_is_that_moment_in_airflow(dags: tuple[Any, Any]) -> None:
    dag: Any
    for dag in dags:
        moment = dag.get_task("wait_for_night")._moment
        assert moment == datetime(2026, 1, 1, 20, tzinfo=UTC)


def test_the_tested_providers_are_in_the_declared_ranges() -> None:
    from importlib.metadata import version

    for operation in BUILTIN_OPERATIONS:
        if operation.provider is not None:
            requirement = Requirement(operation.provider.requirement)
            assert version(requirement.name) in requirement.specifier


def test_a_missing_provider_is_named(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "airflow.providers.http.sensors.http", None)
    head = 'version: 1\npipeline: {name: a, schedule: null, start_date: "2026-01-01"}\n'
    task = "tasks: {wait: {uses: http.wait@1, with: {endpoint: health}}}\n"
    (tmp_path / "a.yaml").write_text(head + task, encoding="utf-8")
    with pytest.raises(DagBuildError) as caught:
        DAGFactory(tmp_path).build_all()
    package = "apache-airflow-providers-http>=6.4,<7"
    assert f'Task "wait" of pipeline "a" needs the package "{package}".' in str(caught.value)
