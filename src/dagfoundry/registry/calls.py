"""Which Airflow operator an operation stands for, and with which arguments.

The Airflow adapter creates the operator that is described here, and the Python export writes it
down. Nothing here imports Airflow or a provider.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from dagfoundry.core.duration import parse_duration
from dagfoundry.registry.builtin import (
    DAG_TRIGGER,
    DAG_WAIT,
    FILE_WAIT,
    HTTP_REQUEST,
    HTTP_WAIT,
    KUBERNETES_POD,
    TIME_WAIT,
)

_STANDARD = "airflow.providers.standard"


@dataclass(frozen=True)
class CallableName:
    """An argument that is a callable of the project, by its registered name."""

    name: str


@dataclass(frozen=True)
class PodResources:
    """An argument that is a `V1ResourceRequirements` of the Kubernetes client."""

    requests: Mapping[str, object]
    limits: Mapping[str, object]


@dataclass(frozen=True)
class OperatorCall:
    """The class of an operator and the arguments that it gets, without the task settings."""

    import_path: str
    arguments: Mapping[str, object]


def _trigger(parameters: Mapping[str, Any]) -> OperatorCall:
    names = {"dag": "trigger_dag_id", "conf": "conf", "wait_for_completion": "wait_for_completion"}
    path = f"{_STANDARD}.operators.trigger_dagrun.TriggerDagRunOperator"
    return OperatorCall(path, _renamed(parameters, names))


def _dag_wait(parameters: Mapping[str, Any]) -> OperatorCall:
    # Without these states, Airflow waits until the timeout for a success that cannot come.
    states: dict[str, object] = {"failed_states": ["failed"]}
    if "task" in parameters:
        states = {"failed_states": ["failed", "upstream_failed"], "skipped_states": ["skipped"]}
    return OperatorCall(
        f"{_STANDARD}.sensors.external_task.ExternalTaskSensor",
        {
            **_renamed(parameters, {"dag": "external_dag_id", "task": "external_task_id"}),
            **states,
            **_durations(parameters, {"offset": "execution_delta"}),
            **_sensor_settings(parameters),
        },
    )


def _file_wait(parameters: Mapping[str, Any]) -> OperatorCall:
    names = {"path": "filepath", "connection": "fs_conn_id", "recursive": "recursive"}
    return OperatorCall(
        f"{_STANDARD}.sensors.filesystem.FileSensor",
        {**_renamed(parameters, names), **_sensor_settings(parameters)},
    )


def _time_wait(parameters: Mapping[str, Any]) -> OperatorCall:
    settings = _sensor_settings(parameters)
    if "delay" in parameters:
        path = f"{_STANDARD}.sensors.time_delta.TimeDeltaSensor"
        return OperatorCall(path, {**_durations(parameters, {"delay": "delta"}), **settings})
    # This sensor has a class of its own for the deferrable form.
    suffix = "Async" if settings.pop("deferrable", False) else ""
    path = f"{_STANDARD}.sensors.date_time.DateTimeSensor{suffix}"
    return OperatorCall(path, {"target_time": parameters["until"], **settings})


def _http_request(parameters: Mapping[str, Any]) -> OperatorCall:
    names = {
        "connection": "http_conn_id",
        "endpoint": "endpoint",
        "headers": "headers",
        "data": "data",
        "body": "data",
        "deferrable": "deferrable",
    }
    return OperatorCall(
        "airflow.providers.http.operators.http.HttpOperator",
        {
            # Airflow would send a POST, which can change something.
            "method": parameters.get("method", "GET"),
            **_renamed(parameters, names),
            **_response_check(parameters),
        },
    )


def _http_wait(parameters: Mapping[str, Any]) -> OperatorCall:
    names = {
        "connection": "http_conn_id",
        "endpoint": "endpoint",
        "headers": "headers",
        "query": "request_params",
    }
    return OperatorCall(
        "airflow.providers.http.sensors.http.HttpSensor",
        {
            **_renamed(parameters, names),
            **_response_check(parameters),
            **_sensor_settings(parameters),
        },
    )


def _pod(parameters: Mapping[str, Any]) -> OperatorCall:
    names = {
        "image": "image",
        "command": "cmds",
        "args": "arguments",
        "env": "env_vars",
        "name": "name",
        "namespace": "namespace",
        "service_account": "service_account_name",
        "connection": "kubernetes_conn_id",
        "deferrable": "deferrable",
    }
    arguments = _renamed(parameters, names)
    if "requests" in parameters or "limits" in parameters:
        arguments["container_resources"] = PodResources(
            parameters.get("requests", {}), parameters.get("limits", {})
        )
    if "startup_timeout" in parameters:
        timeout = parse_duration(parameters["startup_timeout"])
        assert timeout is not None
        arguments["startup_timeout_seconds"] = int(timeout.total_seconds())
    return OperatorCall(
        "airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator", arguments
    )


def _renamed(parameters: Mapping[str, Any], names: Mapping[str, str]) -> dict[str, object]:
    """Return the parameters that a task gives, under the names that the operator has for them."""
    return {names[name]: parameters[name] for name in names if name in parameters}


def _durations(parameters: Mapping[str, Any], names: Mapping[str, str]) -> dict[str, object]:
    renamed = _renamed(parameters, names)
    return {name: parse_duration(str(text)) for name, text in renamed.items()}


def _sensor_settings(parameters: Mapping[str, Any]) -> dict[str, object]:
    return {
        **_durations(parameters, {"poke_interval": "poke_interval", "timeout": "timeout"}),
        # The task then takes no place on a worker between two checks. Airflow would keep it.
        "mode": parameters.get("mode", "reschedule"),
        **_renamed(parameters, {"deferrable": "deferrable"}),
    }


def _response_check(parameters: Mapping[str, Any]) -> dict[str, object]:
    return {"response_check": CallableName(parameters["check"])} if "check" in parameters else {}


OPERATOR_CALLS: Mapping[str, Callable[[Mapping[str, Any]], OperatorCall]] = {
    DAG_TRIGGER.reference: _trigger,
    DAG_WAIT.reference: _dag_wait,
    FILE_WAIT.reference: _file_wait,
    TIME_WAIT.reference: _time_wait,
    HTTP_REQUEST.reference: _http_request,
    HTTP_WAIT.reference: _http_wait,
    KUBERNETES_POD.reference: _pod,
}
