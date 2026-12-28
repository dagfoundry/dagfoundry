"""Map resolved container operations to DagFoundryDockerOperator."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from dagfoundry.core.models import OutputRef, TaskSpec, thaw_value
from dagfoundry.registry.operations import Operation


class ContainerAdapterError(Exception):
    """Raised internally before wrapping as DagBuildError."""


def create_container_operator(
    task: TaskSpec,
    operation: Operation,
    *,
    label: str,
    common: Mapping[str, Any],
    operators: Mapping[str, Any],
    container_runtime: Any,
    error_type: type[Exception],
) -> Any:
    """Create a DagFoundryDockerOperator for a container catalog operation."""
    if container_runtime is None:
        raise error_type(
            f'{label} uses container operation "{operation.reference}", '
            'which requires "container_runtime" in dagfoundry.yaml or DAGFactory.'
        )

    try:
        from dagfoundry_plugins.operators.docker import DagFoundryDockerOperator
    except Exception as error:
        raise error_type(
            f'{label} cannot load DagFoundryDockerOperator for "{operation.reference}". '
            f"Install dagfoundry-plugins[docker]. {type(error).__name__}: {error}"
        ) from error

    thawed = {name: thaw_value(value) for name, value in task.parameters.fields}
    port_names = {port.name for port in operation.input_ports}

    inputs: dict[str, Any] = {}
    arguments: dict[str, Any] = {}
    for name, value in thawed.items():
        if name in port_names:
            inputs[name] = _resolve_port_value(value, operators, label, name, error_type)
        else:
            arguments[name] = value

    bindings = {name: str(thaw_value(value)) for name, value in task.bindings.fields}
    expected_outputs = tuple(port.name for port in operation.output_ports)

    return DagFoundryDockerOperator(
        runtime=container_runtime,
        operation=operation.reference,
        arguments=arguments,
        inputs=inputs,
        bindings=bindings,
        expected_outputs=expected_outputs,
        **common,
    )


def _resolve_port_value(
    value: object,
    operators: Mapping[str, Any],
    label: str,
    port_name: str,
    error_type: type[Exception],
) -> Any:
    if isinstance(value, OutputRef):
        return _resolve_single_ref(value, operators, label, port_name, error_type)
    if isinstance(value, list):
        return [
            _resolve_single_ref(item, operators, label, port_name, error_type)
            for item in value
            if isinstance(item, OutputRef)
        ]
    return value


def _resolve_single_ref(
    ref: OutputRef,
    operators: Mapping[str, Any],
    label: str,
    port_name: str,
    error_type: type[Exception],
) -> Any:
    producer = operators.get(ref.producer)
    if producer is None:
        raise error_type(
            f'{label} references upstream task "{ref.producer}" for input "{port_name}", '
            "but that task has not been created."
        )
    return producer.output[ref.output]
