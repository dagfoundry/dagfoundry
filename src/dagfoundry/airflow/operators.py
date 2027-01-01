"""Create the Airflow operator of a task, with one adapter for each built-in operation."""

import inspect
import os
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import partial
from importlib import import_module
from operator import attrgetter
from pathlib import Path
from typing import Any

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import (
    BranchPythonOperator,
    PythonOperator,
    ShortCircuitOperator,
)
from airflow.sdk import DAG, BaseOperator, TaskGroup, XComArg

from dagfoundry.airflow.assets import create_asset
from dagfoundry.airflow.docker import create_container_operator
from dagfoundry.core.models import OutputRef, TaskSpec, thaw_value
from dagfoundry.registry.builtin import (
    AIRFLOW_OPERATOR,
    BUILTIN_OPERATIONS,
    EMPTY,
    PYTHON_BRANCH,
    PYTHON_CALLABLE,
    PYTHON_SHORT_CIRCUIT,
    SHELL,
    SQL,
)
from dagfoundry.registry.calls import OPERATOR_CALLS, CallableName, PodResources
from dagfoundry.registry.operations import CallableRegistry, Operation, OperatorClasses


class DagBuildError(Exception):
    """A checked pipeline needs something that this environment cannot load or refuses."""


@dataclass(frozen=True)
class AdapterInput:
    """What an adapter needs to create the operator of one task."""

    # Names the task and its pipeline in a message.
    label: str
    parameters: Mapping[str, Any]
    # The arguments that every operator accepts.
    common: Mapping[str, Any]
    callables: CallableRegistry
    # The folder of the pipeline file.
    folder: Path
    classes: OperatorClasses
    # Whether another task takes one of its outputs by name.
    has_named_outputs: bool = False


def _empty(task: AdapterInput) -> BaseOperator:
    return EmptyOperator(**task.common)


def _shell(task: AdapterInput) -> BaseOperator:
    command = _as_text(task.parameters["command"], BashOperator)
    # Without a folder, Airflow runs the command in a new temporary one, where no script exists.
    return BashOperator(bash_command=command, cwd=os.path.abspath(task.folder), **task.common)


def _sql(task: AdapterInput) -> BaseOperator:
    query = task.parameters["query"]
    if query.endswith(".sql"):
        query = _read_sql(task, task.folder / query)
    return SQLExecuteQueryOperator(
        conn_id=task.parameters["connection"],
        sql=_as_text(query, SQLExecuteQueryOperator),
        **task.common,
    )


def _python_callable(
    task: AdapterInput, operator_class: type[PythonOperator] = PythonOperator
) -> BaseOperator:
    name = task.parameters["callable"]
    arguments = task.parameters.get("arguments", {})
    function = _load_callable(task, name)
    _check_argument_names(task, name, function, arguments)
    return operator_class(
        python_callable=function,
        op_kwargs=arguments,
        # Airflow then keeps each value of the returned mapping under its own key as well.
        multiple_outputs=task.has_named_outputs,
        **task.common,
    )


def _described_call(task: AdapterInput, operation: Operation) -> BaseOperator:
    """Create the operator that `registry.calls` describes for an operation."""
    call = OPERATOR_CALLS[operation.reference](task.parameters)
    module, _, name = call.import_path.rpartition(".")
    assert operation.provider is not None
    # The import is here because a deployment without such tasks may not have the provider.
    try:
        operator_class = getattr(import_module(module), name)
    except (ImportError, AttributeError) as error:
        raise DagBuildError(
            f'{task.label} needs the package "{operation.provider.requirement}". {_describe(error)}'
        ) from error
    arguments = {name: _native(task, value) for name, value in call.arguments.items()}
    operator: BaseOperator = operator_class(**arguments, **task.common)
    return operator


def _native(task: AdapterInput, value: object) -> object:
    """Return an argument as the operator takes it."""
    if isinstance(value, CallableName):
        return _load_callable(task, value.name)
    if isinstance(value, PodResources):
        models = import_module("kubernetes.client.models")
        return models.V1ResourceRequirements(requests=value.requests, limits=value.limits)
    return value


def _airflow_operator(task: AdapterInput) -> BaseOperator:
    written = task.parameters["class"]
    operator_class = _load_operator_class(task, written)
    arguments = task.parameters.get("arguments", {})
    try:
        operator = operator_class(**arguments, **task.common)
    except Exception as error:  # The constructor of an operator can raise anything.
        raise DagBuildError(
            f'{task.label} cannot create the operator "{written}". {_describe(error)}'
        ) from error
    _check_outputs_arrive(task, written, operator, arguments)
    return operator


def _check_outputs_arrive(
    task: AdapterInput, written: str, operator: BaseOperator, arguments: Mapping[str, object]
) -> None:
    """Refuse an output in an argument that Airflow does not fill in before the task runs.

    Airflow does so only in the template fields. The operator would get the reference itself.
    """

    def outputs_in(values: Iterable[object]) -> Counter[tuple[str, str]]:
        return Counter(
            (producer.task_id, key)
            for value in values
            for producer, key in XComArg.iter_xcom_references(value)
        )

    arriving = outputs_in(getattr(operator, name, None) for name in operator.template_fields)
    if outputs_in(arguments.values()) <= arriving:
        return
    names = [
        f'"{name}"'
        for name, value in arguments.items()
        if name not in operator.template_fields and outputs_in([value])
    ]
    # A class can also turn the value of a template field into a text, which Airflow fills in too.
    if not names:
        return
    raise DagBuildError(
        f'{task.label} passes an output to "{written}" in {", ".join(names)}, which the class '
        f"does not list in its template fields."
    )


ADAPTERS: Mapping[tuple[str, int], Callable[[AdapterInput], BaseOperator]] = {
    (EMPTY.id, EMPTY.version): _empty,
    (SHELL.id, SHELL.version): _shell,
    (SQL.id, SQL.version): _sql,
    (PYTHON_CALLABLE.id, PYTHON_CALLABLE.version): _python_callable,
    (PYTHON_BRANCH.id, PYTHON_BRANCH.version): partial(
        _python_callable, operator_class=BranchPythonOperator
    ),
    (PYTHON_SHORT_CIRCUIT.id, PYTHON_SHORT_CIRCUIT.version): partial(
        _python_callable, operator_class=ShortCircuitOperator
    ),
    **{
        (operation.id, operation.version): partial(_described_call, operation=operation)
        for operation in BUILTIN_OPERATIONS
        if operation.reference in OPERATOR_CALLS
    },
    (AIRFLOW_OPERATOR.id, AIRFLOW_OPERATOR.version): _airflow_operator,
}


def create_operator(
    task: TaskSpec,
    dag: DAG,
    callables: CallableRegistry,
    folder: Path,
    *,
    operations: Mapping[tuple[str, int], Operation] = {},
    operators: Mapping[str, Any] = {},
    container_runtime: Any = None,
    classes: OperatorClasses | None = None,
    groups: Mapping[str, TaskGroup] = {},
    has_named_outputs: bool = False,
) -> BaseOperator:
    """Create the operator of a task and add it to the DAG, and to its group."""
    group, _, name = task.task_id.rpartition(".")
    common: dict[str, Any] = {"task_id": name, "dag": dag, **task.settings}
    for field, assets in (("inlets", task.inlets), ("outlets", task.outlets)):
        if assets:
            common[field] = [create_asset(asset) for asset in assets]
    if group:
        # Airflow puts the ID of the group in front of the name of the task.
        common["task_group"] = groups[group]
    label = f'Task "{task.task_id}" of pipeline "{dag.dag_id}"'
    key = (task.operation, task.operation_version)
    if key in ADAPTERS:
        return ADAPTERS[key](
            AdapterInput(
                label=label,
                parameters={
                    name: _link_outputs(thaw_value(value), operators)
                    for name, value in task.parameters.fields
                },
                common=common,
                callables=callables,
                folder=folder,
                classes=classes or OperatorClasses(),
                has_named_outputs=has_named_outputs,
            )
        )
    operation = operations.get(key)
    if operation is not None and operation.kind == "container":
        operator: object = create_container_operator(
            task,
            operation,
            label=label,
            common=common,
            operators=operators,
            container_runtime=container_runtime,
            error_type=DagBuildError,
        )
        if not isinstance(operator, BaseOperator):
            raise DagBuildError(f"{label} requires a container plugin that returns a BaseOperator.")
        return operator
    raise DagBuildError(
        f'{label} uses "{task.operation}@{task.operation_version}", which has no Airflow adapter.'
    )


def _link_outputs(value: object, operators: Mapping[str, Any]) -> object:
    """Copy a value with the XCom of the operator in place of each reference to an output."""
    if isinstance(value, OutputRef):
        output: object = operators[value.producer].output
        return output if value.output is None else operators[value.producer].output[value.output]
    if isinstance(value, dict):
        return {name: _link_outputs(item, operators) for name, item in value.items()}
    return [_link_outputs(item, operators) for item in value] if isinstance(value, list) else value


def _as_text(text: str, operator: type[BaseOperator]) -> str:
    """Keep Airflow from opening a file when a command or a query ends like a file name.

    The added space is what the Airflow documentation advises for BashOperator.
    """
    return f"{text} " if text.endswith(tuple(operator.template_ext)) else text


def _read_sql(task: AdapterInput, file: Path) -> str:
    """Read a query here, because Airflow looks next to the DAG's entry file before anywhere else.

    Airflow reads the file at the same moment: each time a machine loads the DAG.
    """
    try:
        return file.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise DagBuildError(
            f'{task.label} cannot read the SQL file "{file}". {_describe(error)}'
        ) from error


def _load_callable(task: AdapterInput, name: str) -> Callable[..., object]:
    import_path = task.callables.import_path(name)
    problem = f'{task.label} cannot use the callable "{name}", registered as "{import_path}".'
    module, _, attribute = import_path.partition(":")
    try:
        target: object = attrgetter(attribute)(import_module(module))
    except Exception as error:  # Importing a project's module can raise anything.
        raise DagBuildError(f"{problem} {_describe(error)}") from error
    if not callable(target):
        raise DagBuildError(f"{problem} It is not callable: {target!r}")
    return target


def _load_operator_class(task: AdapterInput, written: str) -> type[BaseOperator]:
    import_path = task.classes.import_path(written)
    if import_path is None:
        raise DagBuildError(f'{task.label} cannot use the operator class "{written}".')
    problem = f'{task.label} cannot use the operator class "{written}"'
    problem += "." if import_path == written else f', listed as "{import_path}".'
    module, _, name = import_path.rpartition(".")
    try:
        target: object = getattr(import_module(module), name)
    except Exception as error:  # Importing a module can raise anything.
        raise DagBuildError(f"{problem} {_describe(error)}") from error
    if not (isinstance(target, type) and issubclass(target, BaseOperator)):
        raise DagBuildError(f"{problem} It is not an Airflow operator: {target!r}")
    return target


def _check_argument_names(
    task: AdapterInput, name: str, function: Callable[..., object], arguments: Mapping[str, object]
) -> None:
    """Refuse an argument that the callable does not have. Airflow would silently leave it out."""
    try:
        signature = inspect.signature(function)
    except (TypeError, ValueError):
        return  # Some callables written in C do not say what they accept.
    try:
        # Partial, because Airflow can fill in others, such as `ds`, when the task runs.
        signature.bind_partial(**arguments)
    except TypeError as error:
        raise DagBuildError(f'{task.label} cannot call "{name}": {error}.') from error


def _describe(error: Exception) -> str:
    return f"{type(error).__name__}: {error}"
