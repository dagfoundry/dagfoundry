"""Checks on the operator that each task becomes. They need Airflow, but no scheduler or database."""

import copy
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.date_time import DateTimeSensor
from airflow.sdk import TriggerRule

from dagfoundry.airflow.builder import build_dag
from dagfoundry.airflow.operators import ADAPTERS, DagBuildError
from dagfoundry.core.models import TASK_SETTINGS, PipelineSpec, TaskSpec, freeze_mapping
from dagfoundry.registry.builtin import (
    AIRFLOW_OPERATOR,
    BUILTIN_OPERATIONS,
    EMPTY,
    PYTHON_CALLABLE,
    SHELL,
    SQL,
)
from dagfoundry.registry.operations import CallableRegistry, Operation, OperatorClasses
from dagfoundry.validation.schema import TRIGGER_RULES


def create(
    operation: Operation,
    parameters: dict[str, object],
    *,
    retries: int | None = None,
    callables: dict[str, str] | None = None,
    classes: dict[str, str] | None = None,
    folder: Path = Path(),
    entry_file: Path | None = None,
    **settings: Any,
) -> Any:
    """Build a DAG with one task, load it the way Airflow does and return the operator."""
    registry = CallableRegistry()
    for name, import_path in (callables or {}).items():
        registry.register(name, import_path)
    task = TaskSpec(
        "run",
        operation.id,
        operation.version,
        freeze_mapping(parameters),
        (),
        retries,
        **settings,
    )
    pipeline = PipelineSpec("orders", None, date(2026, 1, 1), "UTC", False, None, (), (task,))
    dag: Any = build_dag(pipeline, registry, folder, classes=OperatorClasses(classes))
    if entry_file is not None:
        dag.fileloc = str(entry_file)
    dag.resolve_template_files()
    return dag.get_task("run")


def render(operator: Any) -> Any:
    operator.render_template_fields({"ds": "2026-01-01"})
    return operator


def run(operator: Any) -> object:
    return render(operator).execute({"ds": "2026-01-01"})


def query(text: str, folder: Path = Path(), entry_file: Path | None = None) -> Any:
    parameters: dict[str, object] = {"connection": "postgres_default", "query": text}
    return create(SQL, parameters, folder=folder, entry_file=entry_file)


def test_every_built_in_operation_has_an_adapter() -> None:
    assert set(ADAPTERS) == {(operation.id, operation.version) for operation in BUILTIN_OPERATIONS}


def test_empty_run() -> None:
    assert type(create(EMPTY, {})) is EmptyOperator


def test_shell_run() -> None:
    operator = create(SHELL, {"command": "python transform.py --day {{ ds }}"})
    assert type(operator) is BashOperator
    assert render(operator).bash_command == "python transform.py --day 2026-01-01"


def test_a_command_runs_in_the_folder_of_the_pipeline(tmp_path: Path) -> None:
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts/orders.sh").write_text("echo found\n", encoding="utf-8")
    assert run(create(SHELL, {"command": "bash scripts/orders.sh"}, folder=tmp_path)) == "found"


def test_sql_execute() -> None:
    operator = query("SELECT * FROM orders WHERE day = '{{ ds }}'")
    assert type(operator) is SQLExecuteQueryOperator
    assert operator.conn_id == "postgres_default"
    assert render(operator).sql == "SELECT * FROM orders WHERE day = '2026-01-01'"


def test_python_call() -> None:
    arguments: dict[str, object] = {"x": [1, {"day": "{{ ds }}"}], "memo": None}
    operator = create(
        PYTHON_CALLABLE,
        {"callable": "copy", "arguments": arguments},
        callables={"copy": "copy:deepcopy"},
    )
    assert type(operator) is PythonOperator
    assert operator.python_callable is copy.deepcopy
    assert operator.op_kwargs == arguments
    assert run(operator) == [1, {"day": "2026-01-01"}]


def test_python_call_without_arguments_of_a_method() -> None:
    operator = create(
        PYTHON_CALLABLE, {"callable": "now"}, callables={"now": "datetime:datetime.now"}
    )
    assert operator.op_kwargs == {}
    assert isinstance(run(operator), datetime)


@pytest.mark.parametrize(
    ("operation", "parameters"),
    [
        (EMPTY, {}),
        (SHELL, {"command": "ls"}),
        (SQL, {"connection": "postgres_default", "query": "SELECT 1"}),
        (PYTHON_CALLABLE, {"callable": "now"}),
        (AIRFLOW_OPERATOR, {"class": "airflow.providers.standard.operators.empty.EmptyOperator"}),
    ],
    ids=lambda value: value.id if isinstance(value, Operation) else "",
)
def test_every_operator_gets_the_task_settings(
    operation: Operation, parameters: dict[str, object]
) -> None:
    settings: dict[str, Any] = {
        "retries": 4,
        "retry_delay": timedelta(seconds=90),
        "retry_exponential_backoff": 1.5,
        "execution_timeout": timedelta(hours=1),
        "trigger_rule": "all_done",
        "pool": "warehouse",
        "pool_slots": 2,
        "queue": "large",
        "priority_weight": 7,
        "depends_on_past": True,
        "max_active_tis_per_dag": 3,
        "doc_md": "# Orders",
    }
    assert tuple(settings) == TASK_SETTINGS
    operator = create(operation, parameters, callables={"now": "datetime:datetime.now"}, **settings)
    assert {name: getattr(operator, name) for name in settings} == settings


def test_a_setting_that_is_left_out_keeps_the_default_of_airflow() -> None:
    ours, theirs = create(EMPTY, {}), EmptyOperator(task_id="run")
    for name in TASK_SETTINGS:
        assert getattr(ours, name) == getattr(theirs, name)


def test_the_offline_check_knows_every_trigger_rule() -> None:
    assert set(TRIGGER_RULES) == {rule.value for rule in TriggerRule}


def test_the_retries_in_the_file_are_passed() -> None:
    assert create(EMPTY, {}, retries=3).retries == 3


@pytest.mark.parametrize("command", ["{script}", "bash {script}", "set -e\nbash {script}\n"])
def test_a_command_that_ends_in_sh_is_run_and_not_loaded(command: str, tmp_path: Path) -> None:
    script = tmp_path / "run.sh"
    # Jinja would fail on the last line if Airflow loaded this script as a template.
    script.write_text("#!/bin/bash\nname=orders\necho ran ${#name} {{ day }}\n", encoding="utf-8")
    script.chmod(0o755)
    operator = create(SHELL, {"command": command.format(script=script)})
    assert run(operator) == "ran 6 {{ day }}"


def test_a_command_that_ends_in_sh_is_still_a_template() -> None:
    operator = create(SHELL, {"command": "echo {{ ds }}.sh"})
    assert run(operator) == "2026-01-01.sh"


@pytest.mark.parametrize("path", ["sql/orders.sql", "../shared/orders.sql"])
def test_an_sql_file_is_found_from_the_folder_of_the_pipeline(path: str, tmp_path: Path) -> None:
    pipelines = tmp_path / "pipelines"
    for folder in (pipelines / "sql", tmp_path / "shared", tmp_path / "sql"):
        folder.mkdir(parents=True)
    (pipelines / path).write_text("SELECT 'é', '{{ ds }}'\n", encoding="utf-8")
    # Airflow looks next to the entry file first, so this one must not win.
    (tmp_path / "sql/orders.sql").write_text("SELECT 'wrong file'\n", encoding="utf-8")
    operator = query(path, pipelines, entry_file=tmp_path / "entry.py")
    assert render(operator).sql == "SELECT 'é', '2026-01-01'"


def test_sql_that_ends_like_a_file_name_is_still_sql(tmp_path: Path) -> None:
    (tmp_path / "orders.sql").write_text("SELECT 1 -- was old.sql", encoding="utf-8")
    assert render(query("orders.sql", tmp_path)).sql.strip() == "SELECT 1 -- was old.sql"
    assert render(query("SELECT payload.json")).sql.strip() == "SELECT payload.json"


def test_a_missing_sql_file_names_the_task_and_the_path(tmp_path: Path) -> None:
    with pytest.raises(DagBuildError) as caught:
        query("sql/orders.sql", tmp_path)
    for part in ('Task "run"', 'pipeline "orders"', str(tmp_path / "sql/orders.sql")):
        assert part in str(caught.value)
    assert isinstance(caught.value.__cause__, FileNotFoundError)


@pytest.mark.parametrize(
    ("import_path", "problem", "cause"),
    [
        ("no_such_module.tasks:run", "No module named 'no_such_module'", ModuleNotFoundError),
        ("json:no_such_function", "no attribute 'no_such_function'", AttributeError),
        ("module_that_fails:run", "KeyError: 'ORDERS_URL'", KeyError),
        ("math:pi", "not callable: 3.14", None),
    ],
)
def test_a_callable_that_cannot_be_used_is_an_error_that_says_where(
    import_path: str,
    problem: str,
    cause: type[Exception] | None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / "module_that_fails.py").write_text("raise KeyError('ORDERS_URL')\n")
    monkeypatch.syspath_prepend(tmp_path)
    with pytest.raises(DagBuildError) as caught:
        create(PYTHON_CALLABLE, {"callable": "sync"}, callables={"sync": import_path})
    for part in ('Task "run"', 'pipeline "orders"', '"sync"', f'"{import_path}"', problem):
        assert part in str(caught.value)
    assert type(caught.value.__cause__) is (cause or type(None))


def test_an_argument_that_the_callable_does_not_have_is_an_error() -> None:
    # Airflow would leave the argument out and run the task without it.
    parameters: dict[str, object] = {"callable": "copy", "arguments": {"x": 1, "mem": {}}}
    with pytest.raises(DagBuildError) as caught:
        create(PYTHON_CALLABLE, parameters, callables={"copy": "copy:deepcopy"})
    assert str(caught.value) == (
        'Task "run" of pipeline "orders" cannot call "copy": '
        "got an unexpected keyword argument 'mem'."
    )


def test_a_callable_that_does_not_describe_its_arguments_is_not_checked() -> None:
    operator = create(
        PYTHON_CALLABLE,
        {"callable": "dict", "arguments": {"day": "{{ ds }}"}},
        callables={"dict": "builtins:dict"},
    )
    assert operator.op_kwargs == {"day": "{{ ds }}"}


DATE_SENSOR = "airflow.providers.standard.sensors.date_time.DateTimeSensor"


@pytest.mark.parametrize("written", [DATE_SENSOR, "wait"])
def test_airflow_operator(written: str) -> None:
    operator = create(
        AIRFLOW_OPERATOR,
        {"class": written, "arguments": {"target_time": "{{ ds }}", "poke_interval": 30}},
        retries=2,
        classes={"wait": DATE_SENSOR},
    )
    assert type(operator) is DateTimeSensor
    assert (operator.task_id, operator.retries, operator.poke_interval) == ("run", 2, 30)
    assert render(operator).target_time == "2026-01-01"


@pytest.mark.parametrize(
    ("import_path", "arguments", "problem"),
    [
        ("no_such_module.Copy", {}, "No module named 'no_such_module'"),
        ("airflow.sdk.NoSuchOperator", {}, "NoSuchOperator"),
        ("datetime.date", {}, "It is not an Airflow operator: <class 'datetime.date'>"),
        ("json.dumps", {}, "It is not an Airflow operator: <function dumps"),
        (DATE_SENSOR, {}, "target_time"),
        (DATE_SENSOR, {"target_time": "x", "poke_intervall": 30}, "poke_intervall"),
    ],
)
def test_an_operator_that_cannot_be_created_is_an_error_that_says_where(
    import_path: str, arguments: dict[str, object], problem: str
) -> None:
    with pytest.raises(DagBuildError) as caught:
        create(AIRFLOW_OPERATOR, {"class": import_path, "arguments": arguments})
    for part in ('Task "run"', 'pipeline "orders"', f'"{import_path}"', problem):
        assert part in str(caught.value)


def test_a_class_outside_the_list_is_not_imported() -> None:
    with pytest.raises(DagBuildError, match="cannot use the operator class"):
        create(AIRFLOW_OPERATOR, {"class": DATE_SENSOR}, classes={})
