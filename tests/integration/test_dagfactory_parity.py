"""Checks that the reader resolves dag-factory files to the DAGs that dag-factory builds.

They need Airflow and dag-factory, but no scheduler or database. tests/migration/test_dagfactory.py
compares the merged configuration without either of them. Here the DAGs are real.
"""

import importlib
import inspect
import os
import re
import sys
from collections.abc import Iterator, Mapping
from datetime import date
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")
pytest.importorskip("dagfactory")

from airflow.sdk import DAG
from airflow.sdk.bases.decorator import DecoratedOperator
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.sdk.definitions.xcom_arg import PlainXComArg
from dagfactory import load_yaml_dags
from dagfactory.dagbuilder import DagBuilder
from dagfactory.utils import get_datetime

from dagfoundry.migration.dagfactory import DagFactoryDag, read_dag_factory
from dagfoundry.migration.plan import airflow_task_ids, find_dependencies

CORPUS = Path(__file__).parents[1] / "corpus/dagfactory"
FILES = sorted(
    path.relative_to(CORPUS).as_posix()
    for folder in ("airflow3", "rules")
    for path in (CORPUS / folder).rglob("*.yml")
    if path.name != "defaults.yml"
)
# The release 1.1.0 merges tasks by other rules than the reader. See docs/dag-factory.md.
HAS_RULES_OF_READER = hasattr(DagBuilder, "_normalise_inherited_task_configs")

# The reader leaves some values as they are written, on purpose. docs/dag-factory.md lists them.
# `realize`, the functions named `expected_` and `airflow_task_ids` do with them what dag-factory
# and Airflow do. Any other difference is a mistake in the reader.

# These pass the merge, but Airflow refuses them.
CANNOT_BE_BUILT = {
    "mapping_over_typed": "retry_delay is a mapping, and not a number or a timedelta"
}
# dag-factory adds this itself.
ADDED_TAG = "dagfactory"
# What a DAG has without a field in the file: its content, its place, what dag-factory adds, and
# what Airflow works out from other fields.
NOT_FROM_A_FIELD = {
    "dag_display_name",
    "doc_md",
    "fileloc",
    "has_on_failure_callback",
    "has_on_success_callback",
    "is_dagfactory_auto_generated",
    "relative_fileloc",
    "task_dict",
    "task_group",
    "timetable",
    "timezone",
}

# The modules that the files name.
MODULES = {
    "a.py": """\
import inspect
from airflow.sdk import BaseOperator
from airflow.timetables.simple import OnceTimetable

KNOWN = inspect.signature(BaseOperator.__init__).parameters

class B(BaseOperator):
    def __init__(self, **fields):
        super().__init__(**{name: value for name, value in fields.items() if name in KNOWN})

class C(B): ...

class Timetable(OnceTimetable):
    def __init__(self, *args, **fields):
        self.given = (args, fields)
""",
    "k.py": """\
class Part:
    def __init__(self, **fields):
        self.fields = fields

class Pod(Part): ...
""",
    "sample.py": """\
def some_number(): ...
def build_numbers_list(): ...
def double(number): ...
def multiply(a, b): ...
def double_with_label(number, label=False): ...
def read_params(params): ...
def add_days(ds, num_days): ...
""",
    "expand_tasks.py": """\
def make_list(): ...
def consume_value(expanded_param, fixed_param): ...
""",
    "print_hello.py": """\
def print_hello(): ...
def print_hello_from_callback(context): ...
""",
    "customized/operators/breakfast_operators.py": """\
from airflow.sdk import BaseOperator

class MakeBreadOperator(BaseOperator):
    def __init__(self, bread_type, **fields):
        super().__init__(**fields)

class MakeCoffeeOperator(BaseOperator):
    def __init__(self, coffee_type, **fields):
        super().__init__(**fields)
""",
}
CALLBACKS = (
    "on_execute_callback",
    "on_success_callback",
    "on_failure_callback",
    "on_retry_callback",
    "on_skipped_callback",
)
# What describes the place of a task in the DAG, and is compared on its own.
STRUCTURE = {"operator", "decorator", "dependencies", "task_group_name"}


@pytest.fixture(autouse=True)
def modules(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    for name, text in MODULES.items():
        file = tmp_path / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("CONFIG_ROOT_DIR", str(tmp_path))
    monkeypatch.setenv("SOME_FOLDER", "/some/folder")
    monkeypatch.setenv("SOME_PACKAGE", "a")
    before = set(sys.modules)
    yield
    for name in set(sys.modules) - before:
        if name.partition(".")[0] in {Path(file).parts[0].removesuffix(".py") for file in MODULES}:
            del sys.modules[name]


def build(file: str) -> dict[str, DAG]:
    found: dict[str, Any] = {}
    folder = CORPUS / Path(file).parts[0]
    load_yaml_dags(found, config_filepath=str(CORPUS / file), defaults_config_path=str(folder))
    return found


def read(file: str) -> dict[str, DagFactoryDag]:
    reading = read_dag_factory([CORPUS / Path(file).parts[0]])
    return {dag.dag_id: dag for dag in reading.dags if dag.file == CORPUS / file}


def merges_by_other_rules(file: str) -> bool:
    diagnostics = read_dag_factory([CORPUS / Path(file).parts[0]]).diagnostics
    return any(
        item.code == "DF402" and Path(item.location.file) == CORPUS / file for item in diagnostics
    )


# What the reader has, with the symbolic values worked out


def realize(value: Any) -> Any:
    if isinstance(value, str):
        return os.path.expandvars(value)
    if isinstance(value, list):
        return [realize(item) for item in value]
    if not isinstance(value, Mapping):
        return value
    if "__join__" in value:
        return "".join(map(str, realize(value["__join__"])))
    if value.get("__type__") == "builtins.list":
        return realize(value["items"])
    fields = {
        name: realize(item) for name, item in value.items() if name not in ("__type__", "__args__")
    }
    if "__type__" in value:
        module, _, name = value["__type__"].rpartition(".")
        kind = getattr(importlib.import_module(module), name)
        return kind(*realize(value.get("__args__", [])), **fields)
    return fields


def imported(path: str) -> dict[str, str]:
    return {"$import": path}


def output(name: str) -> dict[str, str]:
    return {"$output": name}


def expected_fields(config: Mapping[str, Any]) -> dict[str, Any]:
    """Work out the fields that a DAG, `default_args` and a task have in common."""
    fields: dict[str, Any] = realize(config)
    for name in ("python_callable", *CALLBACKS):
        if isinstance(fields.get(name), str):
            fields[name] = imported(fields[name])
        if f"{name}_name" in fields and f"{name}_file" in fields:
            module = Path(fields.pop(f"{name}_file")).stem
            fields[name] = imported(f"{module}.{fields.pop(f'{name}_name')}")
    for name in ("start_date", "end_date"):
        if fields.get(name) is not None:
            assert isinstance(fields[name], str | date)
            fields[name] = get_datetime(fields[name], fields.get("timezone", "UTC"))
    return fields


def expected_macros(macros: Mapping[str, Any]) -> dict[str, Any]:
    return {
        name: expected_macros(value)
        if isinstance(value, dict)
        else imported(value)
        if isinstance(value, str)
        else value
        for name, value in macros.items()
    }


def expected_mapped(values: Mapping[str, Any], *, is_flow: bool) -> dict[str, Any]:
    """Replace the texts that name the output of a task."""

    def one(value: Any) -> Any:
        if not isinstance(value, str):
            return value
        if is_flow:
            return output(value[1:]) if value.startswith("+") else value
        if value.endswith(".output"):
            return output(value.removesuffix(".output"))
        match = re.fullmatch(r"XcomArg\((.*)\)", value)
        return output(match[1]) if match else value

    return {name: one(value) for name, value in values.items()}


# What Airflow has


def shown(value: Any) -> Any:
    """Describe a value of a real DAG so that it can be compared with what the reader has."""
    if isinstance(value, PlainXComArg):
        assert value.key == "return_value"
        return output(value.operator.task_id)
    if inspect.isroutine(value):
        return imported(f"{value.__module__}.{value.__qualname__}")
    if isinstance(value, Mapping):
        return {name: shown(item) for name, item in value.items()}
    if isinstance(value, list | tuple):
        return [shown(item) for item in value]
    kind: Any = type(value)
    if kind.__eq__ is object.__eq__ and hasattr(value, "__dict__"):
        return {"$type": kind.__qualname__, **shown(vars(value))}
    return value


def same(left: Any, right: Any) -> bool:
    """Compare two values, and tell 1, 1.0 and True apart, which Python takes for equal."""
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(same(left[k], right[k]) for k in left)
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(map(same, left, right))
    return (
        bool(left == right)
        and isinstance(left, bool | int) == isinstance(right, bool | int)
        and isinstance(left, bool) == isinstance(right, bool)
    )


def differences(expected: Mapping[str, Any], actual: Mapping[str, Any]) -> dict[str, Any]:
    missing = "(missing)"
    return {
        name: {"reader": left, "dag-factory": right}
        for name in expected.keys() | actual.keys()
        if not same(
            left := shown(expected.get(name, missing)), right := shown(actual.get(name, missing))
        )
    }


# The comparison


def dag_differences(dag: DagFactoryDag, built: DAG) -> dict[str, Any]:
    config = {
        name: value for name, value in dag.config.items() if name not in ("tasks", "task_groups")
    }
    expected = expected_fields(config)
    expected["default_args"] = expected_fields(expected.pop("default_args"))
    expected["tags"] = {*expected.get("tags", []), ADDED_TAG}
    if "user_defined_macros" in expected:
        expected["user_defined_macros"] = expected_macros(expected["user_defined_macros"])
    actual = {name: getattr(built, name) for name in expected}
    actual["params"] = built.params.dump()
    expected.setdefault("params", {})
    # A field that the reader does not have must be the one of a DAG without any settings.
    bare = DAG(built.dag_id)
    for name in vars(bare).keys() - expected.keys():
        if not name.startswith("_") and name not in NOT_FROM_A_FIELD:
            expected[name], actual[name] = getattr(bare, name), getattr(built, name)
    return differences(expected, actual)


def task_differences(
    config: Mapping[str, Any], task: Mapping[str, Any], built: Any
) -> dict[str, Any]:
    is_flow = "operator" not in task
    default_args = expected_fields(config["default_args"])
    fields = {name: value for name, value in expected_fields(task).items() if name not in STRUCTURE}
    expand, partial = fields.pop("expand", {}), fields.pop("partial", {})
    found: dict[str, Any] = {}
    kind = built.operator_class if isinstance(built, MappedOperator) else type(built)
    if is_flow:
        if not issubclass(kind, DecoratedOperator):
            found["decorator"] = kind
    elif f"{kind.__module__}.{kind.__qualname__}" != realize(task["operator"]):
        found["operator"] = kind

    if isinstance(built, MappedOperator):
        given = dict(built.partial_kwargs)
        mapped: Any = built._get_specified_expand_input().value
        found |= differences(expected_mapped(expand, is_flow=is_flow), mapped)
        if is_flow:
            given["python_callable"] = getattr(built, "python_callable")  # noqa: B009
            fields["op_kwargs"] = expected_mapped(partial, is_flow=True)
        else:
            fields |= partial
        # Airflow fills in its own defaults here, so only the ones of the DAG can be compared.
        given = {name: value for name, value in given.items() if name in {*fields, *default_args}}
    else:
        assert not expand and not partial
        given = dict(built._BaseOperator__init_kwargs)
        for name in ("dag", "task_group", "task_id"):
            given.pop(name, None)
        if is_flow:
            for name in ("multiple_outputs", "op_args", "kwargs_to_upstream"):
                given.pop(name, None)
            function = fields.pop("python_callable")
            fields = {
                "python_callable": function,
                "op_kwargs": expected_mapped(fields, is_flow=True),
            }
    # Airflow adds the params of the DAG to those of each task.
    if "params" in given:
        own = {**(config.get("params") or {}), **fields.get("params", {})}
        fields["params"], given["params"] = own, dict(given["params"])
    # Which of these a task takes depends on its operator, but not their values.
    fields = {**{name: default_args[name] for name in default_args if name in given}, **fields}
    return found | differences(fields, given)


def ancestors(edges: Mapping[str, set[str]]) -> dict[str, set[str]]:
    def collect(name: str, found: set[str]) -> set[str]:
        for needed in edges[name] - found:
            found.add(needed)
            collect(needed, found)
        return found

    return {name: collect(name, set()) for name in edges}


@pytest.mark.parametrize("file", FILES)
def test_the_reader_agrees_with_the_dags_that_dag_factory_builds(file: str) -> None:
    if not HAS_RULES_OF_READER and merges_by_other_rules(file):
        pytest.skip("DF402 warns that this version of dag-factory merges the file differently")
    dags = read(file)
    if not HAS_RULES_OF_READER and dags.keys() & CANNOT_BE_BUILT.keys():
        pytest.skip("This version of dag-factory builds no DAG of a file if one of them fails")
    built = build(file)
    assert dags.keys() - built.keys() == dags.keys() & CANNOT_BE_BUILT.keys()
    assert built.keys() <= dags.keys()

    found: dict[str, Any] = {}
    for dag_id, real in built.items():
        dag = dags[dag_id]
        tasks: Any = dag.config["tasks"]
        ids = airflow_task_ids(dag.config)
        assert set(ids.values()) == set(real.task_ids)
        found[dag_id] = dag_differences(dag, real)
        for name, task in tasks.items():
            changes = task_differences(dag.config, task, real.get_task(ids[name]))
            found[f"{dag_id}.{name}"] = changes

        edges = {
            ids[name]: {ids[needed] for needed in all_needed}
            for name, all_needed in find_dependencies(dag.config).items()
        }
        real_edges = {task.task_id: set(task.upstream_task_ids) for task in real.tasks}
        if dag.config["task_groups"]:
            # The reader lets every task of a group wait for what the group needs. Airflow draws
            # these edges to the first tasks only. What comes before each task is the same.
            assert ancestors(edges) == ancestors(real_edges)
        else:
            assert edges == real_edges
    assert {name: changes for name, changes in found.items() if changes} == {}
