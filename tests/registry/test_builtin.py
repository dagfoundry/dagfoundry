"""Checks on the built-in operations, with values read by the YAML parser the project uses."""

import importlib.util
import sys
from pathlib import Path
from typing import Any

import pytest
from ruamel.yaml import YAML

from dagfoundry.registry.builtin import (
    BUILTIN_OPERATIONS,
    DAG_TRIGGER,
    DAG_WAIT,
    EMPTY,
    PYTHON_BRANCH,
    PYTHON_CALLABLE,
    PYTHON_SHORT_CIRCUIT,
    SHELL,
    SQL,
)
from dagfoundry.registry.operations import (
    CallableRegistry,
    Operation,
    ParameterProblem,
    ParameterProblemKind,
    check_parameters,
    find_operation,
)

EXAMPLES = Path(__file__).parents[2] / "examples"


def registered(*names: str) -> CallableRegistry:
    callables = CallableRegistry()
    for name in names:
        callables.register(name, f"customer_pipeline.tasks:{name}")
    return callables


def check(operation: Operation, text: str) -> tuple[ParameterProblem, ...]:
    """Check the YAML text of a `with` mapping, with one callable registered."""
    return check_parameters(operation, YAML().load(text), registered("clean_orders"))


def wrong_type(path: tuple[str | int, ...], expected: str, found: str) -> ParameterProblem:
    return ParameterProblem(ParameterProblemKind.WRONG_TYPE, path, expected=expected, found=found)


def missing(name: str) -> ParameterProblem:
    return ParameterProblem(ParameterProblemKind.MISSING_PARAMETER, (name,))


def test_the_catalog_lists_the_built_in_operations() -> None:
    assert [operation.reference for operation in BUILTIN_OPERATIONS] == [
        "empty.run@1",
        "shell.run@1",
        "sql.execute@1",
        "python.call@1",
        "python.branch@1",
        "python.short_circuit@1",
        "dag.trigger@1",
        "dag.wait@1",
        "file.wait@1",
        "time.wait@1",
        "http.request@1",
        "http.wait@1",
        "kubernetes.pod@1",
        "airflow.operator@1",
    ]


def test_the_documentation_has_every_parameter() -> None:
    text = (EXAMPLES.parent / "docs/operations.md").read_text(encoding="utf-8")
    rows = [line.split(" | ") for line in text.splitlines() if line.startswith("| `")]
    documented = {(row[0].strip("| `"), row[1].strip("`")): row[3] for row in rows if len(row) == 5}
    assert documented == {
        (operation.reference, parameter.name): "Yes" if parameter.required else "No"
        for operation in BUILTIN_OPERATIONS
        for parameter in operation.parameters
    }
    for operation in BUILTIN_OPERATIONS:
        if operation.provider is not None:
            assert f"`{operation.provider.requirement}`" in text


def test_the_customer_example_is_valid() -> None:
    tasks: dict[str, Any] = YAML().load(EXAMPLES / "customer.yaml")["tasks"]
    assert tasks
    for task in tasks.values():
        operation = find_operation(task["uses"], BUILTIN_OPERATIONS)
        assert isinstance(operation, Operation)
        assert check_parameters(operation, task["with"], CallableRegistry()) == ()


@pytest.mark.parametrize(
    ("operation", "text"),
    [
        (EMPTY, "{}"),
        (SHELL, "command: python transform.py"),
        (SHELL, "command: '42'"),
        (SHELL, "command: |\n  set -e\n  python transform.py\n"),
        (SQL, "{connection: postgres_default, query: SELECT 1}"),
        (SQL, "{connection: postgres_default, query: sql/no_such_file.sql}"),
        (PYTHON_CALLABLE, "callable: clean_orders"),
        (PYTHON_CALLABLE, "{callable: clean_orders, arguments: {}}"),
        (PYTHON_BRANCH, "{callable: clean_orders, choices: [a, b]}"),
        (PYTHON_SHORT_CIRCUIT, "{callable: clean_orders, arguments: {a: 1}}"),
        (DAG_TRIGGER, "{dag: b, conf: {a: [1]}, wait_for_completion: false}"),
        (DAG_WAIT, "{dag: b, task: g.a, offset: 1h30m, timeout: PT1H}"),
    ],
)
def test_correct_parameters_have_no_problems(operation: Operation, text: str) -> None:
    assert check(operation, text) == ()


@pytest.mark.parametrize(
    ("operation", "problems"),
    [
        (EMPTY, ()),
        (SHELL, (missing("command"),)),
        (SQL, (missing("connection"), missing("query"))),
        (PYTHON_CALLABLE, (missing("callable"),)),
        (PYTHON_BRANCH, (missing("callable"), missing("choices"))),
        (PYTHON_SHORT_CIRCUIT, (missing("callable"),)),
        (DAG_TRIGGER, (missing("dag"),)),
        (DAG_WAIT, (missing("dag"),)),
    ],
)
def test_every_missing_required_parameter_is_reported(
    operation: Operation, problems: tuple[ParameterProblem, ...]
) -> None:
    assert check(operation, "{}") == problems


@pytest.mark.parametrize(
    ("operation", "known_names"),
    [
        (EMPTY, ()),
        (SHELL, ("command",)),
        (SQL, ("connection", "query")),
        (PYTHON_CALLABLE, ("callable", "arguments")),
    ],
)
def test_an_unknown_parameter_is_reported_with_the_known_ones(
    operation: Operation, known_names: tuple[str, ...]
) -> None:
    problem = ParameterProblem(
        ParameterProblemKind.UNKNOWN_PARAMETER, ("retry_count",), known_names=known_names
    )
    assert check(operation, "retry_count: 3")[0] == problem


@pytest.mark.parametrize(
    ("value", "found"),
    [
        ("42", "integer"),
        ("4.2", "number"),
        ("true", "boolean"),
        ("null", "null"),
        ("", "null"),
        ("2026-01-01", "date"),
        ("2026-01-01 02:00:00", "date and time"),
        ("[python, transform.py]", "list"),
        ("{run: python transform.py}", "mapping"),
        ("!!binary aGk=", "bytes"),
    ],
)
def test_only_a_string_is_a_string(value: str, found: str) -> None:
    assert check(SHELL, f"command: {value}") == (wrong_type(("command",), "string", found),)


def test_all_problems_are_reported_together() -> None:
    text = """
        conection: postgres_default
        1: first
        query: 42
    """
    assert check(SQL, text) == (
        ParameterProblem(
            ParameterProblemKind.UNKNOWN_PARAMETER,
            ("conection",),
            known_names=("connection", "query"),
        ),
        wrong_type((), "string key", "integer key 1"),
        wrong_type(("query",), "string", "integer"),
        missing("connection"),
    )


def test_an_unregistered_callable_is_reported_with_the_registered_ones() -> None:
    assert check(PYTHON_CALLABLE, "callable: clean_ordrs") == (
        ParameterProblem(
            ParameterProblemKind.UNREGISTERED_CALLABLE,
            ("callable",),
            found="clean_ordrs",
            known_names=("clean_orders",),
        ),
    )


def test_an_import_path_does_not_stand_in_for_a_registered_name() -> None:
    (problem,) = check(PYTHON_CALLABLE, "callable: customer_pipeline.tasks:clean_orders")
    assert problem.kind is ParameterProblemKind.UNREGISTERED_CALLABLE


def test_a_callable_that_is_not_a_string_is_a_wrong_type() -> None:
    assert check(PYTHON_CALLABLE, "callable: [clean_orders]") == (
        wrong_type(("callable",), "callable name", "list"),
    )


def test_checking_a_python_task_does_not_import_its_module(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = "module_that_offline_checks_must_not_import"
    marker = tmp_path / "imported"
    source = f"from pathlib import Path\nPath({str(marker)!r}).touch()\ndef clean(): pass\n"
    (tmp_path / f"{module}.py").write_text(source, encoding="utf-8")
    monkeypatch.syspath_prepend(tmp_path)

    callables = CallableRegistry()
    callables.register("clean", f"{module}:clean")
    assert check_parameters(PYTHON_CALLABLE, {"callable": "clean"}, callables) == ()
    assert module not in sys.modules
    assert not marker.exists()

    # The checks above mean nothing unless the module can be imported and leaves its mark.
    spec = importlib.util.find_spec(module)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(importlib.util.module_from_spec(spec))
    assert marker.exists()


def test_arguments_accept_every_json_value() -> None:
    text = """
        callable: clean_orders
        arguments:
          text: "2026-01-01"
          block: |
            two
            lines
          integer: 1_000
          number: 1.50
          flag: &flag true
          same_flag: *flag
          nothing: null
          empty: [{}, []]
          rows: &rows [{id: 1, tags: [a, b]}]
          # Using an anchor twice is not a loop.
          same_rows: [*rows, *rows]
    """
    assert check(PYTHON_CALLABLE, text) == ()


@pytest.mark.parametrize(
    ("value", "path", "expected", "found"),
    [
        ("2026-01-01", (), "JSON value", "date"),
        ("2026-01-01 02:00:00", (), "JSON value", "date and time"),
        (".nan", (), "JSON value", "number that is not finite"),
        ("-.inf", (), "JSON value", "number that is not finite"),
        ("1e400", (), "JSON value", "number that is not finite"),
        ("!!binary aGk=", (), "JSON value", "bytes"),
        ("!!set {a, b}", (), "JSON value", "CommentedSet"),
        ("!custom text", (), "JSON value", "TaggedScalar"),
        ("[a, {b: [0, .nan]}]", (1, "b", 1), "JSON value", "number that is not finite"),
        ("{1: a}", (), "string key", "integer key 1"),
        ("{true: a}", (), "string key", "boolean key True"),
        ("[{2026-01-01: a}]", (0,), "string key", "date key 2026-01-01"),
    ],
)
def test_arguments_refuse_what_json_cannot_hold(
    value: str, path: tuple[str | int, ...], expected: str, found: str
) -> None:
    text = f"callable: clean_orders\narguments:\n  value: {value}\n"
    assert check(PYTHON_CALLABLE, text) == (
        wrong_type(("arguments", "value", *path), expected, found),
    )


def test_a_loop_in_a_mapping_subclass_is_reported() -> None:
    text = "&task\ncallable: clean_orders\narguments:\n  again: *task\n"
    assert check(PYTHON_CALLABLE, text) == (
        wrong_type(
            ("arguments", "again", "arguments"), "JSON value", "mapping that contains itself"
        ),
    )


def test_every_loop_is_reported() -> None:
    # The round-trip loader reads these nested loops as null, so this uses the safe loader.
    text = """
        callable: clean_orders
        arguments: &all
          again: *all
          rows: &rows [1, [*rows]]
    """
    values = YAML(typ="safe").load(text)
    assert check_parameters(PYTHON_CALLABLE, values, registered("clean_orders")) == (
        wrong_type(("arguments", "again"), "JSON value", "mapping that contains itself"),
        wrong_type(("arguments", "rows", 1, 0), "JSON value", "list that contains itself"),
    )


def test_every_bad_argument_is_reported() -> None:
    text = "{callable: clean_orders, arguments: {a: .inf, 2: b, c: [2026-01-01, ok, .nan]}}"
    assert check(PYTHON_CALLABLE, text) == (
        wrong_type(("arguments", "a"), "JSON value", "number that is not finite"),
        wrong_type(("arguments",), "string key", "integer key 2"),
        wrong_type(("arguments", "c", 0), "JSON value", "date"),
        wrong_type(("arguments", "c", 2), "JSON value", "number that is not finite"),
    )


@pytest.mark.parametrize(
    ("value", "found"), [("[a, b]", "list"), ("null", "null"), ("text", "string")]
)
def test_arguments_must_be_a_mapping(value: str, found: str) -> None:
    text = f"{{callable: clean_orders, arguments: {value}}}"
    assert check(PYTHON_CALLABLE, text) == (wrong_type(("arguments",), "mapping", found),)
