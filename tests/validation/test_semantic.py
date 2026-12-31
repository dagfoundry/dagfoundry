"""Checks on DAG IDs across files, and on tasks against the operation catalog."""

import io
from collections.abc import Collection
from itertools import permutations
from pathlib import Path

import pytest
from rich.console import Console

from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector, render_text
from dagfoundry.parsers.yaml import parse_yaml
from dagfoundry.registry.builtin import BUILTIN_OPERATIONS
from dagfoundry.registry.operations import (
    CallableRegistry,
    Operation,
    OperatorClasses,
    Parameter,
    ParameterType,
)
from dagfoundry.validation.schema import CheckedFile, check_pipeline_file
from dagfoundry.validation.semantic import check_duplicate_dag_ids, check_operations

ROOT = Path(__file__).parents[2]
PIPELINE = 'version: 1\npipeline: {name: a, schedule: null, start_date: "2026-01-01"}\n'
EVERY_OPERATION = (
    'Use "empty.run@1", "shell.run@1", "sql.execute@1", "python.call@1", "python.branch@1", '
    '"python.short_circuit@1", "dag.trigger@1", "dag.wait@1", "file.wait@1", '
    '"time.wait@1", "http.request@1", "http.wait@1", "kubernetes.pod@1" or "airflow.operator@1".'
)
TABLE_COPIES = (Operation("table.copy", 1), Operation("table.copy", 2), Operation("table.drop", 1))


def read(file: Path, content: str, collector: DiagnosticCollector) -> CheckedFile:
    file.write_text(content, encoding="utf-8")
    parsed = parse_yaml(file, collector)
    assert parsed is not None, collector.diagnostics
    checked = check_pipeline_file(parsed, collector)
    assert checked is not None, collector.diagnostics
    return checked


def check(
    folder: Path,
    content: str,
    catalog: Collection[Operation] = BUILTIN_OPERATIONS,
    classes: OperatorClasses | None = None,
) -> tuple[Diagnostic, ...]:
    """Check the operations in a file, with "clean_orders" as the only registered callable."""
    callables = CallableRegistry()
    callables.register("clean_orders", "project.tasks:clean_orders")
    collector = DiagnosticCollector()
    file = read(folder / "a.yaml", content, collector)
    check_operations(file, catalog, callables, collector, classes=classes)
    return collector.diagnostics


def summary(diagnostics: tuple[Diagnostic, ...]) -> list[tuple[str, int | None, str, str | None]]:
    return [(item.code, item.location.line, item.message, item.suggestion) for item in diagnostics]


def task(uses: str, *parameters: str) -> str:
    """Write a file with one task: `uses` is on line 5, and the parameters start on line 7."""
    lines = [f"    uses: {uses}", *(["    with:"] if parameters else [])]
    lines += [f"      {parameter}" for parameter in parameters]
    return "\n".join([f"{PIPELINE}tasks:\n  t:", *lines, ""])


def call(arguments: str) -> str:
    """Write a file with one task that passes these arguments, on line 8, to a valid callable."""
    return task("python.call@1", "callable: clean_orders", f"arguments: {arguments}")


def duplicates(folder: Path, names: dict[str, str]) -> set[tuple[Diagnostic, ...]]:
    """Check files with these DAG IDs in every order, and return each different result."""
    collector = DiagnosticCollector()
    files = [
        read(
            folder / file,
            f"version: 1\npipeline:\n  schedule: null\n  start_date: 2026-01-01\n  name: {name}\n"
            "tasks: {t: {uses: empty.run@1}}\n",
            collector,
        )
        for file, name in names.items()
    ]
    results = set()
    for ordered in permutations(files):
        collector = DiagnosticCollector()
        # An iterator, because the function accepts anything that can be read once.
        check_duplicate_dag_ids(iter(ordered), collector)
        results.add(collector.diagnostics)
    return results


def test_two_files_with_the_same_dag_id_are_both_shown(tmp_path: Path) -> None:
    ((diagnostic,),) = duplicates(tmp_path, {"a.yaml": "orders", "b.yaml": "orders"})
    assert diagnostic.code == "DF102"
    assert str(diagnostic.location) == f"{tmp_path.as_posix()}/b.yaml:5"
    assert diagnostic.location.column == 9
    assert diagnostic.path == ("pipeline", "name")
    assert diagnostic.message == 'DAG ID "orders" is repeated.'
    assert diagnostic.suggestion == "Give each pipeline its own name."
    (related,) = diagnostic.related
    assert (str(related.location), related.label) == (
        f"{tmp_path.as_posix()}/a.yaml:5",
        "first definition",
    )


def test_each_repeated_dag_id_is_reported_once_whatever_the_order(tmp_path: Path) -> None:
    names = {"a.yaml": "x", "b.yaml": "y", "c.yaml": "x", "d.yaml": "x", "e.yaml": "y"}
    (diagnostics,) = duplicates(tmp_path, names)
    found = [
        (
            Path(item.location.file).name,
            item.message,
            [(Path(other.location.file).name, other.label) for other in item.related],
        )
        for item in diagnostics
    ]
    assert found == [
        (
            "c.yaml",
            'DAG ID "x" is repeated.',
            [("a.yaml", "first definition"), ("d.yaml", "another definition")],
        ),
        ("e.yaml", 'DAG ID "y" is repeated.', [("b.yaml", "first definition")]),
    ]


def test_different_dag_ids_are_not_duplicates(tmp_path: Path) -> None:
    # Airflow tells IDs apart by case too.
    names = {"a.yaml": "orders", "b.yaml": "Orders", "c.yaml": "orders_2"}
    assert duplicates(tmp_path, names) == {()}


def test_a_dag_id_with_a_problem_is_not_compared(tmp_path: Path) -> None:
    collector = DiagnosticCollector()
    files = [
        read(tmp_path / file, "version: 1\npipeline: {name: not valid}\n", collector)
        for file in ("a.yaml", "b.yaml")
    ]
    collector = DiagnosticCollector()
    check_duplicate_dag_ids(files, collector)
    assert collector.diagnostics == ()


def test_the_customer_example_uses_the_catalog_correctly(tmp_path: Path) -> None:
    content = (ROOT / "examples/customer.yaml").read_text(encoding="utf-8")
    assert check(tmp_path, content) == ()


@pytest.mark.parametrize(
    "content",
    [
        task("empty.run@1"),
        task("python.call@1", "callable: clean_orders"),
        call("{from: a, to: [1, null]}"),
        call("{x: {from: a}}"),
        call("{x: {from: 1, output: 2, a: 3}}"),
    ],
)
def test_these_tasks_are_valid(tmp_path: Path, content: str) -> None:
    assert check(tmp_path, content) == ()


@pytest.mark.parametrize(
    ("uses", "message", "suggestion"),
    [
        ("shell.run", '"shell.run" is not a valid operation reference.', 'Write "shell.run@1".'),
        ("shell.run@", '"shell.run@" is not a valid operation reference.', 'Write "shell.run@1".'),
        (
            "shell.run@sha256:0123456789abcdef",
            '"shell.run@sha256:0123456789abcdef" is not a valid operation reference.',
            'Write "shell.run@1".',
        ),
        (
            "shell.rum",
            '"shell.rum" is not a valid operation reference.',
            'Did you mean "shell.run@1"?',
        ),
        ("bash", '"bash" is not a valid operation reference.', EVERY_OPERATION),
        ('""', '"" is not a valid operation reference.', EVERY_OPERATION),
        ("shell.rum@1", 'Unknown operation "shell.rum@1".', 'Did you mean "shell.run@1"?'),
        ("Shell.run@1", 'Unknown operation "Shell.run@1".', 'Did you mean "shell.run@1"?'),
        # Only the ending is the same, so "shell.run@1" is no correction.
        ("docker.run@1", 'Unknown operation "docker.run@1".', EVERY_OPERATION),
        ("shell.run@9", 'Operation "shell.run" has no version 9.', 'Use "shell.run@1".'),
    ],
)
def test_a_reference_to_no_operation_is_corrected(
    tmp_path: Path, uses: str, message: str, suggestion: str
) -> None:
    diagnostics = check(tmp_path, task(uses))
    assert summary(diagnostics) == [("DF301", 5, message, suggestion)]
    assert diagnostics[0].location.column == 11
    assert diagnostics[0].path == ("tasks", "t", "uses")


@pytest.mark.parametrize(
    ("uses", "suggestion"),
    [
        ("table.cpoy@1", 'Did you mean "table.copy@1"?'),
        ("table.cpoy@2", 'Did you mean "table.copy@2"?'),
        ("table.copy@v1", 'Write "table.copy@1".'),
        ("table.copy@3", 'Use "table.copy@1" or "table.copy@2".'),
    ],
)
def test_the_correction_takes_the_version_into_account(
    tmp_path: Path, uses: str, suggestion: str
) -> None:
    (diagnostic,) = check(tmp_path, task(uses), TABLE_COPIES)
    assert (diagnostic.code, diagnostic.suggestion) == ("DF301", suggestion)


def test_an_empty_catalog_has_nothing_to_suggest(tmp_path: Path) -> None:
    (diagnostic,) = check(tmp_path, task("shell.run@1"), ())
    assert (diagnostic.code, diagnostic.suggestion) == ("DF301", None)


@pytest.mark.parametrize(
    ("parameter", "suggestion"),
    [
        ("retry_count: 3", 'Use task-level "retries".'),
        ("max_retries: 3", 'Use task-level "retries".'),
        ("retries: 3", 'It belongs on the task, not under "with".'),
        ("execution_timeout: 1h", 'It belongs on the task, not under "with".'),
        ("needs: [a]", 'It belongs on the task, not under "with".'),
        ("uses: shell.run@1", 'It belongs on the task, not under "with".'),
        ("comand: echo", 'Did you mean "command"?'),
        ("timeout: 5", 'Use "command".'),
        ("with: {}", 'Use "command".'),
    ],
)
def test_an_unknown_parameter_is_corrected(tmp_path: Path, parameter: str, suggestion: str) -> None:
    diagnostics = check(tmp_path, task("shell.run@1", "command: echo", parameter))
    name = parameter.partition(":")[0]
    assert summary(diagnostics) == [("DF304", 8, f'Unknown parameter "{name}".', suggestion)]
    assert diagnostics[0].location.column == 7
    assert diagnostics[0].path == ("tasks", "t", "with", name)


def test_an_unknown_parameter_can_have_several_or_no_alternatives(tmp_path: Path) -> None:
    sql = task("sql.execute@1", "connection: c", "query: q", "autocommit: true")
    (diagnostic,) = check(tmp_path, sql)
    assert diagnostic.suggestion == 'Use "connection" or "query".'
    (diagnostic,) = check(tmp_path, task("empty.run@1", "command: echo"))
    assert diagnostic.suggestion == '"empty.run@1" takes no parameters.'


def test_the_output_matches_the_authoring_guide(tmp_path: Path) -> None:
    content = task("shell.run@1", "command: echo", "retry_count: 3").replace("  t:", "  pay:")
    output = io.StringIO()
    render_text(check(tmp_path, content), Console(file=output, width=80))
    code, message = output.getvalue().splitlines()[:2]
    assert code.endswith("a.yaml:8  tasks.pay.with.retry_count")
    guide = (ROOT / "docs/authoring.md").read_text(encoding="utf-8")
    assert message == '       Unknown parameter "retry_count". Use task-level "retries".'
    assert message in guide.splitlines()


def test_a_missing_parameter_is_located_at_with_or_at_the_task(tmp_path: Path) -> None:
    missing = 'Missing parameter "query".', 'Add it under "with".'
    diagnostics = check(tmp_path, task("sql.execute@1", "connection: c"))
    assert summary(diagnostics) == [("DF302", 6, *missing)]
    assert diagnostics[0].path == ("tasks", "t", "with", "query")
    no_connection = 'Missing parameter "connection".', 'Add it under "with".'
    diagnostics = check(tmp_path, task("sql.execute@1"))
    assert summary(diagnostics) == [("DF302", 4, *no_connection), ("DF302", 4, *missing)]


def test_a_misspelled_required_parameter_is_reported_once(tmp_path: Path) -> None:
    diagnostics = check(tmp_path, task("sql.execute@1", "conection: c"))
    assert summary(diagnostics) == [
        ("DF302", 6, 'Missing parameter "query".', 'Add it under "with".'),
        ("DF304", 7, 'Unknown parameter "conection".', 'Did you mean "connection"?'),
    ]


def test_a_misplaced_task_field_does_not_explain_a_missing_parameter(tmp_path: Path) -> None:
    # "retries" is close to "retrieve", but the suggestion does not mention it.
    fetch = Operation("web.fetch", 1, (Parameter("retrieve", ParameterType.STRING),))
    diagnostics = check(tmp_path, task("web.fetch@1", "retries: 3"), (fetch,))
    assert [item.code for item in diagnostics] == ["DF302", "DF304"]


@pytest.mark.parametrize(
    ("value", "message", "suggestion"),
    [
        ("42", "Expected a string, found an integer.", "Put quotes around it."),
        ("true", "Expected a string, found a boolean.", "Put quotes around it."),
        ("2026-01-01", "Expected a string, found a date.", "Put quotes around it."),
        ("[echo, a]", "Expected a string, found a list.", None),
        ("", "Expected a string, found null.", "Give it a value."),
    ],
)
def test_a_parameter_with_the_wrong_type_is_explained(
    tmp_path: Path, value: str, message: str, suggestion: str | None
) -> None:
    diagnostics = check(tmp_path, task("shell.run@1", f"command: {value}"))
    assert summary(diagnostics) == [("DF303", 7, message, suggestion)]
    assert diagnostics[0].location.column == (16 if value else 7)
    assert diagnostics[0].path == ("tasks", "t", "with", "command")


@pytest.mark.parametrize(
    ("arguments", "line", "message", "suggestion"),
    [
        ("5", 8, "Expected a mapping, found an integer.", None),
        (
            "{limit: .nan}",
            8,
            "Expected a JSON value, found a number that is not finite.",
            None,
        ),
        (
            "\n        since: 2026-01-01",
            9,
            "Expected a JSON value, found a date.",
            "Put quotes around it.",
        ),
        (
            "\n        days:\n          - 2026-01-01 02:00:00",
            10,
            "Expected a JSON value, found a date and time.",
            "Put quotes around it.",
        ),
    ],
)
def test_arguments_that_are_not_json_are_explained(
    tmp_path: Path, arguments: str, line: int, message: str, suggestion: str | None
) -> None:
    diagnostics = check(tmp_path, call(arguments))
    assert summary(diagnostics) == [("DF303", line, message, suggestion)]


@pytest.mark.parametrize(
    ("name", "message", "suggestion"),
    [
        (
            "clean_ordrs",
            'Callable "clean_ordrs" is not registered.',
            'Did you mean "clean_orders"?',
        ),
        ("send", 'Callable "send" is not registered.', "Register it in dagfoundry.yaml."),
    ],
)
def test_an_unregistered_callable_is_reported(
    tmp_path: Path, name: str, message: str, suggestion: str
) -> None:
    diagnostics = check(tmp_path, task("python.call@1", f"callable: {name}"))
    assert summary(diagnostics) == [("DF305", 7, message, suggestion)]
    assert diagnostics[0].location.column == 17


@pytest.mark.parametrize(
    ("content", "path"),
    [
        # Each of these would otherwise be a wrong type, a missing or an unknown parameter.
        (task("shell.run@1", "command: {from: a, output: b}"), ("command",)),
        (task("shell.run@1", "comand: {output: b, from: a}"), ("comand",)),
        (task("shell.run@1", "command: echo", "rows: {from: a, output: b}"), ("rows",)),
        (task("python.call@1", "callable: {from: a, output: b}"), ("callable",)),
        (task("shell.run@1", "command: {from: a}"), ("command",)),
        # An argument needs a name.
        (call("{from: a, output: b}"), ("arguments",)),
        # What is inside the reference is not checked either.
        (task("shell.run@1", "command: {from: 2026-01-01, output: {from: a}}"), ("command",)),
    ],
)
def test_an_output_reference_has_one_problem_where_none_is_accepted(
    tmp_path: Path, content: str, path: tuple[str | int, ...]
) -> None:
    (diagnostic,) = check(tmp_path, content)
    assert diagnostic.code == "DF306"
    assert diagnostic.message.endswith('@1" does not take an output here.')
    assert diagnostic.path == ("tasks", "t", "with", *path)
    # The reference itself, and not the parameter that holds it.
    lines = content.splitlines()
    location = diagnostic.location
    assert location.line is not None and location.column is not None
    assert lines[location.line - 1][location.column - 1] == "{"


def test_an_output_reference_does_not_hide_other_problems(tmp_path: Path) -> None:
    content = task("sql.execute@1", "query:", "  from: a", "  output: b", "limit: 5")
    assert [(item.code, item.location.line) for item in check(tmp_path, content)] == [
        ("DF302", 6),
        ("DF306", 7),
        ("DF304", 10),
    ]


def test_nothing_follows_from_a_problem_that_is_already_reported(tmp_path: Path) -> None:
    content = f"""{PIPELINE}tasks:
  no_operation: {{with: {{retry_count: 3}}}}
  unreadable_operation: {{uses: 5, with: {{retry_count: 3}}}}
  unknown_operation: {{uses: shell.rum@1, with: {{retry_count: 3}}}}
  unreadable_parameters: {{uses: shell.run@1, with: 5}}
  not_a_task: 5
"""
    assert [(item.code, item.location.line) for item in check(tmp_path, content)] == [
        ("DF007", 4),
        ("DF008", 5),
        ("DF301", 6),
        ("DF008", 7),
        ("DF008", 8),
    ]


def test_a_task_is_checked_although_another_part_of_it_has_a_problem(tmp_path: Path) -> None:
    content = (
        f"{PIPELINE}tasks:\n  t: {{uses: shell.rum@1, needs: 5}}\n  u.v: {{uses: shell.run@1}}\n"
    )
    assert [(item.code, item.location.line) for item in check(tmp_path, content)] == [
        ("DF301", 4),
        ("DF008", 4),
        ("DF008", 5),
        ("DF302", 5),
    ]


def test_callables_that_could_not_be_read_are_not_reported_as_unregistered(tmp_path: Path) -> None:
    content = task("python.call@1", "callable: load", "argument: {}")
    collector = DiagnosticCollector()
    file = read(tmp_path / "a.yaml", content, collector)
    check_operations(file, BUILTIN_OPERATIONS, None, collector)
    # Other mistakes in the same task are still found.
    assert [diagnostic.code for diagnostic in collector.diagnostics] == ["DF304"]


COPY = "acme.operators.copy.CopyOperator"


def test_any_operator_class_is_allowed_without_a_list(tmp_path: Path) -> None:
    # There is no package named "acme".
    content = task("airflow.operator@1", f"class: {COPY}", "arguments: {keys: [a, {b: 1.5}], n: ~}")
    assert check(tmp_path, content) == ()


@pytest.mark.parametrize(
    ("written", "suggestion"),
    [
        ("CopyOperator", 'Write it like "package.module.ClassName".'),
        ("acme.copy:CopyOperator", 'Write "acme.copy.CopyOperator".'),
        ("acme..CopyOperator", 'Write it like "package.module.ClassName".'),
        ("acme.class.CopyOperator", 'Write it like "package.module.ClassName".'),
        ("acme-jobs.CopyOperator", 'Write it like "package.module.ClassName".'),
    ],
)
def test_a_class_that_is_no_import_path_is_an_error(
    tmp_path: Path, written: str, suggestion: str
) -> None:
    diagnostics = check(tmp_path, task("airflow.operator@1", f'class: "{written}"'))
    message = f'"{written}" is not the import path of a class.'
    assert summary(diagnostics) == [("DF303", 7, message, suggestion)]


@pytest.mark.parametrize("written", ["copy", COPY])
def test_a_listed_class_is_allowed_by_name_and_by_import_path(tmp_path: Path, written: str) -> None:
    content = task("airflow.operator@1", f"class: {written}")
    assert check(tmp_path, content, classes=OperatorClasses({"copy": COPY})) == ()


@pytest.mark.parametrize(
    ("listed", "written", "suggestion"),
    [
        ({"copy": COPY}, "copyy", 'Did you mean "copy"?'),
        ({"copy": COPY}, "acme.operators.copy.CopyOperatr", f'Did you mean "{COPY}"?'),
        ({"copy": COPY}, "other.Thing", 'List it under "operators" in dagfoundry.yaml.'),
        ({}, COPY, 'List it under "operators" in dagfoundry.yaml.'),
    ],
)
def test_a_class_that_the_project_does_not_list_is_an_error(
    tmp_path: Path, listed: dict[str, str], written: str, suggestion: str
) -> None:
    content = task("airflow.operator@1", f"class: {written}")
    diagnostics = check(tmp_path, content, classes=OperatorClasses(listed))
    message = f'Operator class "{written}" is not listed.'
    assert summary(diagnostics) == [("DF307", 7, message, suggestion)]


def test_the_arguments_of_an_operator_are_plain_values_that_dagfoundry_does_not_set(
    tmp_path: Path,
) -> None:
    content = task(
        "airflow.operator@1",
        f"class: {COPY}",
        "arguments:",
        "  task_id: other",
        "  retries: 3",
        "  dag: ~",
        "  day: 2026-01-01",
        "  retry_delay: 300",
    )
    assert summary(check(tmp_path, content)) == [
        (
            "DF304",
            9,
            'DagFoundry sets the argument "task_id" itself.',
            'Remove it. The key under "tasks" is the task ID.',
        ),
        (
            "DF304",
            10,
            'DagFoundry sets the argument "retries" itself.',
            'Use task-level "retries".',
        ),
        ("DF304", 11, 'DagFoundry sets the argument "dag" itself.', "Remove it."),
        ("DF303", 12, "Expected a JSON value, found a date.", "Put quotes around it."),
        (
            "DF304",
            13,
            'DagFoundry sets the argument "retry_delay" itself.',
            'Use task-level "retry_delay".',
        ),
    ]


def test_an_operator_without_a_class_is_an_error(tmp_path: Path) -> None:
    diagnostics = check(tmp_path, task("airflow.operator@1", "arguments: {}"))
    assert [(item.code, item.message) for item in diagnostics] == [
        ("DF302", 'Missing parameter "class".')
    ]
