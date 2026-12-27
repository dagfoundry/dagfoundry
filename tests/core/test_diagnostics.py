"""Checks on the diagnostic model, the code table and both output formats."""

import io
import itertools
import json
import os
import re
import subprocess
import sys
from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest
from rich.console import Console

import dagfoundry
from dagfoundry.core.diagnostics import (
    CODES,
    Diagnostic,
    DiagnosticCollector,
    LogicalPath,
    RelatedLocation,
    Severity,
    SourceLocation,
    format_path,
    render_json,
    render_text,
    sort_diagnostics,
)

SOURCE_FOLDER = Path(dagfoundry.__file__).parent
DOCS_PAGE = Path(__file__).parents[2] / "docs" / "diagnostics.md"

UNKNOWN_TASK = Diagnostic(
    code="DF101",
    location=SourceLocation("customer.yaml", 21, 13),
    path=("tasks", "transform", "needs", 0),
    message='Unknown task "extractt".',
    suggestion='Did you mean "extract"?',
)
CYCLE = Diagnostic(
    code="DF203",
    location=SourceLocation("orders.yaml", 48, 5),
    path=("tasks", "load", "needs"),
    message="Dependency cycle: extract → transform → load → extract",
    related=(
        RelatedLocation(SourceLocation("orders.yaml", 12, 13), "extract needs load"),
        RelatedLocation(SourceLocation("orders.yaml", 30, 13), "transform needs extract"),
    ),
)
UNKNOWN_PARAMETER = Diagnostic(
    code="DF304",
    location=SourceLocation("payment.yaml", 21, 7),
    path=("tasks", "pay", "with", "retry_count"),
    message='Unknown parameter "retry_count".',
    suggestion='Use task-level "retries".',
)


def problem(
    file: str = "a.yaml",
    line: int | None = None,
    column: int | None = None,
    *,
    code: str = "DF101",
    path: LogicalPath = (),
    message: str = "Broken.",
    severity: Severity = Severity.ERROR,
) -> Diagnostic:
    """Build a diagnostic from the fields a test cares about."""
    return Diagnostic(
        code=code,
        location=SourceLocation(file, line, column),
        path=path,
        message=message,
        severity=severity,
    )


def text_of(*diagnostics: Diagnostic) -> str:
    """Render to a file, which is not a terminal and has Rich's default width of 80."""
    output = io.StringIO()
    render_text(diagnostics, Console(file=output))
    return output.getvalue()


def test_diagnostic_is_an_immutable_error_by_default() -> None:
    assert UNKNOWN_TASK.severity is Severity.ERROR
    with pytest.raises(FrozenInstanceError):
        UNKNOWN_TASK.message = "changed"  # type: ignore[misc]


def test_unregistered_code_is_rejected() -> None:
    with pytest.raises(ValueError, match='"DF999" is not registered'):
        problem(code="DF999")


@pytest.mark.parametrize(("line", "column"), [(0, 1), (1, 0), (None, 1)])
def test_location_rejects_positions_that_do_not_exist(line: int | None, column: int) -> None:
    with pytest.raises(ValueError):
        SourceLocation("a.yaml", line, column)


def test_collector_keeps_every_diagnostic_and_orders_them() -> None:
    collector = DiagnosticCollector()
    for diagnostic in (UNKNOWN_PARAMETER, CYCLE, UNKNOWN_TASK, CYCLE):
        collector.add(diagnostic)
    assert collector.diagnostics == (UNKNOWN_TASK, CYCLE, CYCLE, UNKNOWN_PARAMETER)


def test_order_is_file_then_line_then_column_then_code() -> None:
    expected = (
        problem("a.yaml", code="DF304"),
        problem("a.yaml", 2, code="DF304"),
        problem("a.yaml", 2, 1, code="DF304"),
        problem("a.yaml", 2, 9, code="DF101"),
        problem("a.yaml", 2, 9, code="DF203"),
        problem("a.yaml", 10, 1, code="DF101"),
        problem("b.yaml", 1, 1, code="DF101"),
    )
    assert sort_diagnostics(reversed(expected)) == expected


def test_order_does_not_depend_on_the_order_of_arrival() -> None:
    # The same file, position and code, so only the remaining fields can separate them.
    tied = (
        problem(path=("tasks", 0)),
        problem(path=("tasks", "a")),
        problem(message="Another message."),
        problem(severity=Severity.WARNING),
    )
    assert len({sort_diagnostics(order) for order in itertools.permutations(tied)}) == 1


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ((), ""),
        (("tasks", "transform", "needs", 0), "tasks.transform.needs[0]"),
        (("tasks", "0"), "tasks.0"),
        (("tasks", "données", "dry-run"), "tasks.données.dry-run"),
        (("tasks", "a.b", "needs"), 'tasks["a.b"].needs'),
        (("tasks", "needs[0]"), 'tasks["needs[0]"]'),
        (("a.b", "c"), '["a.b"].c'),
        (("tasks", 'say "hi"'), r'tasks["say \"hi\""]'),
        (("tasks", ""), 'tasks[""]'),
    ],
)
def test_format_path(path: LogicalPath, expected: str) -> None:
    assert format_path(path) == expected


def codes_in(folder: Path) -> set[str]:
    """Find every diagnostic code written in the Python files of a folder."""
    return {
        code
        for file in folder.rglob("*.py")
        for code in re.findall(r"\bDF\d+\b", file.read_text(encoding="utf-8"))
    }


def test_every_code_in_the_source_is_registered() -> None:
    # The table is part of the source, so an empty scan fails too.
    assert codes_in(SOURCE_FOLDER) == set(CODES)


def test_docs_list_the_registered_codes() -> None:
    page = DOCS_PAGE.read_text(encoding="utf-8")
    rows = re.findall(r"^\| (DF\d{3}) \| ([^|]+) \|", page, flags=re.MULTILINE)
    assert rows == sorted(CODES.items())


def test_text_output() -> None:
    assert text_of(CYCLE, UNKNOWN_PARAMETER, UNKNOWN_TASK) == (
        "DF101  customer.yaml:21  tasks.transform.needs[0]\n"
        '       Unknown task "extractt". Did you mean "extract"?\n'
        "DF203  orders.yaml:48  tasks.load.needs\n"
        "       Dependency cycle: extract → transform → load → extract\n"
        "       orders.yaml:12  extract needs load\n"
        "       orders.yaml:30  transform needs extract\n"
        "DF304  payment.yaml:21  tasks.pay.with.retry_count\n"
        '       Unknown parameter "retry_count". Use task-level "retries".\n'
        "3 errors in 3 files.\n"
    )


def test_text_output_for_a_whole_file_warning() -> None:
    assert text_of(problem(severity=Severity.WARNING)) == (
        "DF101  a.yaml\n       Warning: Broken.\n1 warning in 1 file.\n"
    )


@pytest.mark.parametrize(
    ("diagnostics", "summary"),
    [
        ([], "No errors."),
        ([problem()], "1 error in 1 file."),
        ([problem(), problem()], "2 errors in 1 file."),
        (
            [problem(), problem("b.yaml", severity=Severity.WARNING)],
            "1 error and 1 warning in 2 files.",
        ),
    ],
)
def test_text_summary(diagnostics: list[Diagnostic], summary: str) -> None:
    assert text_of(*diagnostics).splitlines()[-1] == summary


def test_text_from_the_input_is_not_markup_and_is_not_wrapped() -> None:
    message = "Unknown task [red]x[/red] [0] [/] :warning: " + "long " * 40 + "end."
    output = text_of(problem("dir [bold]/a.yaml", 1, path=("tasks", "[red]"), message=message))
    assert output.splitlines()[:2] == [
        'DF101  dir [bold]/a.yaml:1  tasks["[red]"]',
        f"       {message}",
    ]


def test_the_summary_line_can_end_with_a_note() -> None:
    output = io.StringIO()
    render_text([], Console(file=output), "Something was not checked.")
    assert output.getvalue() == "No errors. Something was not checked.\n"


def test_control_characters_are_escaped_in_text() -> None:
    output = text_of(problem(message='Unknown task "\x1b[31m\x9b0m\r\nDF203\t".'))
    assert r'Unknown task "\x1b[31m\x9b0m\r\nDF203\t".' in output


def test_a_terminal_gets_colour() -> None:
    output = io.StringIO()
    console = Console(
        file=output, force_terminal=True, color_system="standard", legacy_windows=False, _environ={}
    )
    render_text([problem(), problem(severity=Severity.WARNING)], console)
    assert "\x1b[1;31mDF101\x1b[0m  a.yaml\n" in output.getvalue()
    assert "\x1b[1;33mDF101\x1b[0m  a.yaml\n" in output.getvalue()


def test_text_survives_an_output_that_cannot_encode_it() -> None:
    # Python on Windows writes to a pipe in a legacy code page that has no arrow.
    raw = io.BytesIO()
    output = io.TextIOWrapper(raw, encoding="cp1252", newline="")
    render_text([CYCLE], Console(file=output))
    output.flush()
    assert rb"Dependency cycle: extract \u2192 transform" in raw.getvalue()


def test_json_output() -> None:
    warning = problem("données.yaml", severity=Severity.WARNING)
    output = render_json([warning, CYCLE, UNKNOWN_TASK])
    assert json.loads(output) == {
        "summary": {"errors": 2, "warnings": 1, "files": 3, "airflow_checked": False},
        "diagnostics": [
            {
                "code": "DF101",
                "severity": "error",
                "file": "customer.yaml",
                "line": 21,
                "column": 13,
                "path": ["tasks", "transform", "needs", 0],
                "message": 'Unknown task "extractt".',
                "suggestion": 'Did you mean "extract"?',
                "related": [],
            },
            {
                "code": "DF101",
                "severity": "warning",
                "file": "données.yaml",
                "line": None,
                "column": None,
                "path": [],
                "message": "Broken.",
                "suggestion": None,
                "related": [],
            },
            {
                "code": "DF203",
                "severity": "error",
                "file": "orders.yaml",
                "line": 48,
                "column": 5,
                "path": ["tasks", "load", "needs"],
                "message": "Dependency cycle: extract → transform → load → extract",
                "suggestion": None,
                "related": [
                    {
                        "file": "orders.yaml",
                        "line": 12,
                        "column": 13,
                        "label": "extract needs load",
                    },
                    {
                        "file": "orders.yaml",
                        "line": 30,
                        "column": 13,
                        "label": "transform needs extract",
                    },
                ],
            },
        ],
    }
    assert "extract → transform" in output
    assert "données.yaml" in output


def test_json_can_always_be_written_as_utf_8() -> None:
    diagnostic = problem(message="Unknown task \ud800.")
    output = render_json([diagnostic])
    output.encode("utf-8")
    assert json.loads(output)["diagnostics"][0]["message"] == diagnostic.message


# A set of strings changes its order with the hash seed, so this fails if any order leaks through.
RENDER_FROM_A_SET = """
import sys

from dagfoundry.core.diagnostics import Diagnostic, SourceLocation, render_json

found = {
    Diagnostic(code="DF101", location=SourceLocation("a.yaml"), message=f"Unknown task {name}.")
    for name in ("extract", "transform", "load", "données", "publish")
}
sys.stdout.buffer.write(render_json(found).encode("utf-8"))
"""


def test_json_is_identical_across_runs() -> None:
    outputs = {
        subprocess.run(
            [sys.executable, "-c", RENDER_FROM_A_SET],
            check=True,
            capture_output=True,
            env={**os.environ, "PYTHONHASHSEED": seed},
        ).stdout
        for seed in ("1", "2")
    }
    assert len(outputs) == 1
