"""Checks every invalid example in tests/corpus against the diagnostics that it records.

A case is a file, or a folder of files that are compiled together. A comment records each expected
diagnostic in the file it belongs to: `# expect: <code> <line>:<column> <path>`. Anything else that
is reported makes the case fail, which keeps errors that only follow from another one out.

The files in tests/corpus/dagfactory are written for dag-factory, and its README describes them.
"""

import re
from collections.abc import Iterable
from pathlib import Path

import pytest

from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.core.diagnostics import CODES, Diagnostic, format_path
from dagfoundry.migration.dagfactory import read_dag_factory

CORPUS = Path(__file__).parent / "corpus"
DAG_FACTORY = CORPUS / "dagfactory"
CASES = sorted(set(CORPUS.iterdir()) - {DAG_FACTORY})
DAG_FACTORY_CASES = [DAG_FACTORY / "mistakes", DAG_FACTORY / "seeded"]
EXPECTATION = re.compile(r"^# expect: (.+)$", flags=re.MULTILINE)


def expected_in(case: Path) -> list[tuple[str, str]]:
    """Return the file and the text of each expectation of a case."""
    files = sorted(case.rglob("*.y*ml")) if case.is_dir() else [case]
    return [
        (file.as_posix(), text)
        for file in files
        for text in EXPECTATION.findall(file.read_text(encoding="utf-8"))
    ]


def describe(diagnostics: Iterable[Diagnostic]) -> list[tuple[str, str]]:
    return [
        (
            diagnostic.location.file,
            f"{diagnostic.code} {diagnostic.location.line}:{diagnostic.location.column} "
            f"{format_path(diagnostic.path)}".rstrip(),
        )
        for diagnostic in diagnostics
    ]


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.stem)
def test_a_case_gives_exactly_the_recorded_diagnostics(case: Path) -> None:
    expected = expected_in(case)
    assert expected, "The case records no expectation."
    assert describe(compile_pipelines([case]).diagnostics) == expected


@pytest.mark.parametrize("case", DAG_FACTORY_CASES, ids=lambda case: case.stem)
def test_a_dag_factory_case_gives_exactly_the_recorded_diagnostics(case: Path) -> None:
    expected = expected_in(case)
    assert expected, "The case records no expectation."
    assert describe(read_dag_factory([case]).diagnostics) == expected


def test_the_corpus_has_every_code_that_a_file_can_cause() -> None:
    cases = (*CASES, *DAG_FACTORY_CASES)
    codes = {text.split()[0] for case in cases for _, text in expected_in(case)}
    # These two are about a path that is wrong, so no file can hold them.
    assert codes == CODES.keys() - {"DF001", "DF005"}
