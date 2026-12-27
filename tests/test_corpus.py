"""Checks every invalid example in tests/corpus against the diagnostics that it records.

A case is a file, or a folder of files that are compiled together. A comment records each expected
diagnostic in the file it belongs to: `# expect: <code> <line>:<column> <path>`. Anything else that
is reported makes the case fail, which keeps errors that only follow from another one out.
"""

import re
from pathlib import Path

import pytest

from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.core.diagnostics import CODES, format_path

CORPUS = Path(__file__).parent / "corpus"
CASES = sorted(CORPUS.iterdir())
EXPECTATION = re.compile(r"^# expect: (.+)$", flags=re.MULTILINE)


def expected_in(case: Path) -> list[tuple[str, str]]:
    """Return the file and the text of each expectation of a case."""
    files = sorted(case.rglob("*.yaml")) if case.is_dir() else [case]
    return [
        (file.as_posix(), text)
        for file in files
        for text in EXPECTATION.findall(file.read_text(encoding="utf-8"))
    ]


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.stem)
def test_a_case_gives_exactly_the_recorded_diagnostics(case: Path) -> None:
    expected = expected_in(case)
    assert expected, "The case records no expectation."
    found = [
        (
            diagnostic.location.file,
            f"{diagnostic.code} {diagnostic.location.line}:{diagnostic.location.column} "
            f"{format_path(diagnostic.path)}".rstrip(),
        )
        for diagnostic in compile_pipelines([case]).diagnostics
    ]
    assert found == expected


def test_the_corpus_has_every_code_that_a_file_can_cause() -> None:
    codes = {text.split()[0] for case in CASES for _, text in expected_in(case)}
    # These two are about a path that is wrong, so no file can hold them.
    assert codes == CODES.keys() - {"DF001", "DF005"}
