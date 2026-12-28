"""Checks on finding and reading the project file."""

from pathlib import Path

import pytest

from dagfoundry.compiler.project import ProjectFinder
from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector

LOAD = "version: 1\ncallables:\n  load: sales.tasks:load\n"


def write(file: Path, content: str) -> None:
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(content, encoding="utf-8")


def names_for(file: Path) -> tuple[tuple[str, ...] | None, tuple[Diagnostic, ...]]:
    """Return the callable names that a pipeline file can use, and the problems found."""
    collector = DiagnosticCollector()
    callables = ProjectFinder(collector).project_of(file).callables
    return None if callables is None else callables.names(), collector.diagnostics


def test_a_project_file_registers_callables_without_importing_them(tmp_path: Path) -> None:
    write(tmp_path / "dagfoundry.yaml", LOAD)
    collector = DiagnosticCollector()
    callables = ProjectFinder(collector).project_of(tmp_path / "a.yaml").callables
    assert collector.diagnostics == ()
    # There is no module named "sales".
    assert callables is not None and callables.import_path("load") == "sales.tasks:load"


def test_the_closest_project_file_is_used(tmp_path: Path) -> None:
    write(tmp_path / "dagfoundry.yaml", LOAD)
    write(tmp_path / "pipelines/team/dagfoundry.yaml", LOAD.replace("load:", "clean:"))
    assert names_for(tmp_path / "pipelines/a.yaml") == (("load",), ())
    assert names_for(tmp_path / "pipelines/team/daily/a.yaml") == (("clean",), ())


def test_the_working_directory_does_not_change_the_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(tmp_path / "project/dagfoundry.yaml", LOAD)
    write(tmp_path / "elsewhere/dagfoundry.yaml", LOAD.replace("load:", "wrong:"))
    write(tmp_path / "project/pipelines/a.yaml", "")
    monkeypatch.chdir(tmp_path / "elsewhere")
    assert names_for(Path("../project/pipelines/a.yaml")) == (("load",), ())
    monkeypatch.chdir(tmp_path / "project/pipelines")
    assert names_for(Path("a.yaml")) == (("load",), ())


def test_without_a_project_file_there_are_no_callables(tmp_path: Path) -> None:
    assert names_for(tmp_path / "a.yaml") == ((), ())


def test_a_project_file_is_read_and_reported_once(tmp_path: Path) -> None:
    write(tmp_path / "dagfoundry.yaml", "version: 1\ncallable: {}\n")
    collector = DiagnosticCollector()
    finder = ProjectFinder(collector)
    assert finder.project_of(tmp_path / "a.yaml") is finder.project_of(tmp_path / "b/c.yaml")
    (diagnostic,) = collector.diagnostics
    assert (diagnostic.code, diagnostic.suggestion) == ("DF006", 'Did you mean "callables"?')


@pytest.mark.parametrize(
    ("content", "code", "line", "message"),
    [
        ("", "DF008", None, "The file is empty."),
        ("version: 1\ncallables: [\n", "DF002", 3, None),
        ("version: 2\n", "DF009", 1, "Schema version 2 is not supported."),
        ("callables: {}\n", "DF007", 1, 'Missing field "version".'),
        ("version: 1\ncallables: [load]\n", "DF008", 2, "Expected a mapping, found a list."),
        ("version: 1\ncallables: {load: 1}\n", "DF008", 2, "Expected a string, found an integer."),
        (
            "version: 1\ncallables:\n  ok: a:b\n  load: sales.tasks.load\n",
            "DF008",
            4,
            (
                'Import path "sales.tasks.load" of callable "load" must look like '
                '"package.module:function".'
            ),
        ),
    ],
)
def test_a_problem_in_a_project_file_is_located(
    tmp_path: Path, content: str, code: str, line: int | None, message: str | None
) -> None:
    write(tmp_path / "dagfoundry.yaml", content)
    names, (diagnostic,) = names_for(tmp_path / "a.yaml")
    # Not an empty list of names, which would make every use of a callable look wrong.
    assert names is None
    assert (diagnostic.code, diagnostic.location.line) == (code, line)
    assert message is None or diagnostic.message == message


def test_the_project_file_is_shown_like_the_pipeline_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(tmp_path / "dagfoundry.yaml", "")
    write(tmp_path / "pipelines/a.yaml", "")
    monkeypatch.chdir(tmp_path)
    assert names_for(Path("pipelines/a.yaml"))[1][0].location.file == "dagfoundry.yaml"
    absolute = (tmp_path / "dagfoundry.yaml").as_posix()
    assert names_for(tmp_path / "pipelines/a.yaml")[1][0].location.file == absolute
    monkeypatch.chdir(tmp_path / "pipelines")
    assert names_for(Path("a.yaml"))[1][0].location.file == absolute


def test_a_project_file_lists_the_operator_classes_that_are_allowed(tmp_path: Path) -> None:
    write(tmp_path / "open/dagfoundry.yaml", "version: 1\n")
    write(tmp_path / "none/dagfoundry.yaml", "version: 1\noperators: {}\n")
    write(tmp_path / "some/dagfoundry.yaml", "version: 1\noperators: {copy: acme.jobs.Copy}\n")
    collector = DiagnosticCollector()
    finder = ProjectFinder(collector)
    found = {
        folder: [
            finder.project_of(tmp_path / folder / "a.yaml").classes.import_path(written)
            for written in ("copy", "acme.jobs.Copy", "acme.jobs.Move")
        ]
        for folder in ("open", "none", "some")
    }
    assert collector.diagnostics == ()
    assert found == {
        "open": [None, "acme.jobs.Copy", "acme.jobs.Move"],
        "none": [None, None, None],
        "some": ["acme.jobs.Copy", "acme.jobs.Copy", None],
    }


@pytest.mark.parametrize(
    ("operators", "message"),
    [
        (
            "{copy: acme.jobs:Copy}",
            (
                'Import path "acme.jobs:Copy" of operator "copy" must look like '
                '"package.module.ClassName".'
            ),
        ),
        ("~", "Expected a mapping, found null."),
    ],
)
def test_a_problem_in_the_list_of_operator_classes_is_located(
    tmp_path: Path, operators: str, message: str
) -> None:
    write(tmp_path / "dagfoundry.yaml", f"version: 1\noperators: {operators}\n")
    names, (diagnostic,) = names_for(tmp_path / "a.yaml")
    assert names is None
    assert (diagnostic.code, diagnostic.location.line) == ("DF008", 2)
    assert diagnostic.message == message
