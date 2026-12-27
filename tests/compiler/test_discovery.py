"""Checks on which files are found, and in what order."""

import itertools
import os
from pathlib import Path

import pytest

from dagfoundry.compiler.discovery import discover_files
from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector


@pytest.fixture(autouse=True)
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Work in an empty folder, so that tests can use the relative paths a user would type."""
    monkeypatch.chdir(tmp_path)
    return tmp_path


def create(*files: str) -> None:
    for file in files:
        Path(file).parent.mkdir(parents=True, exist_ok=True)
        Path(file).touch()


def discover(*inputs: str) -> tuple[list[str], tuple[Diagnostic, ...]]:
    collector = DiagnosticCollector()
    files = discover_files([Path(name) for name in inputs], collector)
    return [file.as_posix() for file in files], collector.diagnostics


def test_the_order_is_the_same_on_every_system() -> None:
    # In alphabetical order without regard to case, as Windows has it, "a" would come before "B".
    # In order of folder and then name, "a/z.yaml" would come before "a-b/c.yaml".
    expected = [
        "p/B.yaml",
        "p/Z/a.yaml",
        "p/a-b/c.yaml",
        "p/a.yaml",
        "p/a/z.yaml",
        "p/a10.yaml",
        "p/a2.yaml",
        "p/b.yml",
        "p/é.yaml",
    ]
    create(*expected)
    assert discover("p") == (expected, ())


def test_the_order_does_not_depend_on_the_file_system(monkeypatch: pytest.MonkeyPatch) -> None:
    create("p/a.yaml", "p/b.yaml", "p/c/d.yaml", "p/e/f.yaml")
    walk = os.walk

    def walk_backwards(*args, **kwargs):  # type: ignore[no-untyped-def]
        for parent, folders, names in walk(*args, **kwargs):
            folders.sort(reverse=True)
            yield parent, folders, sorted(names, reverse=True)

    expected = discover("p")
    monkeypatch.setattr(os, "walk", walk_backwards)
    assert discover("p") == expected
    assert expected[0] == ["p/a.yaml", "p/b.yaml", "p/c/d.yaml", "p/e/f.yaml"]


def test_the_order_of_the_inputs_does_not_matter() -> None:
    create("b/x.yaml", "a/y.yaml", "c.yaml")
    for inputs in itertools.permutations(["b", "a", "c.yaml"]):
        assert discover(*inputs) == (["a/y.yaml", "b/x.yaml", "c.yaml"], ())


def test_a_folder_gives_only_visible_yaml_files() -> None:
    create(
        "p/a.yaml",
        "p/b.YML",
        "p/deep/er/c.yaml",
        "p/notes.md",
        "p/yaml",
        "p/d.yaml.bak",
        "p/.hidden.yaml",
        "p/.yaml",
        "p/.git/e.yaml",
        "p/deep/.venv/lib/f.yaml",
    )
    assert discover("p") == (["p/a.yaml", "p/b.YML", "p/deep/er/c.yaml"], ())


def test_what_the_user_names_is_always_used() -> None:
    create("pipeline.txt", ".hidden.yaml", ".pipelines/a.yaml")
    expected = [".hidden.yaml", ".pipelines/a.yaml", "pipeline.txt"]
    assert discover("pipeline.txt", ".hidden.yaml", ".pipelines") == (expected, ())


def test_the_current_folder_adds_nothing_to_the_names() -> None:
    create("a.yaml", "p/b.yaml")
    assert discover(".") == (["a.yaml", "p/b.yaml"], ())


def test_a_file_is_returned_once(project: Path) -> None:
    create("p/a.yaml", "p/q/b.yaml")
    absolute = (project / "p/a.yaml").as_posix()
    names = ["p", "p/a.yaml", "./p", "p/q", "p/q/../a.yaml", absolute]
    for inputs in itertools.permutations(names, 4):
        files, diagnostics = discover(*inputs, "p")
        assert (len(files), diagnostics) == (2, ())
    # The name does not depend on which input came first.
    assert discover("p/q/../a.yaml", "p/a.yaml") == discover("p/a.yaml", "p/q/../a.yaml")


def test_a_missing_file_is_left_for_the_parser_to_report() -> None:
    assert discover("missing.yaml") == (["missing.yaml"], ())


def test_a_folder_without_yaml_files_is_reported() -> None:
    create("a/x.yaml", "b/notes.md")
    files, (diagnostic,) = discover("a", "b")
    assert files == ["a/x.yaml"]
    assert (diagnostic.code, diagnostic.location.file) == ("DF005", "b")
    assert diagnostic.message == "The folder has no pipeline files (.yaml or .yml)."


def test_a_folder_that_cannot_be_read_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    # Permissions do not stop an administrator, so the error is raised here instead.
    create("p/a.yaml", "p/closed/b.yaml", "closed/c.yaml")
    scandir = os.scandir

    def refuse(path):  # type: ignore[no-untyped-def]
        if os.path.basename(path) == "closed":
            raise PermissionError(13, "Permission denied", os.fspath(path))
        return scandir(path)

    monkeypatch.setattr(os, "scandir", refuse)
    files, diagnostics = discover("p", "closed")
    assert files == ["p/a.yaml"]
    assert [(d.code, d.location.file, d.message) for d in diagnostics] == [
        ("DF001", "closed", "Cannot read the folder: Permission denied."),
        ("DF001", "p/closed", "Cannot read the folder: Permission denied."),
    ]


def test_links_to_files_are_used_and_links_to_folders_are_not() -> None:
    create("shared/a.yaml", "shared/c.yaml", "p/b.yaml")
    try:
        os.symlink(Path("shared/a.yaml").absolute(), "p/a.yaml")
        os.symlink(Path("shared").absolute(), "p/folder", target_is_directory=True)
        os.symlink(Path("p").absolute(), "p/loop", target_is_directory=True)
    except OSError:
        pytest.skip("this Windows account cannot create links")
    assert discover("p") == (["p/a.yaml", "p/b.yaml"], ())
    # A link that is named directly is followed.
    assert discover("p/folder") == (["p/folder/a.yaml", "p/folder/c.yaml"], ())
    # The link and its target are the same file.
    assert discover("p", "shared") == (["p/a.yaml", "p/b.yaml", "shared/c.yaml"], ())


def test_a_project_file_is_not_a_pipeline_file(tmp_path: Path) -> None:
    (tmp_path / "dagfoundry.yaml").touch()
    collector = DiagnosticCollector()
    assert discover_files([tmp_path], collector) == ()
    assert [diagnostic.code for diagnostic in collector.diagnostics] == ["DF005"]
    (tmp_path / "a.yaml").touch()
    assert discover_files([tmp_path], DiagnosticCollector()) == (tmp_path / "a.yaml",)
