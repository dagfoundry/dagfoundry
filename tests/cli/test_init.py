"""Checks on `dagfoundry init`."""

import os
import subprocess
import sys
from pathlib import Path

import pytest


def run(folder: Path, *command: str) -> subprocess.CompletedProcess[str]:
    env = {name: value for name, value in os.environ.items() if name != "PYTEST_ADDOPTS"}
    return subprocess.run(
        [sys.executable, "-m", *command],
        cwd=folder,
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )


def init(folder: Path, name: str) -> subprocess.CompletedProcess[str]:
    return run(folder, "dagfoundry.cli", "init", name)


def files_in(folder: Path) -> set[str]:
    return {path.relative_to(folder).as_posix() for path in folder.rglob("*") if path.is_file()}


def test_a_new_project_passes_validate_and_its_own_test(tmp_path: Path) -> None:
    result = init(tmp_path, "customer-platform")
    assert result.returncode == 0, result.stderr
    project = tmp_path / "customer-platform"
    assert files_in(project) == {"pipelines/example.yaml", "tests/test_example.py"}

    validation = run(project, "dagfoundry.cli", "validate", "pipelines")
    assert validation.returncode == 0, validation.stdout
    tests = run(project, "pytest", "-p", "no:cacheprovider")
    assert tests.returncode == 0, tests.stdout
    assert "1 passed" in tests.stdout


def test_the_files_are_listed_with_the_next_command(tmp_path: Path) -> None:
    lines = init(tmp_path, "new").stdout.replace("\\", "/").splitlines()
    assert lines == [
        "Created new/pipelines/example.yaml",
        "Created new/tests/test_example.py",
        "",
        "Next: dagfoundry validate new/pipelines",
    ]


def test_a_project_can_be_added_to_an_existing_folder(tmp_path: Path) -> None:
    (tmp_path / "README.md").write_text("Mine.", encoding="utf-8")
    assert init(tmp_path, ".").returncode == 0
    assert (tmp_path / "README.md").read_text(encoding="utf-8") == "Mine."


@pytest.mark.parametrize("existing", ["pipelines/example.yaml", "tests/test_example.py"])
def test_existing_files_are_never_replaced(tmp_path: Path, existing: str) -> None:
    file = tmp_path / existing
    file.parent.mkdir()
    file.write_text("Mine.", encoding="utf-8")
    result = init(tmp_path, ".")
    assert result.returncode == 2
    assert "already exists" in result.stderr
    assert files_in(tmp_path) == {existing}
    assert file.read_text(encoding="utf-8") == "Mine."


def test_a_file_in_the_way_is_explained(tmp_path: Path) -> None:
    (tmp_path / "taken").touch()
    result = init(tmp_path, "taken")
    assert result.returncode == 2
    assert "Cannot create" in result.stderr
    assert "Traceback" not in result.stderr
