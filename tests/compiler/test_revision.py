"""Tests for `dagfoundry plan --base-ref`, which reads the base version from Git."""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

PIPELINE = """\
version: 1
pipeline:
  name: customers
  schedule: "@daily"
  start_date: "2026-01-01"
tasks:
  extract:
    uses: sql.execute@1
    with:
      connection: warehouse
      query: ../sql/extract.sql
  publish:
    uses: shell.run@1
    with:
      command: python publish.py
    needs: [extract]
"""
OLD = {
    "dagfoundry.yaml": "version: 1\ndefaults:\n  retries: 1\n",
    "sql/extract.sql": "SELECT 1\n",
    "pipelines/customers.yaml": PIPELINE,
}
NEW = {
    "dagfoundry.yaml": "version: 1\ndefaults:\n  retries: 2\n",
    "sql/extract.sql": "SELECT 2\n",
    "pipelines/customers.yaml": PIPELINE.replace("publish.py", "publish_v2.py"),
}


def write(folder: Path, files: dict[str, str]) -> None:
    for name, content in files.items():
        file = folder / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(content, encoding="utf-8")


def git(folder: Path, *arguments: str) -> str:
    identity = ["-c", "user.name=Test", "-c", "user.email=test@example.com"]
    command = ["git", *identity, "-c", "commit.gpgsign=false", *arguments]
    result = subprocess.run(command, cwd=folder, check=True, capture_output=True, text=True)
    return result.stdout.strip()


def commit(folder: Path, files: dict[str, str]) -> str:
    write(folder, files)
    git(folder, "add", "--all")
    git(folder, "commit", "--quiet", "--message", "Change")
    return git(folder, "rev-parse", "HEAD")


def plan(
    folder: Path, *arguments: str, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "dagfoundry.cli", "plan", *arguments],
        cwd=folder,
        env={**os.environ, **(env or {})},
        check=False,
        capture_output=True,
        encoding="utf-8",
    )


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    """A repository with the old files on main, and the new ones in the working tree."""
    folder = tmp_path / "repository"
    folder.mkdir()
    git(folder, "init", "--quiet", "--initial-branch", "main")
    commit(folder, OLD)
    write(folder, NEW)
    return folder


@pytest.mark.parametrize("output_format", ["text", "json", "markdown"])
def test_the_report_equals_the_one_from_a_worktree(repository: Path, output_format: str) -> None:
    git(repository, "worktree", "add", "--quiet", "--detach", "../base", "main")
    options = ["pipelines", "--format", output_format]
    expected = plan(repository, "--base", "../base/pipelines", *options)
    result = plan(repository, "--base-ref", "main", *options)
    assert (expected.returncode, result.returncode) == (0, 0), result.stderr
    # The project file of a base outside the working directory has an absolute path.
    base = (repository.parent / "base").as_posix()
    report = expected.stdout.replace(f"{base}/", "main:").replace("../base/", "main:")
    assert result.stdout == report
    for part in ("main:pipelines/customers.yaml", "main:dagfoundry.yaml", "query_file"):
        assert part in report


def test_the_repository_and_the_temporary_folder_stay_clean(repository: Path) -> None:
    temporary = repository.parent / "temporary"
    temporary.mkdir()
    git(repository, "add", "sql")
    before = git(repository, "status", "--porcelain")
    env = {name: str(temporary) for name in ("TMPDIR", "TEMP", "TMP")}
    assert plan(repository, "--base-ref", "main", "pipelines", env=env).returncode == 0
    assert plan(repository, "--base-ref", "main", "missing", env=env).returncode == 1
    assert git(repository, "status", "--porcelain") == before
    assert len(git(repository, "worktree", "list").splitlines()) == 1
    assert list(temporary.iterdir()) == []


def test_a_shallow_checkout_that_fetched_the_base_commit(repository: Path) -> None:
    base = git(repository, "rev-parse", "HEAD")
    commit(repository, NEW)
    checkout = repository.parent / "checkout"
    git(repository.parent, "clone", "--quiet", "--depth", "1", repository.as_uri(), "checkout")
    unknown = plan(checkout, "--base-ref", base, "pipelines")
    assert unknown.returncode == 1
    assert "git fetch" in unknown.stderr
    git(checkout, "fetch", "--quiet", "--depth", "1", "origin", base)
    result = plan(checkout, "--base-ref", base, "pipelines")
    assert result.returncode == 0, result.stderr
    assert f"{base}:pipelines/customers.yaml" in result.stdout


@pytest.mark.parametrize("ref", ["no-such-branch", "", "--help", "main:pipelines"])
def test_an_unknown_ref(repository: Path, ref: str) -> None:
    result = plan(repository, f"--base-ref={ref}", "pipelines")
    assert (result.returncode, result.stdout) == (1, "")
    assert f'Git does not know the revision "{ref}".' in result.stderr


def test_paths_are_found_from_any_folder(repository: Path) -> None:
    file = repository / "pipelines" / "customers.yaml"
    for folder, path in (
        (repository / "pipelines", "."),
        (repository / "pipelines", "customers.yaml"),
        (repository / "sql", "../pipelines"),
        (repository.parent, str(file)),
        (repository, "."),
    ):
        result = plan(folder, "--base-ref", "main", path)
        assert result.returncode == 0, result.stderr
        assert "main:pipelines/customers.yaml:15" in result.stdout


def test_a_linked_worktree_and_a_git_hook(repository: Path) -> None:
    git(repository, "worktree", "add", "--quiet", "-b", "feature", "../linked")
    linked = repository.parent / "linked"
    write(linked, NEW)
    # Git sets this for a hook. Writing to it would change what is about to be committed.
    index = Path(git(linked, "rev-parse", "--absolute-git-dir"), "index")
    before = index.read_bytes()
    env = {"GIT_INDEX_FILE": str(index)}
    result = plan(linked, "--base-ref", "main", "pipelines", env=env)
    assert result.returncode == 0, result.stderr
    assert "1 modified" in result.stdout
    assert index.read_bytes() == before


def test_files_that_git_archive_would_leave_out(repository: Path) -> None:
    commit(repository, {**OLD, ".gitattributes": "sql export-ignore\n"})
    result = plan(repository, "--base-ref", "HEAD", "pipelines")
    assert result.stdout.startswith("No changes"), result.stdout


def test_an_error_in_the_base_names_the_revision(repository: Path) -> None:
    catalogs = "version: 1\ncatalogs: [missing.json]\n"
    commit(repository, {"dagfoundry.yaml": catalogs})
    write(repository, OLD)
    result = plan(repository, "--base-ref", "main", "pipelines", "--format", "json")
    assert result.returncode == 1
    (diagnostic,) = json.loads(result.stdout)["diagnostics"]
    assert "main:dagfoundry.yaml" in json.dumps(diagnostic)
    assert "main:missing.json" in diagnostic["message"]
    assert "dagfoundry-" not in result.stdout
    assert Path(tempfile.gettempdir()).name not in result.stdout


def test_a_path_that_the_base_does_not_have(repository: Path) -> None:
    write(repository, {"new/orders.yaml": PIPELINE})
    result = plan(repository, "--base-ref", "main", "new")
    assert result.returncode == 1
    assert '"new" does not exist in "main".' in result.stderr


def test_a_path_outside_the_repository(repository: Path) -> None:
    write(repository.parent, {"other/orders.yaml": PIPELINE})
    result = plan(repository, "--base-ref", "main", "pipelines", "../other")
    assert result.returncode == 1
    assert "is not in the Git repository" in result.stderr


def test_a_folder_without_git(tmp_path: Path) -> None:
    write(tmp_path, OLD)
    env = {"GIT_CEILING_DIRECTORIES": str(tmp_path.parent)}
    result = plan(tmp_path, "--base-ref", "main", "pipelines", env=env)
    assert result.returncode == 1
    assert "not a git repository" in result.stderr


def test_git_is_not_installed(repository: Path) -> None:
    result = plan(repository, "--base-ref", "main", "pipelines", env={"PATH": ""})
    assert result.returncode == 1
    assert "Cannot run git." in result.stderr


def test_the_base_is_given_once(repository: Path) -> None:
    assert plan(repository, "pipelines").returncode == 2
    both = plan(repository, "pipelines", "--base", "pipelines", "--base-ref", "main")
    assert both.returncode == 2


def test_dag_factory_files_and_their_defaults_folder(repository: Path) -> None:
    files = {
        "dags/defaults.yml": "default_args: {retries: 1}",
        "dags/sales/d.yml": "d: {tasks: {t: {operator: x.Y}}}",
    }
    commit(repository, files)
    write(repository, {"dags/defaults.yml": "default_args: {retries: 2}"})
    options = ["--from", "dag-factory", "--base-ref", "main", "dags/sales"]
    assert plan(repository, *options).stdout.startswith("No changes")
    result = plan(repository, *options, "--defaults-folder", "dags")
    assert "default_args.retries: 1 -> 2" in result.stdout
    assert "main:dags/defaults.yml:1 -> dags/defaults.yml:1" in result.stdout
    assert plan(repository, *options, "--base-defaults-folder", "dags").returncode == 2
