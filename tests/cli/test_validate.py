"""Checks on `dagfoundry validate`."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

NOTE = "Airflow provider checks have not run."

HEADER = """\
version: 1
pipeline:
  name: NAME
  schedule: "0 2 * * *"
  start_date: "2026-01-01"
tasks:
"""

# The three invalid edits that docs/authoring.md shows.
CUSTOMER = (
    HEADER
    + """\
  extract:
    uses: empty.run@1
  transform:
    uses: empty.run@1
    needs: [extractt]
"""
)
ORDERS = (
    HEADER
    + """\
  extract:
    uses: empty.run@1
    needs: [load]
  transform:
    uses: empty.run@1
    needs: [extract]
  load:
    uses: empty.run@1
    needs: [transform]
"""
)
PAYMENT = (
    HEADER
    + """\
  pay:
    uses: shell.run@1
    with:
      command: python pay.py
      retry_count: 3
"""
)


def validate(folder: Path, *arguments: str, **env: str) -> tuple[int, str]:
    """Run the command in a folder, and return its exit code and what it printed."""
    result = subprocess.run(
        [sys.executable, "-m", "dagfoundry.cli", "validate", *arguments],
        cwd=folder,
        check=False,
        capture_output=True,
        env={**os.environ, **env},
    )
    assert result.stderr == b""
    return result.returncode, result.stdout.decode("utf-8").replace("\r\n", "\n")


@pytest.fixture
def pipelines(tmp_path: Path) -> Path:
    """Make a folder with one valid pipeline."""
    folder = tmp_path / "pipelines"
    folder.mkdir()
    write(folder, "good", HEADER + "  only: {uses: empty.run@1}\n")
    return folder


def write(folder: Path, name: str, content: str) -> None:
    (folder / f"{name}.yaml").write_text(content.replace("NAME", name), encoding="utf-8")


def test_a_valid_folder_succeeds_and_says_what_was_not_checked(pipelines: Path) -> None:
    assert validate(pipelines.parent, "pipelines") == (0, f"No errors. {NOTE}\n")


def test_all_errors_are_reported_together(pipelines: Path) -> None:
    write(pipelines, "customer", CUSTOMER)
    write(pipelines, "orders", ORDERS)
    write(pipelines, "payment", PAYMENT)
    code, output = validate(pipelines.parent, "pipelines/", PYTHONIOENCODING="utf-8")
    assert code == 1
    assert output == (
        "DF101  pipelines/customer.yaml:11  tasks.transform.needs[0]\n"
        '       Unknown task "extractt". Did you mean "extract"?\n'
        "DF203  pipelines/orders.yaml:15  tasks.load.needs\n"
        "       Dependency cycle: extract → transform → load → extract\n"
        "       pipelines/orders.yaml:9  extract needs load\n"
        "       pipelines/orders.yaml:12  transform needs extract\n"
        "DF304  pipelines/payment.yaml:11  tasks.pay.with.retry_count\n"
        '       Unknown parameter "retry_count". Use task-level "retries".\n'
        f"3 errors in 3 files. {NOTE}\n"
    )


def test_json_output_is_utf_8_in_any_locale(pipelines: Path) -> None:
    # What Python uses for a pipe on Windows. It has no arrow.
    write(pipelines, "orders", ORDERS)
    code, output = validate(
        pipelines.parent, "pipelines", "--format", "json", PYTHONIOENCODING="cp1252"
    )
    assert code == 1
    document = json.loads(output)
    assert document["summary"] == {
        "errors": 1,
        "warnings": 0,
        "files": 1,
        "airflow_checked": False,
    }
    (diagnostic,) = document["diagnostics"]
    assert diagnostic["code"] == "DF203"
    assert "extract → transform" in diagnostic["message"]


def test_json_output_of_a_valid_folder_has_no_diagnostics(pipelines: Path) -> None:
    code, output = validate(pipelines.parent, "pipelines", "--format=json")
    assert code == 0
    assert json.loads(output)["diagnostics"] == []


def test_a_wrong_path_fails(tmp_path: Path) -> None:
    code, output = validate(tmp_path, "missing.yaml")
    assert code == 1
    assert output.startswith("DF001  missing.yaml\n")


@pytest.mark.parametrize("arguments", [[], ["pipelines", "--format", "xml"]])
def test_wrong_usage_exits_with_2(pipelines: Path, arguments: list[str]) -> None:
    result = subprocess.run(
        [sys.executable, "-m", "dagfoundry.cli", "validate", *arguments],
        cwd=pipelines.parent,
        check=False,
        capture_output=True,
    )
    assert result.returncode == 2


DAG_FACTORY = """\
default:
  tasks:
    extract: {operator: a.B}
    load: {operator: a.B, dependencies: [extrct]}
sales:
  tasks:
    extract: {expand: {x: [1]}}
"""


def test_dag_factory_files_need_the_option(tmp_path: Path) -> None:
    (tmp_path / "sales.yml").write_text(DAG_FACTORY, encoding="utf-8")
    code, output = validate(tmp_path, "sales.yml", "--from", "dag-factory")
    assert code == 1
    assert output.splitlines() == [
        "DF101  sales.yml:4  default.tasks.load.dependencies[0]",
        '       Unknown task "extrct". Did you mean "extract"?',
        "DF401  sales.yml:7  sales.tasks.extract.expand",
        "       Warning: Dynamic task mapping is not supported yet. "
        + "The mapped values are not checked.",
        f"1 error and 1 warning in 1 file. {NOTE}",
    ]
    code, output = validate(tmp_path, "sales.yml")
    assert code == 1
    assert "DF006" in output


def test_warnings_about_dag_factory_files_do_not_fail_the_command(tmp_path: Path) -> None:
    text = DAG_FACTORY.replace("extrct", "extract")
    (tmp_path / "sales.yml").write_text(text, encoding="utf-8")
    code, output = validate(tmp_path, ".", "--from", "dag-factory", "--format", "json")
    assert code == 0
    assert json.loads(output)["summary"]["warnings"] == 1


@pytest.mark.parametrize(
    "arguments", [["--defaults-folder", "."], ["--from", "dag-factory", "--defaults-folder", "no"]]
)
def test_a_defaults_folder_that_makes_no_sense_is_a_usage_error(
    tmp_path: Path, arguments: list[str]
) -> None:
    command = [sys.executable, "-m", "dagfoundry.cli", "validate", ".", *arguments]
    result = subprocess.run(command, cwd=tmp_path, check=False, capture_output=True)
    assert result.returncode == 2
    # On GitHub Actions the message has colors, which can split the name of the option.
    assert b"--defaults-folder" in re.sub(rb"\x1b\[[0-9;]*m", b"", result.stderr)
