"""A guard on the promise that nothing except building a DAG imports Airflow."""

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]

# Records every attempt, so that code which catches the ImportError is found as well. This works
# whether or not Airflow is installed.
WATCH_FOR_AIRFLOW = """
import sys

attempts = []


class Watcher:
    def find_spec(self, name, path=None, target=None):
        if name.partition(".")[0] == "airflow":
            attempts.append(name)
            raise ImportError(name)


sys.meta_path.insert(0, Watcher())
try:
    {code}
finally:
    print("attempts:", attempts)
"""

DAG_FACTORY = "tests/corpus/dagfactory/airflow3"
CLI = "from dagfoundry.cli.app import app; app({arguments!r}, standalone_mode=False)"


def attempts_to_import_airflow(code: str, folder: Path) -> str:
    result = subprocess.run(
        [sys.executable, "-c", WATCH_FOR_AIRFLOW.format(code=code)],
        cwd=folder,
        check=False,
        capture_output=True,
        text=True,
    )
    *_, last_line = result.stdout.splitlines()
    return last_line


@pytest.mark.parametrize(
    "code",
    [
        CLI.format(arguments=["validate", "examples/customer.yaml", "examples/orders.yaml"]),
        # Errors take other paths through the code.
        CLI.format(arguments=["validate", "tests/corpus"]),
        CLI.format(arguments=["validate", "tests/corpus", "--format", "json"]),
        CLI.format(arguments=["validate", "tests/corpus/dagfactory", "--from", "dag-factory"]),
        CLI.format(arguments=["plan", "--from", "dag-factory", "--base", DAG_FACTORY, DAG_FACTORY]),
        "from dagfoundry.testing import PipelineTest; PipelineTest.load('examples/orders.yaml')",
        "from dagfoundry import DAGFactory; DAGFactory('examples')",
    ],
)
def test_these_never_try_to_import_airflow(code: str) -> None:
    assert attempts_to_import_airflow(code, ROOT) == "attempts: []"


def test_init_never_tries_to_import_airflow(tmp_path: Path) -> None:
    code = CLI.format(arguments=["init", "new"])
    assert attempts_to_import_airflow(code, tmp_path) == "attempts: []"


def test_the_guard_notices_an_import() -> None:
    code = "import airflow.sdk"
    assert attempts_to_import_airflow(code, ROOT) == "attempts: ['airflow']"
