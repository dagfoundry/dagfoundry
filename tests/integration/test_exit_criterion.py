"""The exit criterion of v0.1 in docs/plan.md, from start to end."""

import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag

ROOT = Path(__file__).parents[2]


def validate(folder: Path) -> tuple[int, dict[str, Any]]:
    result = subprocess.run(
        [sys.executable, "-m", "dagfoundry.cli", "validate", "pipelines", "--format", "json"],
        cwd=folder,
        check=False,
        capture_output=True,
    )
    return result.returncode, json.loads(result.stdout)


def test_a_contributor_can_fix_an_unknown_reference_and_load_the_dag(tmp_path: Path) -> None:
    # Validate an example offline.
    shutil.copytree(ROOT / "examples/sql", tmp_path / "pipelines/sql")
    file = Path(shutil.copy(ROOT / "examples/orders.yaml", tmp_path / "pipelines"))
    original = file.read_text(encoding="utf-8")
    assert validate(tmp_path)[0] == 0

    # Add an unknown reference.
    file.write_text(original.replace("needs: [extract]", "needs: [extractt]"), encoding="utf-8")
    code, report = validate(tmp_path)
    assert code == 1
    (diagnostic,) = report["diagnostics"]
    assert diagnostic["code"] == "DF101"

    # Fix it with nothing but the diagnostic.
    (correction,) = re.findall(r'"(.+)"', diagnostic["suggestion"])
    lines = file.read_text(encoding="utf-8").split("\n")
    line, column = diagnostic["line"] - 1, diagnostic["column"] - 1
    lines[line] = lines[line][:column] + re.sub(r"^\w+", correction, lines[line][column:])
    file.write_text("\n".join(lines), encoding="utf-8")
    assert file.read_text(encoding="utf-8") == original
    assert validate(tmp_path)[0] == 0

    # Load the DAG in Airflow.
    page = (ROOT / "docs/authoring.md").read_text(encoding="utf-8")
    (entry_file,) = re.findall(r"```python\n([^`]*DAGFactory[^`]*)```", page)
    (tmp_path / "entry.py").write_text(entry_file, encoding="utf-8")
    bag = DagBag(tmp_path)
    assert bag.import_errors == {}
    tasks = bag.dags["orders_pipeline"].tasks
    assert {task.task_id: task.upstream_task_ids for task in tasks} == {
        "extract": set(),
        "transform": {"extract"},
        "load": {"transform"},
    }
