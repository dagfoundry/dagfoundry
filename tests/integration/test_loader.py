"""Loads DAGs the way Airflow does, from a Python file in a DAG folder."""

import re
import shutil
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.definitions._internal.dag_parsing_context import (
    _airflow_parsing_context_manager,
)

ROOT = Path(__file__).parents[2]


def documented_entry_file() -> str:
    """Return the entry file that docs/authoring.md tells people to write."""
    page = (ROOT / "docs/authoring.md").read_text(encoding="utf-8")
    (code,) = re.findall(r"```python\n([^`]*DAGFactory[^`]*)```", page)
    return str(code)


@pytest.fixture
def dag_folder(tmp_path: Path) -> Path:
    """Make a DAG folder with the documented entry file and the three-task example."""
    shutil.copytree(ROOT / "examples/sql", tmp_path / "pipelines/sql")
    shutil.copy(ROOT / "examples/orders.yaml", tmp_path / "pipelines")
    (tmp_path / "entry.py").write_text(documented_entry_file(), encoding="utf-8")
    return tmp_path


def load(dag_folder: Path) -> DagBag:
    # Safe mode is Airflow's default. It skips files that do not look like DAG files.
    return DagBag(dag_folder, safe_mode=True)


def test_airflow_finds_the_three_task_example(dag_folder: Path) -> None:
    bag = load(dag_folder)
    assert bag.import_errors == {}
    assert list(bag.dags) == ["orders_pipeline"]
    dag = bag.dags["orders_pipeline"]
    assert {task.task_id: task.downstream_task_ids for task in dag.tasks} == {
        "extract": {"transform"},
        "transform": {"load"},
        "load": set(),
    }
    # Airflow shows this file to users and reads it again to run a task.
    assert dag.fileloc == str(dag_folder / "entry.py")


def test_the_working_directory_does_not_matter(
    dag_folder: Path, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path_factory.mktemp("elsewhere"))
    assert list(load(dag_folder).dags) == ["orders_pipeline"]


def test_an_invalid_file_is_an_import_error_that_airflow_shows(dag_folder: Path) -> None:
    pipelines = dag_folder / "pipelines"
    text = (pipelines / "orders.yaml").read_text(encoding="utf-8")
    broken = text.replace("[extract]", "[extractt]").replace("orders_pipeline", "broken")
    (pipelines / "broken.yaml").write_text(broken, encoding="utf-8")
    bag = load(dag_folder)
    # Not even the valid pipeline, so that the problem cannot be missed.
    assert bag.dags == {}
    (message,) = bag.import_errors.values()
    assert 'Unknown task "extractt". Did you mean "extract"?' in str(message)


def test_a_factory_for_one_file_ignores_the_other_files(dag_folder: Path) -> None:
    (dag_folder / "pipelines/broken.yaml").write_text("version: [", encoding="utf-8")
    entry = documented_entry_file().replace('"pipelines/"', '"pipelines/orders.yaml"')
    assert "orders.yaml" in entry
    (dag_folder / "entry.py").write_text(entry, encoding="utf-8")
    bag = load(dag_folder)
    assert bag.import_errors == {}
    assert list(bag.dags) == ["orders_pipeline"]


def add_pipeline(dag_folder: Path, name: str) -> None:
    text = (dag_folder / "pipelines/orders.yaml").read_text(encoding="utf-8")
    text = text.replace("orders_pipeline", name)
    (dag_folder / f"pipelines/{name}.yaml").write_text(text, encoding="utf-8")


def test_running_a_task_loads_only_its_dag(dag_folder: Path) -> None:
    add_pipeline(dag_folder, "other")
    assert set(load(dag_folder).dags) == {"orders_pipeline", "other"}
    (dag_folder / "pipelines/broken.yaml").write_text("version: [", encoding="utf-8")
    # What Airflow does around loading the file to run a task.
    with _airflow_parsing_context_manager(dag_id="other", task_id="extract"):
        bag = load(dag_folder)
    assert bag.import_errors == {}
    assert list(bag.dags) == ["other"]


def test_running_a_task_of_a_dag_from_elsewhere_loads_everything(dag_folder: Path) -> None:
    add_pipeline(dag_folder, "other")
    with _airflow_parsing_context_manager(dag_id="handwritten", task_id="extract"):
        assert set(load(dag_folder).dags) == {"orders_pipeline", "other"}
