"""Loads pipeline files through Airflow's importer interface, without a Python file."""

import json
import re
import shutil
from collections.abc import Iterator
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk.importers", reason="needs the importers of Airflow 3.4")

from airflow.dag_processing.bundles.local import LocalDagBundle
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.importers import (
    FilesystemDagDefinition,
    get_importer_registry,
    reset_importer_registry,
)

from dagfoundry.airflow.importer import PipelineImporter

ROOT = Path(__file__).parents[2]


def documented_setting() -> str:
    """Return the configuration that docs/authoring.md tells people to write."""
    page = (ROOT / "docs/authoring.md").read_text(encoding="utf-8")
    (value,) = re.findall(r"^dag_importer_configs = (.*)$", page, flags=re.MULTILINE)
    assert json.loads(value)
    return str(value)


@pytest.fixture(autouse=True)
def importer(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Turn the importer on in the way that the documentation says."""
    monkeypatch.setenv("AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS", documented_setting())
    reset_importer_registry()
    yield
    monkeypatch.undo()
    reset_importer_registry()


@pytest.fixture
def bundle(tmp_path: Path) -> Path:
    """Make a DAG folder that has only the files of the three-task example."""
    shutil.copytree(ROOT / "examples/sql", tmp_path / "sql")
    shutil.copy(ROOT / "examples/orders.yaml", tmp_path)
    return tmp_path


def load(bundle: Path, *, safe_mode: bool = True, file: str = "") -> DagBag:
    return DagBag(bundle / file, safe_mode=safe_mode, bundle_path=bundle, bundle_name="test")


def listed(bundle: Path, *, safe_mode: bool = True) -> list[str]:
    items = PipelineImporter().list_dag_definitions(
        LocalDagBundle(name="test", path=str(bundle)), safe_mode=safe_mode
    )
    return sorted(Path(repr(item)).relative_to(bundle).as_posix() for item in items)


def add_broken(bundle: Path) -> None:
    text = (bundle / "orders.yaml").read_text(encoding="utf-8")
    text = text.replace("[extract]", "[extractt]").replace("orders_pipeline", "broken")
    (bundle / "broken.yaml").write_text(text.replace("version: 1", "version: 1\nowner: x"), "utf-8")


def test_the_dags_of_a_folder_without_python_are_loaded(bundle: Path) -> None:
    bag = load(bundle)
    assert bag.import_errors == {}
    dag = bag.dags["orders_pipeline"]
    assert {task.task_id: task.downstream_task_ids for task in dag.tasks} == {
        "extract": {"transform"},
        "transform": {"load"},
        "load": set(),
    }
    # A worker finds the DAG again by this path.
    assert dag.relative_fileloc == "orders.yaml"


def test_the_code_tab_gets_the_yaml(bundle: Path) -> None:
    code = load(bundle).dag_source_codes["orders_pipeline"]
    assert code.language == "yaml"
    assert code.source_code == (bundle / "orders.yaml").read_bytes().decode()


def test_a_broken_file_is_one_import_error_and_the_others_load(bundle: Path) -> None:
    add_broken(bundle)
    bag = load(bundle)
    assert list(bag.dags) == ["orders_pipeline"]
    # Airflow keeps one error for each file, so it has to hold every problem.
    ((file, message),) = bag.import_errors.items()
    assert file == "broken.yaml"
    assert "DF006" in message and 'Unknown field "owner".' in message
    assert "DF101" in message and 'Unknown task "extractt". Did you mean "extract"?' in message
    assert "Traceback" not in message


def test_an_import_error_has_the_place_of_the_first_problem(bundle: Path) -> None:
    add_broken(bundle)
    importer = PipelineImporter()
    local = LocalDagBundle(name="test", path=str(bundle))
    (definition,) = (
        item
        for item in importer.list_dag_definitions(local)
        if isinstance(item, FilesystemDagDefinition) and item.path.name == "broken.yaml"
    )
    (error,) = importer.import_definition(definition, local).errors
    lines = (bundle / "broken.yaml").read_text(encoding="utf-8").splitlines()
    assert error.line_number == lines.index("owner: x") + 1
    assert error.column_number == 1


def test_a_worker_loads_a_file_while_another_is_broken(bundle: Path) -> None:
    add_broken(bundle)
    # A worker gives the one file, without safe mode.
    bag = load(bundle, safe_mode=False, file="orders.yaml")
    assert (list(bag.dags), bag.import_errors) == (["orders_pipeline"], {})


def test_an_error_in_the_project_file_is_shown_for_the_pipeline(bundle: Path) -> None:
    (bundle / "dagfoundry.yaml").write_text("version: 1\ncallable: {}\n", encoding="utf-8")
    bag = load(bundle)
    assert bag.dags == {}
    assert list(bag.import_errors) == ["orders.yaml"]
    assert 'Unknown field "callable"' in bag.import_errors["orders.yaml"]


def test_something_that_airflow_refuses_is_an_import_error(bundle: Path) -> None:
    shutil.rmtree(bundle / "sql")
    bag = load(bundle)
    assert "cannot read the SQL file" in bag.import_errors["orders.yaml"]
    assert "Traceback" not in bag.import_errors["orders.yaml"]


def test_only_pipeline_files_are_listed(bundle: Path) -> None:
    for name, text in {
        "dagfoundry.yaml": "version: 1\ncallables: {}\n",
        "compose.yaml": "services: {db: {image: postgres}}\n",
        ".github/ci.yaml": "tasks: {}\n",
        "ignored.yaml": "tasks: {}\n",
        ".airflowignore": "ignored.yaml\n",
        "team/one_line.yml": "{version: 1, pipeline: {name: a}}\n",
        "team/misspelled.yaml": "version: 1\npipelin: {}\ntasks: {}\n",
    }.items():
        file = bundle / name
        file.parent.mkdir(exist_ok=True)
        file.write_text(text, encoding="utf-8")
    found = ["orders.yaml", "team/misspelled.yaml", "team/one_line.yml"]
    assert listed(bundle) == found
    # Without safe mode every YAML file counts, as in `dagfoundry validate`.
    assert listed(bundle, safe_mode=False) == ["compose.yaml", *found]


def test_a_bundle_in_a_hidden_folder_is_listed(bundle: Path) -> None:
    hidden = bundle / ".bundles/main"
    hidden.mkdir(parents=True)
    shutil.copy(bundle / "orders.yaml", hidden)
    assert listed(hidden) == ["orders.yaml"]


def test_a_file_in_the_format_of_airflow_goes_to_its_importer(bundle: Path) -> None:
    (bundle / "native.yaml").write_text(
        """$schema: https://airflow.apache.org/schemas/dag/2026-10-30.json
dag_id: native
start_date: 2026-01-01
tasks:
  - id: hello
    uses: airflow.providers.standard.operators.empty.EmptyOperator
""",
        encoding="utf-8",
    )
    bag = load(bundle)
    assert bag.import_errors == {}
    assert set(bag.dags) == {"native", "orders_pipeline"}


def test_the_importer_takes_the_extensions_of_the_configuration(
    bundle: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry = {"classpath": "dagfoundry.airflow.importer.PipelineImporter", "extensions": [".pipe"]}
    monkeypatch.setenv("AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS", json.dumps([entry]))
    reset_importer_registry()
    (bundle / "orders.yaml").rename(bundle / "orders.pipe")
    assert list(load(bundle).dags) == ["orders_pipeline"]
    assert get_importer_registry("test").get_importer("a.yaml") is None
