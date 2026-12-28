"""Checks that an exported DAG file gives the DAG that DAGFactory builds from the same files.

They need Airflow, but no scheduler or database.
"""

import json
import runpy
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.serialization.serialized_objects import DagSerialization

from dagfoundry import DAGFactory
from dagfoundry.airflow.operators import DagBuildError
from dagfoundry.exporters.python import (
    BASH_TEMPLATE_ENDINGS,
    SQL_TEMPLATE_ENDINGS,
    export_pipelines,
)

# One task for each built-in operation, and one for each case that Airflow treats specially.
ORDERS = """\
version: 1
pipeline:
  name: orders
  owner: data-engineering
  schedule: "30 6 * * 1-5"
  start_date: "2026-01-01"
  timezone: Europe/Paris
  tags: [orders, daily]
  description: Loads the orders.
  # Airflow would open a file with this name.
  doc_md: See marker.md
  end_date: "2026-12-31"
  max_active_runs: 2
  max_active_tasks: 5
  dagrun_timeout: 1h30m
  is_paused_upon_creation: false
  params:
    size: {type: integer, minimum: 1, maximum: 9, default: 5, description: Rows.}
    region: {type: string, enum: [eu, us], default: null}
    filters: {type: object, default: {a: [1, null]}}
tasks:
  start:
    uses: empty.run@1
  publish:
    uses: shell.run@1
    with:
      command: ./publish.sh
    needs: [start]
    retries: 2
    retry_delay: 90s
    retry_exponential_backoff: 1.5
    execution_timeout: 1h30m
    trigger_rule: all_done
    pool: warehouse
    pool_slots: 2
    queue: large
    priority_weight: 7
    depends_on_past: true
    max_active_tis_per_dag: 3
    doc_md: "# Orders"
  read_marker:
    uses: shell.run@1
    with:
      command: cat marker.txt
    needs: [start]
  extract:
    uses: sql.execute@1
    with:
      connection: warehouse
      query: sql/extract.sql
    needs: [start]
  archive:
    uses: sql.execute@1
    with:
      connection: warehouse
      query: SELECT * FROM raw.json
    needs: [extract]
  clean:
    uses: python.call@1
    with:
      callable: clean
      arguments:
        day: "{{ ds }}"
    needs: [publish, archive]
  wait:
    uses: airflow.operator@1
    with:
      class: airflow.providers.standard.sensors.date_time.DateTimeSensor
      arguments:
        target_time: "{{ ds }}T08:00:00+00:00"
        poke_interval: 30
        mode: reschedule
    needs: [clean]
    retries: 4
  report:
    uses: airflow.operator@1
    with:
      class: parity_jobs.ReportOperator
      arguments:
        sections: [totals, {name: late, limit: 1.5}]
        title: null
    needs: [wait]
"""

# The operator stands for one of a provider that DagFoundry knows nothing about.
JOBS = """\
from airflow.sdk import BaseOperator


def clean(day):
    return day


class ReportOperator(BaseOperator):
    template_fields = ("sections", "title")

    def __init__(self, *, sections, title, **kwargs):
        super().__init__(**kwargs)
        self.sections = sections
        self.title = title
"""

CATALOG: dict[str, Any] = {
    "protocol": 1,
    "operations": {
        "database.extract@1": {
            "outputs": {
                "$defs": {"Records": {"type": "object", "title": "Records"}},
                "type": "object",
                "properties": {"records": {"$ref": "#/$defs/Records"}},
                "required": ["records"],
                "additionalProperties": False,
            },
            "request": {
                "$defs": {
                    "Empty": {"type": "object", "properties": {}, "additionalProperties": False},
                    "SourceBinding": {
                        "type": "object",
                        "properties": {"store": {"type": "string"}, "source": {"type": "string"}},
                        "required": ["store", "source"],
                        "additionalProperties": False,
                    },
                    "Extract": {
                        "type": "object",
                        "properties": {"table": {"type": "string"}},
                        "required": ["table"],
                        "additionalProperties": False,
                    },
                },
                "type": "object",
                "properties": {
                    "arguments": {"$ref": "#/$defs/Extract"},
                    "bindings": {"$ref": "#/$defs/SourceBinding"},
                    "inputs": {"$ref": "#/$defs/Empty"},
                },
            },
        },
        # This operation returns nothing, so its tasks must expect no output.
        "warehouse.notify@1": {
            "outputs": {"type": "object", "properties": {}, "additionalProperties": False},
            "request": {
                "$defs": {
                    "Records": {"type": "object", "title": "Records"},
                    "RecordsPort": {
                        "type": "object",
                        "properties": {"records": {"$ref": "#/$defs/Records"}},
                        "required": ["records"],
                        "additionalProperties": False,
                    },
                    "Empty": {"type": "object", "properties": {}, "additionalProperties": False},
                    "Notify": {
                        "type": "object",
                        "properties": {"channel": {"type": "string"}},
                        "required": ["channel"],
                        "additionalProperties": False,
                    },
                },
                "type": "object",
                "properties": {
                    "arguments": {"$ref": "#/$defs/Notify"},
                    "bindings": {"$ref": "#/$defs/Empty"},
                    "inputs": {"$ref": "#/$defs/RecordsPort"},
                },
            },
        },
    },
}

CUSTOMERS = """\
version: 1
pipeline:
  name: customers
  start_date: "2026-01-01"
  timezone: America/New_York
  schedule:
    uses: exchange.nyse@1
    with:
      delay_minutes: 15
tasks:
  extract:
    uses: database.extract@1
    bindings:
      source: customers_read
    with:
      table: customers
    retries: 1
    execution_timeout: 2h
    pool: warehouse
  notify:
    uses: warehouse.notify@1
    with:
      records: {from: extract, output: records}
      channel: data
"""


def write(file: Path, text: str) -> Path:
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(text, encoding="utf-8")
    return file


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Make a project whose shell tasks need the files next to the pipeline file."""
    folder = tmp_path / "pipelines"
    write(folder / "orders.yaml", ORDERS)
    write(folder / "dagfoundry.yaml", "version: 1\ncallables:\n  clean: parity_jobs:clean\n")
    write(folder / "sql/extract.sql", "SELECT id\nFROM orders\nWHERE day = '{{ ds }}';\n")
    write(folder / "marker.txt", "in the folder of the pipeline\n")
    # Jinja would fail on the last line if Airflow loaded this script as a template.
    script = write(folder / "publish.sh", "#!/bin/bash\nname=orders\necho ran ${#name} {{ day }}\n")
    script.chmod(0o755)
    write(tmp_path / "parity_jobs.py", JOBS)
    monkeypatch.syspath_prepend(tmp_path)
    return tmp_path


def both(project: Path, dag_id: str) -> tuple[Any, Any]:
    """Return the DAG that DAGFactory builds and the DAG of the exported file."""
    result = export_pipelines([project / "pipelines"], output_dir=project / "exported")
    assert not result.has_errors
    exported = runpy.run_path(str(project / f"exported/{dag_id}.py"))["dag"]
    return DAGFactory(project / "pipelines").build_all()[dag_id], exported


def stored(dag: Any) -> dict[str, Any]:
    """Return everything that Airflow stores of a DAG, apart from where its Python file is."""
    dag.resolve_template_files()
    document: dict[str, Any] = json.loads(json.dumps(DagSerialization.to_dict(dag)["dag"]))
    del document["fileloc"]
    # The order in which the operators were created says nothing about the DAG.
    document["tasks"] = {task["__var"]["task_id"]: task for task in document["tasks"]}
    return document


def run(operator: Any) -> object:
    operator.render_template_fields({"ds": "2026-01-01"})
    return operator.execute({"ds": "2026-01-01"})


def test_the_exporter_knows_which_endings_make_airflow_load_a_file() -> None:
    # The exporter cannot ask Airflow, because it works without it.
    assert tuple(BashOperator.template_ext) == BASH_TEMPLATE_ENDINGS
    assert tuple(SQLExecuteQueryOperator.template_ext) == SQL_TEMPLATE_ENDINGS


def test_an_exported_dag_is_stored_like_the_dag_of_the_factory(project: Path) -> None:
    built, exported = both(project, "orders")
    assert stored(exported) == stored(built)
    # Airflow does not store the function of a Python task.
    assert exported.get_task("clean").python_callable is built.get_task("clean").python_callable
    for dag in (built, exported):
        report, wait = dag.get_task("report"), dag.get_task("wait")
        assert type(report).__name__ == "ReportOperator"
        assert report.sections == ["totals", {"name": "late", "limit": 1.5}]
        assert report.title is None
        assert (wait.poke_interval, wait.mode, wait.retries) == (30, "reschedule", 4)


@pytest.mark.parametrize("schedule", ['"@continuous"', '"@once"', "null"])
def test_the_presets_of_an_exported_dag_are_the_same(project: Path, schedule: str) -> None:
    text = ORDERS.replace('"30 6 * * 1-5"', schedule).replace(
        "max_active_runs: 2", "catchup: false"
    )
    write(project / "pipelines/orders.yaml", text)
    built, exported = both(project, "orders")
    assert stored(exported) == stored(built)
    assert built.max_active_runs == (1 if "continuous" in schedule else 16)


def test_every_operator_gets_the_settings_that_its_task_inherits(project: Path) -> None:
    project_file = project / "pipelines/dagfoundry.yaml"
    defaults = "defaults: {retries: 6, retry_delay: 7m, pool: shared}\n"
    write(project_file, project_file.read_text(encoding="utf-8") + defaults)
    own = "defaults: {pool: null, queue: small}\ntasks:\n"
    write(project / "pipelines/orders.yaml", ORDERS.replace("tasks:\n", own))
    built, exported = both(project, "orders")
    assert stored(exported) == stored(built)
    for dag in (built, exported):
        found = {
            task.task_id: (task.retries, task.retry_delay, task.pool, task.queue)
            for task in dag.tasks
        }
        inherited = (6, timedelta(minutes=7), "default_pool", "small")
        assert found.pop("publish") == (2, timedelta(seconds=90), "warehouse", "large")
        assert found.pop("wait") == (4, *inherited[1:])
        assert set(found.values()) == {inherited}


def test_the_shell_tasks_of_an_exported_dag_do_the_same(project: Path) -> None:
    built, exported = both(project, "orders")
    for dag in (built, exported):
        dag.resolve_template_files()
        assert run(dag.get_task("publish")) == "ran 6 {{ day }}"
        assert run(dag.get_task("read_marker")) == "in the folder of the pipeline"


def test_an_exported_dag_still_works_from_another_place(project: Path, tmp_path: Path) -> None:
    result = export_pipelines([project / "pipelines"], output_dir=project / "exported")
    assert not result.has_errors
    # A deployment keeps the two folders at the same places from each other.
    deployed = tmp_path / "deployed"
    deployed.mkdir()
    (project / "exported").rename(deployed / "exported")
    (project / "pipelines").rename(deployed / "pipelines")
    dag = runpy.run_path(str(deployed / "exported/orders.py"))["dag"]
    dag.resolve_template_files()
    assert run(dag.get_task("read_marker")) == "in the folder of the pipeline"


def test_both_refuse_an_argument_that_the_callable_does_not_have(project: Path) -> None:
    # Airflow would leave the argument out, and the task would fail or run with a default.
    misspelt = ORDERS.replace('        day: "{{ ds }}"', '        dayy: "{{ ds }}"')
    assert misspelt != ORDERS
    write(project / "pipelines/orders.yaml", misspelt)
    result = export_pipelines([project / "pipelines"], output_dir=project / "exported")
    assert not result.has_errors

    with pytest.raises(DagBuildError) as built:
        DAGFactory(project / "pipelines").build_all()
    with pytest.raises(TypeError) as exported:
        runpy.run_path(str(project / "exported/orders.py"))

    assert str(exported.value) == str(built.value)
    assert "unexpected keyword argument 'dayy'" in str(built.value)
    # Airflow shows the message as an import error of the exported file.
    bag = DagBag(project / "exported", safe_mode=True)
    assert list(bag.dags) == []
    (shown,) = bag.import_errors.values()
    assert str(built.value) in shown


def test_an_exported_container_dag_is_stored_like_the_dag_of_the_factory(project: Path) -> None:
    pytest.importorskip("dagfoundry_plugins")
    folder = project / "etl"
    write(folder / "catalog.json", json.dumps(CATALOG))
    write(
        folder / "dagfoundry.yaml",
        "version: 1\n"
        "catalogs:\n"
        "  - catalog.json\n"
        "container_runtime:\n"
        "  image: dagfoundry-container:test\n"
        "  environment: test\n"
        "  release: rel-001\n"
        "  store: staging\n",
    )
    write(folder / "customers.yaml", CUSTOMERS)
    result = export_pipelines([folder], output_dir=project / "exported")
    assert not result.has_errors
    exported = runpy.run_path(str(project / "exported/customers.py"))["dag"]
    # Any, because the type of an Airflow operator does not have what the plugin adds to it.
    built: Any = DAGFactory(folder).build_all()["customers"]

    assert stored(exported) == stored(built)
    for task_id in ("extract", "notify"):
        ours, theirs = exported.get_task(task_id), built.get_task(task_id)
        assert ours.runtime == theirs.runtime
        assert ours.expected_outputs == theirs.expected_outputs
    assert built.get_task("notify").expected_outputs == ()
    extract = built.get_task("extract")
    assert (extract.execution_timeout, extract.pool) == (timedelta(hours=2), "warehouse")
