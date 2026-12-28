"""Tests for standalone Python DAG export, deployment manifest, and `dagfoundry export` CLI."""

from __future__ import annotations

import ast
import json
import os
import runpy
import subprocess
import sys
import types
from datetime import timedelta
from pathlib import Path
from typing import Any, Self

import pytest

from dagfoundry.exporters.python import ExportError, export_pipelines

PINNED_IMAGE = "ghcr.io/dagfoundry/dagfoundry-container@sha256:" + "a" * 64

SAMPLE_CATALOG: dict[str, Any] = {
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
                    "DatabaseExtractArgs": {
                        "type": "object",
                        "properties": {"table": {"type": "string"}},
                        "required": ["table"],
                        "additionalProperties": False,
                    },
                },
                "type": "object",
                "properties": {
                    "arguments": {"$ref": "#/$defs/DatabaseExtractArgs"},
                    "bindings": {"$ref": "#/$defs/SourceBinding"},
                    "inputs": {"$ref": "#/$defs/Empty"},
                },
            },
        },
        "quality.validate@1": {
            "outputs": {
                "$defs": {"Records": {"type": "object", "title": "Records"}},
                "type": "object",
                "properties": {"records": {"$ref": "#/$defs/Records"}},
                "required": ["records"],
                "additionalProperties": False,
            },
            "request": {
                "$defs": {
                    "Records": {"type": "object", "title": "Records"},
                    "RecordsPort": {
                        "type": "object",
                        "properties": {"records": {"$ref": "#/$defs/Records"}},
                        "required": ["records"],
                        "additionalProperties": False,
                    },
                    "StoreBinding": {
                        "type": "object",
                        "properties": {"store": {"type": "string"}},
                        "required": ["store"],
                        "additionalProperties": False,
                    },
                    "Validation": {
                        "type": "object",
                        "properties": {"checks": {"type": "array"}},
                        "required": ["checks"],
                        "additionalProperties": False,
                    },
                },
                "type": "object",
                "properties": {
                    "arguments": {"$ref": "#/$defs/Validation"},
                    "bindings": {"$ref": "#/$defs/StoreBinding"},
                    "inputs": {"$ref": "#/$defs/RecordsPort"},
                },
            },
        },
        "warehouse.load@1": {
            "outputs": {
                "$defs": {"WriteReceipt": {"type": "object", "title": "WriteReceipt"}},
                "type": "object",
                "properties": {"receipt": {"$ref": "#/$defs/WriteReceipt"}},
                "required": ["receipt"],
                "additionalProperties": False,
            },
            "request": {
                "$defs": {
                    "Records": {"type": "object", "title": "Records"},
                    "RecordsPort": {
                        "type": "object",
                        "properties": {"records": {"$ref": "#/$defs/Records"}},
                        "required": ["records"],
                        "additionalProperties": False,
                    },
                    "TargetBinding": {
                        "type": "object",
                        "properties": {"store": {"type": "string"}, "target": {"type": "string"}},
                        "required": ["store", "target"],
                        "additionalProperties": False,
                    },
                    "LoadSpec": {
                        "type": "object",
                        "properties": {"table": {"type": "string"}},
                        "required": ["table"],
                        "additionalProperties": False,
                    },
                },
                "type": "object",
                "properties": {
                    "arguments": {"$ref": "#/$defs/LoadSpec"},
                    "bindings": {"$ref": "#/$defs/TargetBinding"},
                    "inputs": {"$ref": "#/$defs/RecordsPort"},
                },
            },
        },
    },
}


def _write_etl_project(tmp_path: Path, *, image: str = PINNED_IMAGE) -> Path:
    (tmp_path / "catalog.json").write_text(json.dumps(SAMPLE_CATALOG), encoding="utf-8")
    (tmp_path / "dagfoundry.yaml").write_text(
        "version: 1\n"
        "catalogs:\n"
        "  - catalog.json\n"
        "container_runtime:\n"
        f"  image: {image}\n"
        "  environment: prod\n"
        "  release: rel-001\n"
        "  store: staging\n",
        encoding="utf-8",
    )
    pipeline = tmp_path / "customer_etl.yaml"
    pipeline.write_text(
        """version: 1
pipeline:
  name: customer_etl
  owner: data-eng
  timezone: America/New_York
  start_date: "2026-01-01"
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
  validate:
    uses: quality.validate@1
    with:
      records: {from: extract, output: records}
      checks: []
  load:
    uses: warehouse.load@1
    bindings:
      target: warehouse_write
    with:
      records: {from: validate, output: records}
      table: dim_customers
""",
        encoding="utf-8",
    )
    return pipeline


def test_export_container_pipeline_generates_valid_python_and_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = _write_etl_project(tmp_path)
    out_dir = tmp_path / "dist"

    result = export_pipelines(
        [pipeline],
        output_dir=out_dir,
        attach_tracking=True,
        require_digest=True,
    )
    assert not result.has_errors
    dag_file = out_dir / "customer_etl.py"
    manifest_file = out_dir / "manifest.json"
    assert dag_file.exists()
    assert manifest_file.exists()

    source = dag_file.read_text(encoding="utf-8")
    ast.parse(source)
    assert "from dagfoundry_plugins.operators.docker import DagFoundryDockerOperator" in source
    assert "from dagfoundry_plugins.timetables.nyse import NYSETimetable" in source
    assert "from dagfoundry_plugins.tracking import attach_run_tracking" in source
    assert "extract.output['records']" in source
    assert "validate.output['records']" in source
    assert "attach_run_tracking(dag)" in source

    manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    assert manifest["manifest_version"] == 1
    assert manifest["tracking_enabled"] is True
    assert manifest["container_images"] == [PINNED_IMAGE]
    assert set(manifest["runtime_dependencies"]) >= {
        "apache-airflow",
        "dagfoundry-plugins",
        "dagfoundry-plugins[docker]",
    }
    assert manifest["pipelines"][0]["dag_id"] == "customer_etl"
    assert manifest["pipelines"][0]["container_image"] == PINNED_IMAGE

    # Determinism: exporting a second time produces identical bytes.
    out_dir_2 = tmp_path / "dist2"
    export_pipelines([pipeline], output_dir=out_dir_2, attach_tracking=True, require_digest=True)
    assert (out_dir_2 / "customer_etl.py").read_text(encoding="utf-8") == source
    assert (out_dir_2 / "manifest.json").read_text(encoding="utf-8") == manifest_file.read_text(
        encoding="utf-8"
    )

    # Execute generated DAG module against lightweight stubs to verify runtime wiring.
    created_ops: dict[str, Any] = {}
    tracked_dags: list[Any] = []

    class FakeDAG:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def __enter__(self) -> Self:
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

    class FakeDockerOp:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.upstreams: list[Any] = []
            self.output = {"records": f"<XCom:{kwargs['task_id']}.records>"}
            created_ops[kwargs["task_id"]] = self

        def set_upstream(self, items: list[Any]) -> None:
            self.upstreams.extend(items)

    class FakeNYSE:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    class FakeRuntime:
        @classmethod
        def from_value(cls, value: Any) -> Any:
            return value

    for name, attrs in (
        ("airflow", {}),
        ("airflow.sdk", {"DAG": FakeDAG}),
        ("dagfoundry_plugins", {}),
        ("dagfoundry_plugins.operators", {}),
        ("dagfoundry_plugins.operators.docker", {"DagFoundryDockerOperator": FakeDockerOp}),
        ("dagfoundry_plugins.protocol", {"ContainerRuntime": FakeRuntime}),
        ("dagfoundry_plugins.timetables", {}),
        ("dagfoundry_plugins.timetables.nyse", {"NYSETimetable": FakeNYSE}),
        ("dagfoundry_plugins.tracking", {"attach_run_tracking": tracked_dags.append}),
    ):
        mod = types.ModuleType(name)
        for attr, val in attrs.items():
            setattr(mod, attr, val)
        monkeypatch.setitem(sys.modules, name, mod)

    ns: dict[str, Any] = {}
    exec(compile(source, str(dag_file), "exec"), ns)  # noqa: S102
    assert len(tracked_dags) == 1
    assert isinstance(ns["dag"].kwargs["schedule"], FakeNYSE)
    assert created_ops["validate"].kwargs["inputs"] == {"records": "<XCom:extract.records>"}
    assert created_ops["load"].kwargs["inputs"] == {"records": "<XCom:validate.records>"}
    assert created_ops["load"].kwargs["bindings"] == {"target": "warehouse_write"}


def test_require_digest_rejects_mutable_image_tag(tmp_path: Path) -> None:
    pipeline = _write_etl_project(tmp_path, image="dagfoundry-container:dev")
    with pytest.raises(ExportError, match="@sha256"):
        export_pipelines([pipeline], output_dir=tmp_path / "dist", require_digest=True)
    assert not (tmp_path / "dist").exists()


def test_validation_failure_writes_no_files(tmp_path: Path) -> None:
    bad = tmp_path / "bad.yaml"
    bad.write_text("version: 1\ntasks: {}\n", encoding="utf-8")
    out_dir = tmp_path / "dist"
    result = export_pipelines([bad], output_dir=out_dir)
    assert result.has_errors
    assert not out_dir.exists()


def test_export_cli_writes_bundle_and_json_manifest(tmp_path: Path) -> None:
    pipeline = _write_etl_project(tmp_path)
    out_dir = tmp_path / "bundle"
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "dagfoundry.cli",
            "export",
            str(pipeline),
            "--output",
            str(out_dir),
            "--tracking",
            "--require-digest",
            "--format",
            "json",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr
    manifest = json.loads(completed.stdout)
    assert manifest["container_images"] == [PINNED_IMAGE]
    assert (out_dir / "customer_etl.py").exists()
    assert (out_dir / "manifest.json").exists()


class _Operator:
    """Stands in for an Airflow operator, and keeps what it was created with."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.args = args
        self.kwargs = kwargs
        self.upstream: list[Any] = []

    def set_upstream(self, tasks: list[Any]) -> None:
        self.upstream.extend(tasks)


class _Dag(_Operator):
    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_error: object) -> None:
        return None


def _load(file: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Run an exported file with stand-ins for Airflow, and return the names that it defines."""
    modules = {
        "airflow.sdk": ("DAG", "CronTriggerTimetable"),
        "airflow.providers.standard.operators.bash": ("BashOperator",),
        "airflow.providers.standard.operators.empty": ("EmptyOperator",),
        "airflow.providers.standard.operators.python": ("PythonOperator",),
        "airflow.providers.common.sql.operators.sql": ("SQLExecuteQueryOperator",),
    }
    for module_name, names in modules.items():
        parts = module_name.split(".")
        for end in range(1, len(parts)):
            monkeypatch.setitem(sys.modules, ".".join(parts[:end]), types.ModuleType(parts[end]))
        module = types.ModuleType(module_name)
        for name in names:
            setattr(module, name, type(name, (_Dag if name == "DAG" else _Operator,), {}))
        monkeypatch.setitem(sys.modules, module_name, module)
    return runpy.run_path(str(file))


def _write_pipeline(folder: Path, name: str, tasks: str, schedule: str = "@daily") -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    file = folder / f"{name}.yaml"
    file.write_text(
        "version: 1\n"
        "pipeline:\n"
        f"  name: {name}\n"
        f'  schedule: "{schedule}"\n'
        '  start_date: "2026-01-01"\n'
        f"tasks:\n{tasks}",
        encoding="utf-8",
    )
    return file


SHELL_TASKS = """\
  publish:
    uses: shell.run@1
    with:
      command: ./publish.sh
  report:
    uses: shell.run@1
    with:
      command: echo done
    needs: [publish]
"""


def test_a_shell_command_runs_in_the_folder_of_its_pipeline_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "pipelines"
    _write_pipeline(folder, "orders", SHELL_TASKS)

    result = export_pipelines([folder], output_dir=tmp_path / "dist")

    names = _load(tmp_path / "dist/orders.py", monkeypatch)
    assert names["publish"].kwargs == {
        "task_id": "publish",
        # Airflow would load a command that ends in ".sh" from a file. The space prevents that.
        "bash_command": "./publish.sh ",
        "cwd": os.path.abspath(folder),
    }
    assert names["report"].kwargs["bash_command"] == "echo done"
    # The file finds the folder from its own place, so it is the same on every machine.
    source = result.files["orders.py"]
    assert "'../pipelines'" in source
    assert tmp_path.name not in source
    assert result.manifest["pipelines"][0]["pipeline_folder"] == "../pipelines"


def test_an_exported_file_finds_the_pipeline_folder_from_another_place(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "pipelines"
    _write_pipeline(folder, "orders", SHELL_TASKS)
    export_pipelines([folder], output_dir=tmp_path / "dist")

    deployed = tmp_path / "deployed"
    deployed.mkdir()
    (tmp_path / "dist").rename(deployed / "dist")
    folder.rename(deployed / "pipelines")

    names = _load(deployed / "dist/orders.py", monkeypatch)
    assert names["publish"].kwargs["cwd"] == os.path.abspath(deployed / "pipelines")


def test_without_an_output_folder_the_file_names_the_pipeline_folder_in_full(
    tmp_path: Path,
) -> None:
    folder = tmp_path / "pipelines"
    _write_pipeline(folder, "orders", SHELL_TASKS)

    result = export_pipelines([folder])

    full = Path(os.path.abspath(folder)).as_posix()
    assert repr(full) in result.files["orders.py"]
    assert result.manifest["pipelines"][0]["pipeline_folder"] == full


def test_a_pipeline_without_a_shell_task_needs_no_folder(tmp_path: Path) -> None:
    _write_pipeline(tmp_path / "pipelines", "orders", "  only:\n    uses: empty.run@1\n")

    result = export_pipelines([tmp_path / "pipelines"], output_dir=tmp_path / "dist")

    assert "PIPELINE_FOLDER" not in result.files["orders.py"]
    assert "import os" not in result.files["orders.py"]
    assert result.manifest["pipelines"][0]["pipeline_folder"] is None


def test_a_query_that_ends_like_a_file_name_is_not_loaded_from_a_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "pipelines"
    _write_pipeline(
        folder,
        "orders",
        "  archive:\n"
        "    uses: sql.execute@1\n"
        "    with:\n"
        "      connection: warehouse\n"
        "      query: SELECT * FROM raw.json\n"
        "  extract:\n"
        "    uses: sql.execute@1\n"
        "    with:\n"
        "      connection: warehouse\n"
        "      query: extract.sql\n"
        "  load:\n"
        "    uses: sql.execute@1\n"
        "    with:\n"
        "      connection: warehouse\n"
        "      query: load.sql\n",
    )
    (folder / "extract.sql").write_text("SELECT * FROM archive.sql", encoding="utf-8")
    (folder / "load.sql").write_text("SELECT 1;\n", encoding="utf-8")

    export_pipelines([folder], output_dir=tmp_path / "dist")

    names = _load(tmp_path / "dist/orders.py", monkeypatch)
    assert names["archive"].kwargs["sql"] == "SELECT * FROM raw.json "
    assert names["extract"].kwargs["sql"] == "SELECT * FROM archive.sql "
    assert names["load"].kwargs["sql"] == "SELECT 1;\n"


def test_a_change_in_one_pipeline_leaves_the_file_of_another(tmp_path: Path) -> None:
    folder = tmp_path / "pipelines"
    _write_pipeline(folder, "orders", SHELL_TASKS)
    _write_pipeline(folder, "payments", "  only:\n    uses: empty.run@1\n", schedule="0 2 * * *")
    before = export_pipelines([folder], output_dir=tmp_path / "dist")

    _write_pipeline(folder, "payments", "  only:\n    uses: empty.run@1\n", schedule="0 3 * * *")
    after = export_pipelines([folder], output_dir=tmp_path / "dist")

    assert after.files["orders.py"] == before.files["orders.py"]
    assert after.files["payments.py"] != before.files["payments.py"]
    orders, payments = after.manifest["pipelines"]
    assert orders == before.manifest["pipelines"][0]
    # Each file names the plan of its own pipeline. The manifest names the plan of them all.
    assert f"# Plan SHA-256: {orders['plan_sha256']}\n" in after.files["orders.py"]
    assert f"# Plan SHA-256: {payments['plan_sha256']}\n" in after.files["payments.py"]
    assert after.manifest["plan_sha256"] != before.manifest["plan_sha256"]


def test_the_files_do_not_depend_on_where_the_command_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "project/pipelines"
    _write_pipeline(folder, "orders", SHELL_TASKS)
    with_full_paths = export_pipelines([folder], output_dir=tmp_path / "project/dist")

    monkeypatch.chdir(tmp_path / "project")
    with_short_paths = export_pipelines([Path("pipelines")], output_dir=Path("dist"))

    assert with_short_paths.files == with_full_paths.files
    assert "# Source: ../pipelines/orders.yaml\n" in with_full_paths.files["orders.py"]


def test_a_task_named_like_an_import_does_not_replace_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "pipelines"
    folder.mkdir()
    (folder / "dagfoundry.yaml").write_text(
        "version: 1\ncallables:\n  clean: export_test_jobs:clean\n", encoding="utf-8"
    )
    _write_pipeline(
        folder,
        "orders",
        "  BashOperator:\n"
        "    uses: shell.run@1\n"
        "    with:\n"
        "      command: echo first\n"
        "  second:\n"
        "    uses: shell.run@1\n"
        "    with:\n"
        "      command: echo second\n"
        "    needs: [BashOperator]\n"
        "  _callable_clean:\n"
        "    uses: empty.run@1\n"
        "  clean:\n"
        "    uses: python.call@1\n"
        "    with:\n"
        "      callable: clean\n"
        "      arguments: {day: monday}\n"
        "    needs: [_callable_clean]\n"
        "  os:\n"
        "    uses: empty.run@1\n"
        "  inspect:\n"
        "    uses: empty.run@1\n"
        "  _check_arguments:\n"
        "    uses: empty.run@1\n",
    )
    jobs = types.ModuleType("export_test_jobs")
    jobs.clean = lambda day: None  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "export_test_jobs", jobs)

    export_pipelines([folder], output_dir=tmp_path / "dist")

    names = _load(tmp_path / "dist/orders.py", monkeypatch)
    by_task = {
        value.kwargs["task_id"]: value
        for value in names.values()
        if isinstance(value, _Operator) and "task_id" in value.kwargs
    }
    assert set(by_task) == {
        "BashOperator",
        "second",
        "_callable_clean",
        "clean",
        "os",
        "inspect",
        "_check_arguments",
    }
    assert by_task["second"].upstream == [by_task["BashOperator"]]
    assert type(by_task["second"]) is type(by_task["BashOperator"])
    assert by_task["clean"].kwargs["python_callable"] is jobs.clean
    assert by_task["clean"].kwargs["op_kwargs"] == {"day": "monday"}
    assert by_task["second"].kwargs["cwd"] == os.path.abspath(folder)


def test_a_container_task_without_outputs_expects_none(tmp_path: Path) -> None:
    pipeline = _write_etl_project(tmp_path)
    catalog = json.loads(json.dumps(SAMPLE_CATALOG))
    catalog["operations"]["warehouse.load@1"]["outputs"] = {
        "type": "object",
        "properties": {},
        "additionalProperties": False,
    }
    (tmp_path / "catalog.json").write_text(json.dumps(catalog), encoding="utf-8")

    result = export_pipelines([pipeline], output_dir=tmp_path / "dist")

    # Without the argument, the operator would accept any output.
    load = result.files["customer_etl.py"].split("load = DagFoundryDockerOperator(")[1]
    assert "expected_outputs=()," in load.split("\n    )")[0]


def _export_python_task(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    arguments: str,
    import_path: str = "export_test_jobs:clean",
) -> Path:
    """Export a pipeline whose one task calls `clean(day="none")`, and return the file."""
    folder = tmp_path / "pipelines"
    folder.mkdir()
    (folder / "dagfoundry.yaml").write_text(
        f"version: 1\ncallables:\n  clean: {import_path}\n", encoding="utf-8"
    )
    _write_pipeline(
        folder,
        "orders",
        f"  tidy:\n    uses: python.call@1\n    with:\n      callable: clean\n{arguments}",
    )

    def clean(day: str = "none") -> str:
        return day

    jobs = types.ModuleType("export_test_jobs")
    jobs.clean = clean  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "export_test_jobs", jobs)
    assert not export_pipelines([folder], output_dir=tmp_path / "dist").has_errors
    return tmp_path / "dist/orders.py"


def test_an_exported_file_refuses_an_argument_that_the_callable_does_not_have(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Airflow would leave the argument out and run the task with the default of `day`.
    file = _export_python_task(tmp_path, monkeypatch, "      arguments: {dayy: monday}\n")

    with pytest.raises(TypeError) as caught:
        _load(file, monkeypatch)

    # The Airflow adapter gives the same message when DAGFactory builds the DAG.
    assert str(caught.value) == (
        'Task "tidy" of pipeline "orders" cannot call "clean": '
        "got an unexpected keyword argument 'dayy'."
    )


def test_an_exported_file_passes_the_arguments_that_the_callable_has(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = _export_python_task(tmp_path, monkeypatch, '      arguments: {day: "{{ ds }}"}\n')

    assert _load(file, monkeypatch)["tidy"].kwargs["op_kwargs"] == {"day": "{{ ds }}"}


def test_an_exported_file_does_not_check_a_callable_that_does_not_describe_its_arguments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = _export_python_task(
        tmp_path, monkeypatch, "      arguments: {day: monday}\n", import_path="builtins:dict"
    )

    tidy = _load(file, monkeypatch)["tidy"]
    assert tidy.kwargs["python_callable"] is dict
    assert tidy.kwargs["op_kwargs"] == {"day": "monday"}


def test_a_python_task_without_arguments_gets_no_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = _export_python_task(tmp_path, monkeypatch, "")

    source = file.read_text(encoding="utf-8")
    assert "_check_arguments" not in source
    assert "import inspect" not in source
    assert _load(file, monkeypatch)["tidy"].kwargs["op_kwargs"] == {}


def test_operator_classes_with_the_same_name_do_not_replace_each_other(
    tmp_path: Path,
) -> None:
    folder = tmp_path / "pipelines"
    _write_pipeline(
        folder,
        "orders",
        "  Copy:\n"
        "    uses: airflow.operator@1\n"
        "    with: {class: first.jobs.Copy, arguments: {source: a, from: b}}\n"
        "    retries: 2\n"
        "  second:\n"
        "    uses: airflow.operator@1\n"
        "    with: {class: second.jobs.Copy}\n"
        "  third:\n"
        "    uses: airflow.operator@1\n"
        "    with: {class: third.jobs.DAG}\n"
        "  fourth:\n"
        "    uses: airflow.operator@1\n"
        "    with: {class: airflow.providers.standard.operators.bash.BashOperator}\n"
        "  fifth:\n"
        "    uses: shell.run@1\n"
        "    with: {command: ls}\n",
    )

    result = export_pipelines([folder], output_dir=tmp_path / "dist")

    source = result.files["orders.py"]
    for line in (
        "from first.jobs import Copy",
        "from second.jobs import Copy as Copy_2",
        "from third.jobs import DAG as DAG_2",
        "    second = Copy_2(",
        "    third = DAG_2(",
        "    fourth = BashOperator(",
    ):
        assert f"{line}\n" in source
    assert source.count("import BashOperator") == 1
    # The task named Copy gets another variable, and "from" cannot be written as a keyword.
    assert (
        "    Copy_3 = Copy(\n"
        "        task_id='Copy',\n"
        "        source='a',\n"
        "        **{'from': 'b'},\n"
        "        retries=2,\n"
        "    )\n"
    ) in source
    assert result.manifest["pipelines"][0]["operator_classes"] == [
        "airflow.providers.standard.operators.bash.BashOperator",
        "first.jobs.Copy",
        "second.jobs.Copy",
        "third.jobs.DAG",
    ]


def test_an_exported_file_has_the_task_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "pipelines"
    _write_pipeline(
        folder,
        "orders",
        "  timedelta:\n"
        "    uses: empty.run@1\n"
        "    retry_delay: 0s\n"
        "    execution_timeout: 1w1h30m\n"
        "    depends_on_past: false\n",
    )
    _write_pipeline(folder, "plain", "  only:\n    uses: empty.run@1\n")

    result = export_pipelines([folder], output_dir=tmp_path / "dist")

    assert (
        "        execution_timeout=timedelta(days=7, hours=1, minutes=30),\n"
        in (result.files["orders.py"])
    )
    assert "timedelta" not in result.files["plain.py"]
    operator = _load(tmp_path / "dist/orders.py", monkeypatch)["timedelta_2"]
    assert operator.kwargs["retry_delay"] == timedelta(0)
    assert operator.kwargs["depends_on_past"] is False
