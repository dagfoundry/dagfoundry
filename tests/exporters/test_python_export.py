"""Tests for standalone Python DAG export, deployment manifest, and `dagfoundry export` CLI."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
import types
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
