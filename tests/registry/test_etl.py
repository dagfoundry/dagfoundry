"""Tests for ETL container catalog loading, typed port references, and container adapter."""

from __future__ import annotations

import json
import sys
import types
from pathlib import Path
from typing import Any

import pytest

from dagfoundry.airflow.docker import create_container_operator
from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.core.models import ObjectValue, OutputRef, TaskSpec, freeze_mapping
from dagfoundry.registry.etl import CatalogLoadError, load_etl_catalog, parse_etl_catalog
from dagfoundry.testing import PipelineTest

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
                        "properties": {
                            "table": {"anyOf": [{"type": "string"}, {"type": "null"}]},
                            "query": {"anyOf": [{"type": "string"}, {"type": "null"}]},
                        },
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
                        "properties": {
                            "checks": {
                                "type": "array",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "kind": {"type": "string"},
                                        "column": {"type": "string"},
                                    },
                                    "required": ["kind", "column"],
                                    "additionalProperties": False,
                                },
                            },
                            "engine": {"enum": ["python", "duckdb", "polars"]},
                        },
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
        "transform.append@1": {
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
                    "RecordsListPort": {
                        "type": "object",
                        "properties": {
                            "datasets": {
                                "type": "array",
                                "items": {"$ref": "#/$defs/Records"},
                            }
                        },
                        "required": ["datasets"],
                        "additionalProperties": False,
                    },
                    "StoreBinding": {
                        "type": "object",
                        "properties": {"store": {"type": "string"}},
                        "required": ["store"],
                        "additionalProperties": False,
                    },
                    "AppendSpec": {
                        "type": "object",
                        "properties": {"schema_mode": {"enum": ["strict", "union"]}},
                        "additionalProperties": False,
                    },
                },
                "type": "object",
                "properties": {
                    "arguments": {"$ref": "#/$defs/AppendSpec"},
                    "bindings": {"$ref": "#/$defs/StoreBinding"},
                    "inputs": {"$ref": "#/$defs/RecordsListPort"},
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
                        "properties": {
                            "table": {"type": "string"},
                            "mode": {"enum": ["append", "replace"]},
                        },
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


def _write_project(tmp_path: Path, pipeline_yaml: str) -> Path:
    (tmp_path / "catalog.json").write_text(json.dumps(SAMPLE_CATALOG), encoding="utf-8")
    (tmp_path / "dagfoundry.yaml").write_text(
        "version: 1\n"
        "catalogs:\n"
        "  - catalog.json\n"
        "container_runtime:\n"
        "  image: dagfoundry-container:dev\n"
        "  environment: pilot\n"
        "  release: rel-001\n"
        "  store: staging\n",
        encoding="utf-8",
    )
    pipeline = tmp_path / "pipeline.yaml"
    pipeline.write_text(pipeline_yaml, encoding="utf-8")
    return pipeline


def test_parse_etl_catalog_extracts_ports_and_bindings() -> None:
    ops = {op.reference: op for op in parse_etl_catalog(SAMPLE_CATALOG)}
    assert set(ops) == {
        "database.extract@1",
        "quality.validate@1",
        "transform.append@1",
        "warehouse.load@1",
    }
    extract = ops["database.extract@1"]
    assert extract.kind == "container"
    assert extract.input_ports == ()
    assert [(p.name, p.port_type) for p in extract.output_ports] == [("records", "Records")]
    assert set(extract.binding_keys) == {"store", "source"}

    append = ops["transform.append@1"]
    assert [(p.name, p.port_type, p.is_list) for p in append.input_ports] == [
        ("datasets", "Records", True)
    ]


def test_parse_etl_catalog_rejects_bad_protocol(tmp_path: Path) -> None:
    bad = tmp_path / "bad.json"
    bad.write_text('{"protocol": 2, "operations": {}}', encoding="utf-8")
    with pytest.raises(CatalogLoadError, match="Unsupported container catalog protocol"):
        load_etl_catalog(bad)


def test_compile_container_pipeline_with_typed_ports_and_bindings(tmp_path: Path) -> None:
    pipeline = _write_project(
        tmp_path,
        """version: 1
pipeline:
  name: customer_etl
  schedule: "@daily"
  start_date: "2026-01-01"
tasks:
  extract_a:
    uses: database.extract@1
    bindings:
      source: customers_a
    with:
      table: customers_a
  extract_b:
    uses: database.extract@1
    bindings:
      source: customers_b
    with:
      table: customers_b
  merged:
    uses: transform.append@1
    with:
      datasets:
        - {from: extract_a, output: records}
        - {from: extract_b, output: records}
      schema_mode: union
  validate:
    uses: quality.validate@1
    with:
      records: {from: merged, output: records}
      checks:
        - kind: not_null
          column: customer_id
  load:
    uses: warehouse.load@1
    bindings:
      target: warehouse_write
    with:
      records: {from: validate, output: records}
      table: dim_customers
      mode: replace
""",
    )
    result = compile_pipelines([pipeline])
    assert result.diagnostics == ()
    (compiled,) = result.pipelines
    assert compiled.container_runtime is not None
    assert len(compiled.operations) == 4

    tasks = {task.task_id: task for task in compiled.model.tasks}
    assert tasks["merged"].dependencies == ("extract_a", "extract_b")
    assert tasks["validate"].dependencies == ("merged",)
    assert tasks["load"].dependencies == ("validate",)
    assert tasks["load"].bindings == ObjectValue((("target", "warehouse_write"),))
    assert dict(tasks["validate"].parameters.fields)["records"] == OutputRef("merged", "records")
    assert dict(tasks["merged"].parameters.fields)["datasets"] == (
        OutputRef("extract_a", "records"),
        OutputRef("extract_b", "records"),
    )

    helper = PipelineTest.load(pipeline)
    helper.assert_dependency("extract_a", "merged")
    helper.assert_dependency("validate", "load")


def test_typed_port_validation_catches_bad_producer_port_and_type(tmp_path: Path) -> None:
    pipeline = _write_project(
        tmp_path,
        """version: 1
pipeline:
  name: broken_ports
  schedule: null
  start_date: "2026-01-01"
tasks:
  extract:
    uses: database.extract@1
    with:
      table: customers
  load:
    uses: warehouse.load@1
    with:
      records: {from: extract, output: records}
      table: dim_customers
  bad_type:
    uses: quality.validate@1
    with:
      records: {from: load, output: receipt}
      checks: []
  bad_port:
    uses: quality.validate@1
    with:
      records: {from: extract, output: nonexistent}
      checks: []
  bad_producer:
    uses: quality.validate@1
    with:
      records: {from: missing_task, output: records}
      checks: []
""",
    )
    result = compile_pipelines([pipeline])
    found = [(d.code, d.path, d.message) for d in result.diagnostics]
    assert (
        "DF303",
        ("tasks", "bad_type", "with", "records"),
        'Expected a "Records" output, found "WriteReceipt".',
    ) in found
    assert (
        "DF303",
        ("tasks", "bad_port", "with", "records", "output"),
        'Task "extract" has no output "nonexistent".',
    ) in found
    assert (
        "DF101",
        ("tasks", "bad_producer", "with", "records", "from"),
        'Unknown task "missing_task".',
    ) in found


def test_port_reference_cycle_is_detected(tmp_path: Path) -> None:
    pipeline = _write_project(
        tmp_path,
        """version: 1
pipeline:
  name: port_cycle
  schedule: null
  start_date: "2026-01-01"
tasks:
  a:
    uses: quality.validate@1
    with:
      records: {from: b, output: records}
      checks: []
  b:
    uses: quality.validate@1
    with:
      records: {from: a, output: records}
      checks: []
""",
    )
    result = compile_pipelines([pipeline])
    assert [d.code for d in result.diagnostics] == ["DF203"]


def test_container_adapter_wires_inputs_arguments_and_bindings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeOperator:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.output = {
                "records": f"<XComArg:{kwargs['task_id']}.records>",
            }

    plugins_mod = types.ModuleType("dagfoundry_plugins")
    ops_mod = types.ModuleType("dagfoundry_plugins.operators")
    docker_mod = types.ModuleType("dagfoundry_plugins.operators.docker")
    docker_mod.DagFoundryDockerOperator = FakeOperator  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "dagfoundry_plugins", plugins_mod)
    monkeypatch.setitem(sys.modules, "dagfoundry_plugins.operators", ops_mod)
    monkeypatch.setitem(sys.modules, "dagfoundry_plugins.operators.docker", docker_mod)

    ops = {op.reference: op for op in parse_etl_catalog(SAMPLE_CATALOG)}
    extract_op = FakeOperator(task_id="extract")
    load_task = TaskSpec(
        task_id="load",
        operation="warehouse.load",
        operation_version=1,
        parameters=freeze_mapping(
            {"records": OutputRef("extract", "records"), "table": "dim_customers"}
        ),
        dependencies=("extract",),
        retries=2,
        bindings=freeze_mapping({"target": "warehouse_write"}),
    )

    runtime = {"image": "dagfoundry-container:dev", "environment": "pilot", "release": "r1"}
    created = create_container_operator(
        load_task,
        ops["warehouse.load@1"],
        label='Task "load" of pipeline "orders"',
        common={"task_id": "load", "retries": 2},
        operators={"extract": extract_op},
        container_runtime=runtime,
        error_type=RuntimeError,
    )
    assert isinstance(created, FakeOperator)
    assert created.kwargs == {
        "runtime": runtime,
        "operation": "warehouse.load@1",
        "arguments": {"table": "dim_customers"},
        "inputs": {"records": "<XComArg:extract.records>"},
        "bindings": {"target": "warehouse_write"},
        "expected_outputs": ("receipt",),
        "task_id": "load",
        "retries": 2,
    }

    with pytest.raises(RuntimeError, match="container_runtime"):
        create_container_operator(
            load_task,
            ops["warehouse.load@1"],
            label='Task "load" of pipeline "orders"',
            common={"task_id": "load"},
            operators={"extract": extract_op},
            container_runtime=None,
            error_type=RuntimeError,
        )
