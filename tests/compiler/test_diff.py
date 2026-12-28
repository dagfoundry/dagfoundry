"""Tests for change-impact diffing (`dagfoundry plan`) across YAML and canonical JSON plans."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.compiler.diff import (
    compare_paths,
    render_diff_json,
    render_diff_markdown,
    render_diff_text,
)
from dagfoundry.compiler.planner import render_plan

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


def _write_etl_dir(
    folder: Path,
    *,
    image: str,
    delay_minutes: int = 15,
    extract_table: str = "customers",
    load_target: str = "warehouse_v1",
    load_from: str = "validate",
    extra_dag: bool = False,
) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "catalog.json").write_text(json.dumps(SAMPLE_CATALOG), encoding="utf-8")
    (folder / "dagfoundry.yaml").write_text(
        "version: 1\n"
        "catalogs:\n"
        "  - catalog.json\n"
        "container_runtime:\n"
        f"  image: {image}\n"
        "  environment: prod\n"
        "  release: rel-1\n"
        "  store: staging\n",
        encoding="utf-8",
    )
    (folder / "customer_etl.yaml").write_text(
        f"""version: 1
pipeline:
  name: customer_etl
  timezone: America/New_York
  start_date: "2026-01-01"
  schedule:
    uses: exchange.nyse@1
    with:
      delay_minutes: {delay_minutes}
tasks:
  extract:
    uses: database.extract@1
    bindings:
      source: customers_read
    with:
      table: {extract_table}
  validate:
    uses: quality.validate@1
    with:
      records: {{from: extract, output: records}}
      checks: []
  load:
    uses: warehouse.load@1
    bindings:
      target: {load_target}
    with:
      records: {{from: {load_from}, output: records}}
      table: dim_customers
""",
        encoding="utf-8",
    )
    if extra_dag:
        (folder / "orders.yaml").write_text(
            """version: 1
pipeline:
  name: orders
  schedule: null
  start_date: "2026-01-01"
tasks:
  start:
    uses: empty.run@1
""",
            encoding="utf-8",
        )
    return folder


def test_reformatting_yaml_produces_no_behavioral_changes(tmp_path: Path) -> None:
    base = tmp_path / "base.yaml"
    proposed = tmp_path / "proposed.yaml"
    base.write_text(
        """version: 1
pipeline:
  name: orders
  schedule: "@daily"
  start_date: "2026-01-01"
  tags: [b, a]
tasks:
  extract:
    uses: shell.run@1
    with:
      command: echo hi
  load:
    uses: empty.run@1
    needs: [extract]
""",
        encoding="utf-8",
    )
    proposed.write_text(
        """# Comment and different ordering
version: 1
tasks:
  load: {needs: [extract], uses: empty.run@1}
  extract: {with: {command: echo hi}, uses: shell.run@1}
pipeline: {tags: [a, b, a], start_date: 2026-01-01, schedule: "@daily", name: orders}
""",
        encoding="utf-8",
    )
    comparison = compare_paths([base], [proposed])
    assert not comparison.has_errors
    assert comparison.diff is not None
    assert not comparison.diff.has_changes
    assert comparison.diff.unchanged_dags == ("orders",)
    assert "No changes" in render_diff_text(comparison.diff)


def test_direct_changes_are_separated_from_downstream_review(tmp_path: Path) -> None:
    img = "ghcr.io/dagfoundry/dagfoundry-container@sha256:" + "a" * 64
    base = _write_etl_dir(tmp_path / "base", image=img, extract_table="customers")
    proposed = _write_etl_dir(tmp_path / "proposed", image=img, extract_table="customers_v2")

    comparison = compare_paths([base], [proposed])
    assert not comparison.has_errors and comparison.diff is not None
    (dag,) = comparison.diff.modified_dags
    assert [t.task_id for t in dag.modified_tasks] == ["extract"]
    assert [(r.task_id, r.caused_by) for r in dag.downstream_review] == [
        ("load", ("extract",)),
        ("validate", ("extract",)),
    ]

    # Editing only the terminal task leaves downstream_review empty.
    proposed_leaf = _write_etl_dir(
        tmp_path / "proposed_leaf", image=img, load_target="warehouse_v2"
    )
    leaf_cmp = compare_paths([base], [proposed_leaf])
    assert leaf_cmp.diff is not None
    (leaf_dag,) = leaf_cmp.diff.modified_dags
    assert [t.task_id for t in leaf_dag.modified_tasks] == ["load"]
    assert [c.field for c in leaf_dag.modified_tasks[0].changes] == ["bindings"]
    assert leaf_dag.downstream_review == ()


def test_detects_schedule_output_ref_image_digest_and_added_removed_dags(tmp_path: Path) -> None:
    img_a = "ghcr.io/dagfoundry/dagfoundry-container@sha256:" + "a" * 64
    img_b = "ghcr.io/dagfoundry/dagfoundry-container@sha256:" + "b" * 64
    base = _write_etl_dir(tmp_path / "base", image=img_a, delay_minutes=15, extra_dag=False)
    proposed = _write_etl_dir(
        tmp_path / "proposed",
        image=img_b,
        delay_minutes=30,
        load_from="extract",
        extra_dag=True,
    )

    comparison = compare_paths([base], [proposed])
    assert not comparison.has_errors and comparison.diff is not None
    diff = comparison.diff
    assert diff.added_dags == ("orders",)
    assert diff.removed_dags == ()
    (dag,) = diff.modified_dags
    pipeline_fields = {c.field for c in dag.pipeline_changes}
    assert pipeline_fields == {"schedule", "container_image"}
    # Container image update marks all 3 container tasks, and load also changed parameters/deps.
    by_task = {t.task_id: {c.field for c in t.changes} for t in dag.modified_tasks}
    assert by_task["extract"] == {"container_image"}
    assert by_task["validate"] == {"container_image"}
    assert by_task["load"] == {"parameters", "dependencies", "container_image"}

    md = render_diff_markdown(diff)
    assert "## DagFoundry Plan" in md
    assert "### Added DAGs" in md
    assert "### Modified DAG: `customer_etl`" in md

    parsed_json = json.loads(render_diff_json(diff))
    assert parsed_json["summary"]["added_dags"] == 1
    assert parsed_json["summary"]["modified_dags"] == 1


def test_compare_saved_canonical_plan_json_files(tmp_path: Path) -> None:
    img = "ghcr.io/dagfoundry/dagfoundry-container@sha256:" + "a" * 64
    base_dir = _write_etl_dir(tmp_path / "base", image=img, delay_minutes=15)
    prop_dir = _write_etl_dir(tmp_path / "prop", image=img, delay_minutes=45)

    base_plan = tmp_path / "base.json"
    prop_plan = tmp_path / "prop.json"
    base_plan.write_text(
        render_plan(p.model for p in compile_pipelines([base_dir]).pipelines),
        encoding="utf-8",
    )
    prop_plan.write_text(
        render_plan(p.model for p in compile_pipelines([prop_dir]).pipelines),
        encoding="utf-8",
    )

    comparison = compare_paths([base_plan], [prop_plan])
    assert not comparison.has_errors and comparison.diff is not None
    (dag,) = comparison.diff.modified_dags
    assert [c.field for c in dag.pipeline_changes] == ["schedule"]


def test_plan_cli_outputs_markdown_json_and_fails_on_invalid_input(tmp_path: Path) -> None:
    img = "ghcr.io/dagfoundry/dagfoundry-container@sha256:" + "a" * 64
    base = _write_etl_dir(tmp_path / "base", image=img, extract_table="customers")
    proposed = _write_etl_dir(tmp_path / "proposed", image=img, extract_table="customers_v2")

    md_run = subprocess.run(
        [
            sys.executable,
            "-m",
            "dagfoundry.cli",
            "plan",
            str(proposed),
            "--base",
            str(base),
            "--format",
            "markdown",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert md_run.returncode == 0, md_run.stderr
    assert "**Downstream tasks to review**" in md_run.stdout

    json_run = subprocess.run(
        [
            sys.executable,
            "-m",
            "dagfoundry.cli",
            "plan",
            str(proposed),
            "--base",
            str(base),
            "--format",
            "json",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert json_run.returncode == 0, json_run.stderr
    assert json.loads(json_run.stdout)["summary"]["downstream_review_tasks"] == 2

    bad = tmp_path / "bad.yaml"
    bad.write_text("version: 1\ntasks: {}\n", encoding="utf-8")
    bad_run = subprocess.run(
        [sys.executable, "-m", "dagfoundry.cli", "plan", str(bad), "--base", str(base)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert bad_run.returncode == 1
