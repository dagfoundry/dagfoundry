"""Tests for change-impact diffing (`dagfoundry plan`) across YAML and canonical JSON plans."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.compiler.diff import (
    FieldChange,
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


def _write_builtin_dir(
    folder: Path,
    *,
    sql: str | bytes = "SELECT id FROM customers WHERE active;\n",
    callable_path: str = "jobs.tasks:clean",
) -> Path:
    (folder / "sql").mkdir(parents=True, exist_ok=True)
    if isinstance(sql, str):
        sql = sql.encode("utf-8")
    (folder / "sql" / "extract.sql").write_bytes(sql)
    (folder / "dagfoundry.yaml").write_text(
        f"version: 1\ncallables:\n  clean: {callable_path}\n", encoding="utf-8"
    )
    (folder / "customers.yaml").write_text(
        """version: 1
pipeline:
  name: customers
  schedule: "@daily"
  start_date: "2026-01-01"
tasks:
  extract:
    uses: sql.execute@1
    with:
      connection: warehouse
      query: sql/extract.sql
  clean:
    uses: python.call@1
    with:
      callable: clean
    needs: [extract]
  publish:
    uses: shell.run@1
    with:
      command: python publish.py
    needs: [clean]
""",
        encoding="utf-8",
    )
    return folder


def _task_changes(base: Path, proposed: Path) -> dict[str, list[tuple[str, Any, Any]]]:
    """Return the changes of each modified task of the only modified DAG."""
    comparison = compare_paths([base], [proposed])
    assert not comparison.has_errors and comparison.diff is not None
    (dag,) = comparison.diff.modified_dags
    return {
        task.task_id: [(c.field, c.before, c.after) for c in task.changes]
        for task in dag.modified_tasks
    }


def test_a_change_in_an_sql_file_is_a_change_of_its_task(tmp_path: Path) -> None:
    base = _write_builtin_dir(tmp_path / "base")
    proposed = _write_builtin_dir(tmp_path / "proposed", sql="DELETE FROM customers;\n")

    comparison = compare_paths([base], [proposed])
    assert comparison.diff is not None
    (dag,) = comparison.diff.modified_dags
    (task,) = dag.modified_tasks
    (change,) = task.changes
    assert (task.task_id, change.field) == ("extract", "query_file")
    assert change.before != change.after
    # A short hash, because nobody reads 64 digits in a report.
    assert all(len(value) == len("sha256:") + 12 for value in (change.before, change.after))
    assert [review.task_id for review in dag.downstream_review] == ["clean", "publish"]


def test_line_endings_of_an_sql_file_are_not_a_change(tmp_path: Path) -> None:
    base = _write_builtin_dir(tmp_path / "base", sql=b"SELECT 1\nFROM t;\n")
    proposed = _write_builtin_dir(tmp_path / "proposed", sql=b"SELECT 1\r\nFROM t;\r\n")

    comparison = compare_paths([base], [proposed])
    assert comparison.diff is not None
    assert not comparison.diff.has_changes


def test_an_sql_file_that_cannot_be_read_is_reported(tmp_path: Path) -> None:
    base = _write_builtin_dir(tmp_path / "base")
    proposed = _write_builtin_dir(tmp_path / "proposed")
    (proposed / "sql" / "extract.sql").unlink()

    (change,) = _task_changes(base, proposed)["extract"]
    assert (change[0], change[2]) == ("query_file", "unreadable")


def test_a_new_import_path_of_a_callable_is_a_change_of_its_task(tmp_path: Path) -> None:
    base = _write_builtin_dir(tmp_path / "base")
    proposed = _write_builtin_dir(tmp_path / "proposed", callable_path="jobs.other:drop_everything")

    assert _task_changes(base, proposed) == {
        "clean": [("callable_path", "jobs.tasks:clean", "jobs.other:drop_everything")]
    }


def test_container_settings_are_compared_and_environment_values_stay_hidden(
    tmp_path: Path,
) -> None:
    img = "ghcr.io/dagfoundry/dagfoundry-container@sha256:" + "a" * 64
    base = _write_etl_dir(tmp_path / "base", image=img, extra_dag=True)
    proposed = _write_etl_dir(tmp_path / "proposed", image=img, extra_dag=True)
    for folder, environment, release, variables in (
        (base, "pilot", "2026-12-01", "{DB_URL: db://user:old-secret@host, REMOVED: x}"),
        (proposed, "production", "2026-12-02", "{DB_URL: db://user:new-secret@host, ADDED: y}"),
    ):
        project = folder / "dagfoundry.yaml"
        text = project.read_text(encoding="utf-8")
        # The release has no quotes, so YAML reads a date, which JSON cannot hold.
        text = text.replace("environment: prod", f"environment: {environment}")
        text = text.replace("release: rel-1", f"release: {release}")
        project.write_text(f"{text}  environment_vars: {variables}\n", encoding="utf-8")

    comparison = compare_paths([base], [proposed])
    assert not comparison.has_errors and comparison.diff is not None
    # The other pipeline of the project has no container task, so the settings do not change it.
    assert comparison.diff.unchanged_dags == ("orders",)
    (dag,) = comparison.diff.modified_dags
    expected = [
        ("container_runtime.environment", "pilot", "production"),
        ("container_runtime.environment_vars.ADDED", None, "(hidden)"),
        ("container_runtime.environment_vars.DB_URL", "(hidden)", "(hidden, changed)"),
        ("container_runtime.environment_vars.REMOVED", "(hidden)", None),
        ("container_runtime.release", "2026-12-01", "2026-12-02"),
    ]
    assert [(c.field, c.before, c.after) for c in dag.pipeline_changes] == expected
    # Each container task runs with these settings, and shows them folded into one change.
    prefix = "container_runtime."
    folded = (
        "container_runtime",
        {field.removeprefix(prefix): before for field, before, _ in expected},
        {field.removeprefix(prefix): after for field, _, after in expected},
    )
    assert _task_changes(base, proposed) == {
        task_id: [folded] for task_id in ("extract", "load", "validate")
    }

    for report in (render_diff_text, render_diff_markdown, render_diff_json):
        assert "secret" not in report(comparison.diff)


def test_a_change_in_the_outputs_of_a_catalog_operation_is_a_change_of_its_tasks(
    tmp_path: Path,
) -> None:
    img = "ghcr.io/dagfoundry/dagfoundry-container@sha256:" + "a" * 64
    base = _write_etl_dir(tmp_path / "base", image=img)
    proposed = _write_etl_dir(tmp_path / "proposed", image=img)
    catalog = json.loads(json.dumps(SAMPLE_CATALOG))
    outputs = catalog["operations"]["warehouse.load@1"]["outputs"]
    outputs["properties"] = {"report": outputs["properties"]["receipt"]}
    outputs["required"] = ["report"]
    (proposed / "catalog.json").write_text(json.dumps(catalog), encoding="utf-8")

    assert _task_changes(base, proposed) == {
        "load": [("expected_outputs", ["receipt"], ["report"])]
    }


def test_a_new_import_path_of_a_listed_operator_is_a_change_of_its_task(tmp_path: Path) -> None:
    def project(name: str, import_path: str) -> Path:
        folder = tmp_path / name
        folder.mkdir()
        (folder / "dagfoundry.yaml").write_text(
            f"version: 1\noperators:\n  copy: {import_path}\n", encoding="utf-8"
        )
        (folder / "a.yaml").write_text(
            'version: 1\npipeline: {name: a, schedule: null, start_date: "2026-01-01"}\n'
            "tasks:\n  move: {uses: airflow.operator@1, with: {class: copy}}\n",
            encoding="utf-8",
        )
        return folder

    base, proposed = project("base", "acme.Copy"), project("proposed", "acme.Drop")
    assert _task_changes(base, proposed) == {"move": [("class_path", "acme.Copy", "acme.Drop")]}


def test_a_changed_task_setting_is_a_change_of_its_task(tmp_path: Path) -> None:
    base = _write_builtin_dir(tmp_path / "base")
    proposed = _write_builtin_dir(tmp_path / "proposed")
    for folder, settings in (
        (base, "    execution_timeout: 60m\n    retry_delay: 60s\n"),
        (proposed, "    execution_timeout: 2h\n    retry_delay: 1m\n    pool: warehouse\n"),
    ):
        with (folder / "customers.yaml").open("a", encoding="utf-8") as file:
            file.write(settings)
    assert _task_changes(base, proposed) == {
        "publish": [("execution_timeout", "1h", "2h"), ("pool", None, "warehouse")]
    }


def test_pipeline_settings_and_params_are_compared_one_by_one(tmp_path: Path) -> None:
    def project(name: str, settings: str) -> Path:
        folder = tmp_path / name
        folder.mkdir()
        (folder / "a.yaml").write_text(
            "version: 1\npipeline:\n  name: a\n  schedule: null\n  start_date: 2026-01-01\n"
            f"{settings}tasks: {{t: {{uses: empty.run@1}}}}\n",
            encoding="utf-8",
        )
        return folder

    base = project(
        "base",
        "  dagrun_timeout: 60m\n"
        "  params:\n    size: {type: integer, default: 1}\n    old: {type: string}\n",
    )
    proposed = project(
        "proposed",
        "  dagrun_timeout: 1h\n  max_active_runs: 1\n  max_active_tasks: 16\n"
        "  params:\n    new: {type: string}\n    size: {type: integer, default: 2}\n",
    )
    reordered = project(
        "reordered",
        "  dagrun_timeout: 1h\n  max_active_runs: 1\n"
        "  params:\n    size: {type: integer, default: 2}\n    new: {type: string}\n",
    )

    def changes(before: Path, after: Path) -> list[tuple[str, Any, Any]]:
        diff = compare_paths([before], [after]).diff
        assert diff is not None
        (dag,) = diff.modified_dags
        return [(change.field, change.before, change.after) for change in dag.pipeline_changes]

    assert changes(base, proposed) == [
        ("max_active_runs", 16, 1),
        ("params.new", None, {"type": "string"}),
        ("params.old", {"type": "string"}, None),
        ("params.size", {"default": 1, "type": "integer"}, {"default": 2, "type": "integer"}),
    ]
    assert changes(proposed, reordered) == [("params_order", ["new", "size"], ["size", "new"])]


def test_each_change_in_a_pipeline_has_the_places_that_introduced_it(tmp_path: Path) -> None:
    img = "ghcr.io/dagfoundry/dagfoundry-container"
    base = _write_etl_dir(tmp_path / "base", image=f"{img}:1")
    proposed = _write_etl_dir(
        tmp_path / "proposed",
        image=f"{img}:2",
        delay_minutes=30,
        extract_table="clients",
        load_from="extract",
        extra_dag=True,
    )
    project = proposed / "dagfoundry.yaml"
    text = project.read_text(encoding="utf-8")
    project.write_text(f"{text}defaults:\n  retries: 3\n", encoding="utf-8")

    comparison = compare_paths([base], [proposed])
    assert comparison.diff is not None, comparison.diagnostics
    (dag,) = comparison.diff.modified_dags

    def places(changes: tuple[FieldChange, ...]) -> dict[str, tuple[list[str], list[str]]]:
        return {
            change.field: (
                [f"{Path(place.file).name}:{place.line}" for place in change.before_sources],
                [f"{Path(place.file).name}:{place.line}" for place in change.after_sources],
            )
            for change in changes
        }

    image = (["dagfoundry.yaml:5"], ["dagfoundry.yaml:5"])
    retries: tuple[list[str], list[str]] = ([], ["dagfoundry.yaml:10"])
    assert places(dag.pipeline_changes) == {
        "schedule": (["customer_etl.yaml:9"], ["customer_etl.yaml:9"]),
        "container_image": image,
    }
    tasks = {task.task_id: places(task.changes) for task in dag.modified_tasks}
    assert tasks["validate"] == {"retries": retries, "container_image": image}
    assert tasks["extract"]["parameters"] == (["customer_etl.yaml:16"], ["customer_etl.yaml:16"])
    # Only the argument that differs, and not the table beside it.
    assert tasks["load"]["parameters"] == (["customer_etl.yaml:27"], ["customer_etl.yaml:27"])
    assert comparison.diff.sources["orders"].file == (proposed / "orders.yaml").as_posix()


def test_a_change_outside_the_pipeline_file_names_the_other_file(tmp_path: Path) -> None:
    base = _write_builtin_dir(tmp_path / "base")
    proposed = _write_builtin_dir(tmp_path / "proposed", sql="SELECT 2", callable_path="jobs:other")
    comparison = compare_paths([base], [proposed])
    assert comparison.diff is not None
    text = render_diff_text(comparison.diff)
    old, new = base.as_posix(), proposed.as_posix()
    assert f"{old}/sql/extract.sql -> {new}/sql/extract.sql\n" in text
    assert f"{old}/dagfoundry.yaml:3 -> {new}/dagfoundry.yaml:3\n" in text


def test_a_saved_plan_has_no_places(tmp_path: Path) -> None:
    saved = tmp_path / "base.json"
    base = _write_builtin_dir(tmp_path / "base")
    saved.write_text(render_plan(p.model for p in compile_pipelines([base]).pipelines), "utf-8")
    pipeline = base / "customers.yaml"
    text = pipeline.read_text(encoding="utf-8")
    pipeline.write_text(text.replace("publish.py", "other.py"), encoding="utf-8")
    comparison = compare_paths([saved], [base])
    assert comparison.diff is not None
    report = json.loads(render_diff_json(comparison.diff))
    (change,) = report["modified_dags"][0]["modified_tasks"][-1]["changes"]
    assert change["before_sources"] == []
    assert change["after_sources"] == [{"file": pipeline.as_posix(), "line": 20}]
