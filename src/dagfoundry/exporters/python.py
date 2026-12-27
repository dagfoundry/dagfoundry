"""Generate standalone, reviewable Python Airflow DAG files and a deployment manifest.

This module stays completely offline: it never imports Airflow or `dagfoundry_plugins`.
"""

from __future__ import annotations

import ast
import hashlib
import json
import keyword
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from graphlib import TopologicalSorter
from pathlib import Path
from typing import Any

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.planner import render_plan
from dagfoundry.core.diagnostics import Diagnostic
from dagfoundry.core.models import OutputRef, PipelineSpec, ScheduleSpec, TaskSpec, thaw_value
from dagfoundry.registry.operations import Operation

MANIFEST_VERSION = 1
_DIGEST_RE = re.compile(r"@sha256:[0-9a-f]{64}$")


class ExportError(Exception):
    """Raised when a valid pipeline cannot be exported cleanly."""


@dataclass(frozen=True)
class ExportedPipeline:
    """Metadata for one exported Python DAG file."""

    dag_id: str
    filename: str
    sha256: str
    operations: tuple[str, ...]
    container_image: str | None


@dataclass(frozen=True)
class ExportResult:
    """Result of exporting one or more pipelines."""

    diagnostics: tuple[Diagnostic, ...]
    files: Mapping[str, str]
    manifest: dict[str, Any]
    exported: tuple[ExportedPipeline, ...]

    @property
    def has_errors(self) -> bool:
        return bool(self.diagnostics)


def export_pipelines(
    inputs: Iterable[Path],
    output_dir: Path | None = None,
    *,
    attach_tracking: bool = False,
    container_runtime: Mapping[str, Any] | None = None,
    require_digest: bool = False,
) -> ExportResult:
    """Compile and export pipelines to standalone Python DAG files and `manifest.json`.

    Refuses to write any file to `output_dir` when validation or export fails.
    """
    compilation = compile_pipelines(inputs)
    if compilation.has_errors:
        return ExportResult(
            diagnostics=compilation.diagnostics,
            files={},
            manifest={},
            exported=(),
        )

    plan_text = render_plan(pipeline.model for pipeline in compilation.pipelines)
    plan_sha256 = _sha256(plan_text)

    files: dict[str, str] = {}
    exported_entries: list[ExportedPipeline] = []
    runtime_deps: set[str] = {"apache-airflow"}
    container_images: set[str] = set()

    for compiled in compilation.pipelines:
        runtime = (
            dict(container_runtime)
            if container_runtime is not None
            else (
                dict(compiled.container_runtime) if compiled.container_runtime is not None else None
            )
        )
        source, deps, image = render_python_dag(
            compiled,
            plan_sha256=plan_sha256,
            attach_tracking=attach_tracking,
            container_runtime=runtime,
            require_digest=require_digest,
        )
        # Guarantee syntactically valid Python before writing anything.
        ast.parse(source)

        filename = f"{_safe_filename(compiled.model.dag_id)}.py"
        if filename in files:
            raise ExportError(f'Multiple DAGs map to the same output filename "{filename}".')
        files[filename] = source
        runtime_deps.update(deps)
        if image is not None:
            container_images.add(image)
        exported_entries.append(
            ExportedPipeline(
                dag_id=compiled.model.dag_id,
                filename=filename,
                sha256=_sha256(source),
                operations=tuple(
                    sorted({f"{t.operation}@{t.operation_version}" for t in compiled.model.tasks})
                ),
                container_image=image,
            )
        )

    manifest: dict[str, Any] = {
        "manifest_version": MANIFEST_VERSION,
        "plan_sha256": plan_sha256,
        "tracking_enabled": attach_tracking,
        "container_images": sorted(container_images),
        "runtime_dependencies": sorted(runtime_deps),
        "pipelines": [
            {
                "dag_id": entry.dag_id,
                "file": entry.filename,
                "sha256": entry.sha256,
                "operations": list(entry.operations),
                "container_image": entry.container_image,
            }
            for entry in exported_entries
        ],
    }
    files["manifest.json"] = json.dumps(manifest, indent=2, sort_keys=True) + "\n"

    if output_dir is not None:
        output_dir.mkdir(parents=True, exist_ok=True)
        for name, content in sorted(files.items()):
            (output_dir / name).write_text(content, encoding="utf-8", newline="\n")

    return ExportResult(
        diagnostics=compilation.diagnostics,
        files=files,
        manifest=manifest,
        exported=tuple(exported_entries),
    )


def render_python_dag(
    compiled: CompiledPipeline,
    *,
    plan_sha256: str = "",
    attach_tracking: bool = False,
    container_runtime: Mapping[str, Any] | None = None,
    require_digest: bool = False,
) -> tuple[str, set[str], str | None]:
    """Render one compiled pipeline as a standalone Python DAG module.

    Returns `(source_code, runtime_dependencies, container_image)`.
    """
    pipeline = compiled.model
    op_map = {(op.id, op.version): op for op in compiled.operations}
    ordered_tasks = _ordered_tasks(pipeline.tasks)
    var_names = _task_var_names(ordered_tasks)

    deps: set[str] = {"apache-airflow"}
    imports: list[str] = [
        "from datetime import datetime, time",
        "from zoneinfo import ZoneInfo",
    ]
    airflow_imports: set[str] = {"DAG"}
    provider_imports: list[str] = []
    plugin_imports: list[str] = []
    callable_imports: list[str] = []

    schedule_expr = _render_schedule(pipeline, airflow_imports, plugin_imports, deps)

    has_container_task = False
    used_builtins: set[str] = set()
    callable_aliases: dict[str, str] = {}

    for task in ordered_tasks:
        op_ref = f"{task.operation}@{task.operation_version}"
        key = (task.operation, task.operation_version)
        if op_ref in ("empty.run@1", "shell.run@1", "sql.execute@1", "python.call@1"):
            used_builtins.add(op_ref)
            if op_ref == "python.call@1":
                params = {k: thaw_value(v) for k, v in task.parameters.fields}
                cname = str(params["callable"])
                if cname not in callable_aliases:
                    import_path = compiled.callables.import_path(cname)
                    mod_name, _, attr_name = import_path.partition(":")
                    alias = f"_callable_{_safe_identifier(cname)}"
                    callable_aliases[cname] = alias
                    if "." in attr_name:
                        root_attr = attr_name.partition(".")[0]
                        callable_imports.append(f"from {mod_name} import {root_attr}")
                        callable_aliases[cname] = attr_name
                    else:
                        callable_imports.append(f"from {mod_name} import {attr_name} as {alias}")
        elif key in op_map and op_map[key].kind == "container":
            has_container_task = True
        else:
            raise ExportError(
                f'Task "{task.task_id}" of pipeline "{pipeline.dag_id}" uses "{op_ref}", '
                "which cannot be exported."
            )

    if "empty.run@1" in used_builtins:
        provider_imports.append(
            "from airflow.providers.standard.operators.empty import EmptyOperator"
        )
        deps.add("apache-airflow-providers-standard")
    if "shell.run@1" in used_builtins:
        provider_imports.append(
            "from airflow.providers.standard.operators.bash import BashOperator"
        )
        deps.add("apache-airflow-providers-standard")
    if "sql.execute@1" in used_builtins:
        provider_imports.append(
            "from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator"
        )
        deps.add("apache-airflow-providers-common-sql")
    if "python.call@1" in used_builtins:
        provider_imports.append(
            "from airflow.providers.standard.operators.python import PythonOperator"
        )
        deps.add("apache-airflow-providers-standard")

    container_image: str | None = None
    if has_container_task:
        if container_runtime is None:
            raise ExportError(
                f'Pipeline "{pipeline.dag_id}" uses container operations and requires '
                '"container_runtime" in dagfoundry.yaml or export options.'
            )
        image_raw = container_runtime.get("image")
        if not isinstance(image_raw, str) or not image_raw:
            raise ExportError(
                f'Pipeline "{pipeline.dag_id}" container_runtime must define a non-empty "image".'
            )
        if require_digest and not _DIGEST_RE.search(image_raw):
            raise ExportError(
                f'Pipeline "{pipeline.dag_id}" container image "{image_raw}" is not pinned '
                'to a "@sha256:<64-hex>" digest.'
            )
        container_image = image_raw
        plugin_imports.append(
            "from dagfoundry_plugins.operators.docker import DagFoundryDockerOperator"
        )
        plugin_imports.append("from dagfoundry_plugins.protocol import ContainerRuntime")
        deps.add("dagfoundry-plugins[docker]")

    if attach_tracking:
        plugin_imports.append("from dagfoundry_plugins.tracking import attach_run_tracking")
        deps.add("dagfoundry-plugins")

    lines: list[str] = [
        f'"""Generated by DagFoundry for pipeline "{pipeline.dag_id}"."""',
        f"# Source: {compiled.file.as_posix()}",
    ]
    if plan_sha256:
        lines.append(f"# Plan SHA-256: {plan_sha256}")
    lines.append("")
    lines.extend(imports)
    lines.append("")
    lines.append(f"from airflow.sdk import {', '.join(sorted(airflow_imports))}")
    lines.extend(sorted(set(provider_imports)))
    lines.extend(sorted(set(plugin_imports)))
    if callable_imports:
        lines.append("")
        lines.extend(sorted(set(callable_imports)))

    if has_container_task and container_runtime is not None:
        lines.append("")
        lines.append(
            f"CONTAINER_RUNTIME = ContainerRuntime.from_value({dict(container_runtime)!r})"
        )

    lines.append("")
    start_date = pipeline.start_date
    default_args_repr = repr({} if pipeline.owner is None else {"owner": pipeline.owner})
    lines.extend(
        [
            "with DAG(",
            f"    dag_id={pipeline.dag_id!r},",
            f"    schedule={schedule_expr},",
            (
                f"    start_date=datetime.combine("
                f"datetime({start_date.year}, {start_date.month}, {start_date.day}).date(), "
                f"time(), ZoneInfo({pipeline.timezone!r})),"
            ),
            f"    catchup={pipeline.catchup!r},",
            f"    tags={list(pipeline.tags)!r},",
            f"    default_args={default_args_repr},",
            ") as dag:",
        ]
    )

    for task in ordered_tasks:
        var = var_names[task.task_id]
        lines.extend(
            _render_task(
                task,
                var=var,
                op_map=op_map,
                var_names=var_names,
                callable_aliases=callable_aliases,
                pipeline_folder=compiled.file.parent,
                dag_id=pipeline.dag_id,
            )
        )

    dep_lines: list[str] = []
    for task in ordered_tasks:
        if task.dependencies:
            upstream = ", ".join(var_names[dep] for dep in task.dependencies)
            dep_lines.append(f"    {var_names[task.task_id]}.set_upstream([{upstream}])")
    if dep_lines:
        lines.append("")
        lines.extend(dep_lines)

    if attach_tracking:
        lines.append("")
        lines.append("attach_run_tracking(dag)")

    lines.append("")
    return "\n".join(lines), deps, container_image


def _render_schedule(
    pipeline: PipelineSpec,
    airflow_imports: set[str],
    plugin_imports: list[str],
    deps: set[str],
) -> str:
    schedule = pipeline.schedule
    if schedule is None or schedule == "@once":
        return repr(schedule)
    if isinstance(schedule, ScheduleSpec):
        params = {name: thaw_value(val) for name, val in schedule.parameters.fields}
        kwargs = [f"timezone={pipeline.timezone!r}"]
        for key in sorted(params):
            kwargs.append(f"{key}={params[key]!r}")
        if schedule.uses == "exchange.nyse@1":
            plugin_imports.append("from dagfoundry_plugins.timetables.nyse import NYSETimetable")
            deps.add("dagfoundry-plugins")
            return f"NYSETimetable({', '.join(kwargs)})"
        if schedule.uses == "exchange.nse@1":
            plugin_imports.append("from dagfoundry_plugins.timetables.nse import NSETimetable")
            deps.add("dagfoundry-plugins")
            return f"NSETimetable({', '.join(kwargs)})"
        raise ExportError(
            f'Pipeline "{pipeline.dag_id}" uses unsupported schedule "{schedule.uses}".'
        )
    airflow_imports.add("CronTriggerTimetable")
    return f"CronTriggerTimetable({schedule!r}, timezone={pipeline.timezone!r})"


def _render_task(
    task: TaskSpec,
    *,
    var: str,
    op_map: Mapping[tuple[str, int], Operation],
    var_names: Mapping[str, str],
    callable_aliases: Mapping[str, str],
    pipeline_folder: Path,
    dag_id: str,
) -> list[str]:
    op_ref = f"{task.operation}@{task.operation_version}"
    params = {name: thaw_value(value) for name, value in task.parameters.fields}
    retries_arg = [f"        retries={task.retries!r},"] if task.retries is not None else []

    if op_ref == "empty.run@1":
        return [
            f"    {var} = EmptyOperator(",
            f"        task_id={task.task_id!r},",
            *retries_arg,
            "    )",
        ]

    if op_ref == "shell.run@1":
        cmd = str(params["command"])
        return [
            f"    {var} = BashOperator(",
            f"        task_id={task.task_id!r},",
            f"        bash_command={cmd!r},",
            *retries_arg,
            "    )",
        ]

    if op_ref == "sql.execute@1":
        query = str(params["query"])
        if query.endswith(".sql"):
            sql_path = pipeline_folder / query
            try:
                query = sql_path.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError) as error:
                raise ExportError(
                    f'Task "{task.task_id}" of pipeline "{dag_id}" cannot read SQL file '
                    f'"{sql_path}": {error}'
                ) from error
        return [
            f"    {var} = SQLExecuteQueryOperator(",
            f"        task_id={task.task_id!r},",
            f"        conn_id={params['connection']!r},",
            f"        sql={query!r},",
            *retries_arg,
            "    )",
        ]

    if op_ref == "python.call@1":
        cname = str(params["callable"])
        arguments = params.get("arguments", {})
        return [
            f"    {var} = PythonOperator(",
            f"        task_id={task.task_id!r},",
            f"        python_callable={callable_aliases[cname]},",
            f"        op_kwargs={arguments!r},",
            *retries_arg,
            "    )",
        ]

    operation = op_map[(task.operation, task.operation_version)]
    port_names = {port.name for port in operation.input_ports}
    input_entries: list[str] = []
    container_args: dict[str, Any] = {}
    for name, value in params.items():
        if name in port_names:
            input_entries.append(f"{name!r}: {_render_port_expr(value, var_names)}")
        else:
            container_args[name] = value

    inputs_expr = "{" + ", ".join(input_entries) + "}"
    bindings = {name: str(thaw_value(value)) for name, value in task.bindings.fields}
    expected_outputs = tuple(port.name for port in operation.output_ports)

    lines = [
        f"    {var} = DagFoundryDockerOperator(",
        f"        task_id={task.task_id!r},",
        "        runtime=CONTAINER_RUNTIME,",
        f"        operation={operation.reference!r},",
        f"        arguments={container_args!r},",
    ]
    if input_entries:
        lines.append(f"        inputs={inputs_expr},")
    if bindings:
        lines.append(f"        bindings={bindings!r},")
    if expected_outputs:
        lines.append(f"        expected_outputs={expected_outputs!r},")
    lines.extend(retries_arg)
    lines.append("    )")
    return lines


def _render_port_expr(value: object, var_names: Mapping[str, str]) -> str:
    if isinstance(value, OutputRef):
        return f"{var_names[value.producer]}.output[{value.output!r}]"
    if isinstance(value, list):
        items = ", ".join(
            _render_port_expr(item, var_names) for item in value if isinstance(item, OutputRef)
        )
        return f"[{items}]"
    return repr(value)


def _ordered_tasks(tasks: tuple[TaskSpec, ...]) -> list[TaskSpec]:
    by_id = {task.task_id: task for task in tasks}
    sorter: TopologicalSorter[str] = TopologicalSorter()
    for task in tasks:
        sorter.add(task.task_id, *task.dependencies)
    return [by_id[task_id] for task_id in sorter.static_order() if task_id in by_id]


def _task_var_names(tasks: list[TaskSpec]) -> dict[str, str]:
    used: set[str] = {"dag", "CONTAINER_RUNTIME"}
    mapping: dict[str, str] = {}
    for task in tasks:
        base = _safe_identifier(task.task_id)
        candidate = base
        counter = 2
        while candidate in used:
            candidate = f"{base}_{counter}"
            counter += 1
        used.add(candidate)
        mapping[task.task_id] = candidate
    return mapping


def _safe_identifier(text: str) -> str:
    cleaned = re.sub(r"\W+", "_", text)
    if not cleaned or cleaned[0].isdigit():
        cleaned = f"t_{cleaned}"
    if keyword.iskeyword(cleaned):
        cleaned = f"{cleaned}_task"
    return cleaned


def _safe_filename(dag_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", dag_id)


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
