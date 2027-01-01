"""Generate standalone, reviewable Python Airflow DAG files and a deployment manifest.

This module stays completely offline: it never imports Airflow or `dagfoundry_plugins`.
"""

from __future__ import annotations

import ast
import hashlib
import json
import keyword
import os
import re
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from graphlib import TopologicalSorter
from pathlib import Path
from typing import Any

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.planner import render_plan
from dagfoundry.core.diagnostics import Diagnostic, Severity
from dagfoundry.core.duration import duration_parts
from dagfoundry.core.groups import find_groups
from dagfoundry.core.models import (
    AssetCondition,
    AssetSchedule,
    AssetSpec,
    OutputRef,
    PipelineSpec,
    ScheduleSpec,
    TaskSpec,
    thaw_value,
)
from dagfoundry.registry.builtin import (
    AIRFLOW_OPERATOR,
    BUILTIN_OPERATIONS,
    EMPTY,
    PYTHON_BRANCH,
    PYTHON_CALLABLE,
    PYTHON_OPERATIONS,
    PYTHON_SHORT_CIRCUIT,
    SHELL,
    SQL,
)
from dagfoundry.registry.calls import OPERATOR_CALLS, CallableName, PodResources
from dagfoundry.registry.operations import Operation, ParameterType

MANIFEST_VERSION = 1
_DIGEST_RE = re.compile(r"@sha256:[0-9a-f]{64}$")

# Airflow loads a command or a query from a file if it ends like this. This module cannot ask
# Airflow, so tests/integration/test_export_parity.py compares these with the operators.
BASH_TEMPLATE_ENDINGS = (".sh", ".bash")
SQL_TEMPLATE_ENDINGS = (".sql", ".json")

# The operators of the operations that `registry.calls` does not describe.
_OPERATOR_CLASSES = {
    EMPTY.reference: "airflow.providers.standard.operators.empty.EmptyOperator",
    SHELL.reference: "airflow.providers.standard.operators.bash.BashOperator",
    SQL.reference: "airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator",
    PYTHON_CALLABLE.reference: "airflow.providers.standard.operators.python.PythonOperator",
    PYTHON_BRANCH.reference: "airflow.providers.standard.operators.python.BranchPythonOperator",
    PYTHON_SHORT_CIRCUIT.reference: (
        "airflow.providers.standard.operators.python.ShortCircuitOperator"
    ),
}
# Every built-in operation except the one whose class the task names.
_OPERATORS = {
    operation.reference: operation
    for operation in BUILTIN_OPERATIONS
    if operation is not AIRFLOW_OPERATOR
}
_USE_CALLABLES = frozenset(operation.reference for operation in PYTHON_OPERATIONS)

# The names that a generated module gives to things of its own.
_RESERVED_NAMES = frozenset({"dag", "CONTAINER_RUNTIME", "PIPELINE_FOLDER", "_check_arguments"})

# Goes into a module whose tasks give arguments to callables. The Airflow adapter makes the
# same check, with the same message, when DAGFactory builds the DAG.
_ARGUMENT_CHECK = '''\
def _check_arguments(task_id, name, function, arguments):
    """Refuse an argument that the callable does not have, as DAGFactory does.

    Airflow would leave the argument out and run the task without it.
    """
    try:
        signature = inspect.signature(function)
    except (TypeError, ValueError):
        return arguments  # Some callables written in C do not say what they accept.
    try:
        # Partial, because Airflow can fill in others, such as `ds`, when the task runs.
        signature.bind_partial(**arguments)
    except TypeError as error:
        message = f'Task "{task_id}" of pipeline "<DAG_ID>" cannot call "{name}": {error}.'
        raise TypeError(message) from error
    return arguments
'''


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
    # The hash of the canonical plan of this pipeline alone. The file names it too.
    plan_sha256: str = ""
    # Where the shell commands of the DAG run, as the file names it. None without a shell task.
    pipeline_folder: str | None = None
    # The classes that `airflow.operator@1` tasks import. Nothing offline can tell which package
    # provides a class, so the runtime dependencies do not name it.
    operator_classes: tuple[str, ...] = ()


@dataclass(frozen=True)
class ExportResult:
    """Result of exporting one or more pipelines."""

    diagnostics: tuple[Diagnostic, ...]
    files: Mapping[str, str]
    manifest: dict[str, Any]
    exported: tuple[ExportedPipeline, ...]

    @property
    def has_errors(self) -> bool:
        return any(item.severity is Severity.ERROR for item in self.diagnostics)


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
        # The plan of this pipeline alone, so that a change in another one leaves this file as is.
        pipeline_plan_sha256 = _sha256(render_plan([compiled.model]))
        source, deps, image = render_python_dag(
            compiled,
            plan_sha256=pipeline_plan_sha256,
            attach_tracking=attach_tracking,
            container_runtime=runtime,
            require_digest=require_digest,
            output_dir=output_dir,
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
        operations = tuple(
            sorted({f"{t.operation}@{t.operation_version}" for t in compiled.model.tasks})
        )
        exported_entries.append(
            ExportedPipeline(
                dag_id=compiled.model.dag_id,
                filename=filename,
                sha256=_sha256(source),
                operations=operations,
                container_image=image,
                plan_sha256=pipeline_plan_sha256,
                pipeline_folder=(
                    _pipeline_folder(compiled.file, output_dir)
                    if SHELL.reference in operations
                    else None
                ),
                operator_classes=tuple(sorted(set(_operator_paths(compiled).values()))),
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
                "plan_sha256": entry.plan_sha256,
                "operations": list(entry.operations),
                "container_image": entry.container_image,
                "pipeline_folder": entry.pipeline_folder,
                "operator_classes": list(entry.operator_classes),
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
    output_dir: Path | None = None,
) -> tuple[str, set[str], str | None]:
    """Render one compiled pipeline as a standalone Python DAG module.

    `output_dir` is the folder that the module goes in. The module then names the pipeline file
    and its folder by their paths from there, so the same sources give the same module on every
    machine. Without it, the module names the folder by its full path on this machine.

    Returns `(source_code, runtime_dependencies, container_image)`.
    """
    pipeline = compiled.model
    op_map = {(op.id, op.version): op for op in compiled.operations}
    ordered_tasks = _ordered_tasks(pipeline.tasks)
    has_shell_task = any(_reference(task) == SHELL.reference for task in ordered_tasks)

    has_duration = pipeline.dagrun_timeout is not None or any(
        isinstance(value, timedelta) for task in ordered_tasks for value in task.settings.values()
    )
    calls = {
        task.task_id: OPERATOR_CALLS[_reference(task)](
            {name: thaw_value(value) for name, value in task.parameters.fields}
        )
        for task in ordered_tasks
        if _reference(task) in OPERATOR_CALLS
    }
    call_arguments = [value for call in calls.values() for value in call.arguments.values()]
    has_duration = has_duration or any(isinstance(value, timedelta) for value in call_arguments)

    deps: set[str] = {"apache-airflow"}
    imports: list[str] = [
        *(["import os"] if has_shell_task else []),
        f"from datetime import datetime, time{', timedelta' if has_duration else ''}",
        "from zoneinfo import ZoneInfo",
    ]
    groups = find_groups(task.task_id for task in ordered_tasks)
    airflow_imports: set[str] = {
        "DAG",
        *(["Asset"] if any(task.inlets or task.outlets for task in ordered_tasks) else []),
        *(["Param"] if pipeline.params else []),
        *(["TaskGroup"] if groups else []),
    }
    provider_imports: list[str] = []
    plugin_imports: list[str] = []
    callable_imports: list[str] = []

    schedule_expr = _render_schedule(
        pipeline, pipeline.schedule, airflow_imports, plugin_imports, deps
    )

    has_container_task = False
    checks_arguments = False
    used_builtins: set[str] = set()
    callable_aliases: dict[str, str] = {}

    for task in ordered_tasks:
        op_ref = f"{task.operation}@{task.operation_version}"
        key = (task.operation, task.operation_version)
        if op_ref in _OPERATORS:
            used_builtins.add(op_ref)
            params = {k: thaw_value(v) for k, v in task.parameters.fields}
            # Without arguments there is nothing to check.
            checks_arguments = checks_arguments or bool(
                op_ref in _USE_CALLABLES and params.get("arguments")
            )
            for parameter in _OPERATORS[op_ref].parameters:
                if parameter.type is not ParameterType.CALLABLE_NAME:
                    continue
                cname = str(params.get(parameter.name, ""))
                if cname and cname not in callable_aliases:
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
        elif op_ref == AIRFLOW_OPERATOR.reference:
            pass  # The import is added below, when every other name in the module is known.
        elif key in op_map and op_map[key].kind == "container":
            has_container_task = True
        else:
            raise ExportError(
                f'Task "{task.task_id}" of pipeline "{pipeline.dag_id}" uses "{op_ref}", '
                "which cannot be exported."
            )

    class_paths = {_OPERATOR_CLASSES[op_ref] for op_ref in used_builtins & _OPERATOR_CLASSES.keys()}
    class_paths |= {call.import_path for call in calls.values()}
    for class_path in class_paths:
        module, _, class_name = class_path.rpartition(".")
        provider_imports.append(f"from {module} import {class_name}")
    if any(isinstance(value, PodResources) for value in call_arguments):
        provider_imports.append("from kubernetes.client import models as k8s")
    for op_ref in used_builtins:
        provider = _OPERATORS[op_ref].provider
        if provider is not None:
            deps.add(provider.requirement)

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

    if checks_arguments:
        imports.insert(0, "import inspect")

    source_file = _path_from(output_dir, compiled.file) or compiled.file.as_posix()
    lines: list[str] = [
        f'"""Generated by DagFoundry for pipeline "{pipeline.dag_id}"."""',
        f"# Source: {source_file}",
    ]
    if plan_sha256:
        lines.append(f"# Plan SHA-256: {plan_sha256}")
    import_lines = [
        *imports,
        "",
        f"from airflow.sdk import {', '.join(sorted(airflow_imports))}",
        *sorted(set(provider_imports)),
        *sorted(set(plugin_imports)),
        *(["", *sorted(set(callable_imports))] if callable_imports else []),
    ]
    operator_paths = _operator_paths(compiled)
    class_imports, class_names = _import_classes(set(operator_paths.values()), import_lines)
    if class_imports:
        import_lines.extend(["", *class_imports])
    lines.append("")
    lines.extend(import_lines)
    # A task whose ID is the name of an import, such as BashOperator, gets another name.
    var_names = _var_names(
        [*groups, *(task.task_id for task in ordered_tasks)], _imported_names(import_lines)
    )

    if has_container_task and container_runtime is not None:
        lines.append("")
        lines.append(
            f"CONTAINER_RUNTIME = ContainerRuntime.from_value({dict(container_runtime)!r})"
        )

    if has_shell_task:
        folder = _pipeline_folder(compiled.file, output_dir)
        lines.extend(
            [
                "",
                "# The shell commands run in the folder of the pipeline file, as they do in a DAG",
                "# that DAGFactory builds. A relative path starts at the folder of this file.",
                "PIPELINE_FOLDER = os.path.abspath(",
                f"    os.path.join(os.path.dirname(__file__), {folder!r})",
                ")",
            ]
        )

    if checks_arguments:
        # Only letters, digits and a few signs can be in a DAG ID, so it is safe in the text.
        check = _ARGUMENT_CHECK.replace("<DAG_ID>", pipeline.dag_id)
        lines.extend(["", "", *check.rstrip("\n").split("\n"), ""])

    lines.append("")
    default_args_repr = repr({} if pipeline.owner is None else {"owner": pipeline.owner})
    lines.extend(
        [
            "with DAG(",
            f"    dag_id={pipeline.dag_id!r},",
            f"    schedule={schedule_expr},",
            f"    start_date={_midnight_expr(pipeline.start_date, pipeline.timezone)},",
            f"    catchup={pipeline.catchup!r},",
            f"    tags={list(pipeline.tags)!r},",
            f"    default_args={default_args_repr},",
            *_dag_settings(pipeline),
            ") as dag:",
        ]
    )

    for group in groups:
        parent, _, name = group.rpartition(".")
        around = f", parent_group={var_names[parent]}" if parent else ""
        lines.append(f"    {var_names[group]} = TaskGroup(group_id={name!r}{around})")

    for task in ordered_tasks:
        var = var_names[task.task_id]
        lines.extend(
            _render_task(
                task,
                var=var,
                op_map=op_map,
                var_names=var_names,
                callable_aliases=callable_aliases,
                class_names={
                    task_id: class_names[path] for task_id, path in operator_paths.items()
                },
                pipeline_folder=compiled.file.parent,
                dag_id=pipeline.dag_id,
                has_named_outputs=task.task_id in pipeline.tasks_with_named_outputs,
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


def _dag_settings(pipeline: PipelineSpec) -> list[str]:
    """Render the settings of the DAG, without those that Airflow leaves out as well."""
    settings = {
        "description": pipeline.description,
        "doc_md": pipeline.doc_text,
        "max_active_runs": pipeline.max_active_runs,
        "max_active_tasks": pipeline.max_active_tasks,
        "dagrun_timeout": pipeline.dagrun_timeout,
        "is_paused_upon_creation": pipeline.is_paused_upon_creation,
    }
    lines = [
        f"    {name}={_setting_expr(value)},"
        for name, value in settings.items()
        if value is not None
    ]
    if pipeline.end_date is not None:
        end_date = _midnight_expr(pipeline.end_date, pipeline.timezone)
        lines.insert(0, f"    end_date={end_date},")
    if pipeline.params:
        lines.append("    params={")
        for param in pipeline.params:
            arguments = ", ".join(f"{name}={value!r}" for name, value in param.arguments.items())
            lines.append(f"        {param.name!r}: Param({arguments}),")
        lines.append("    },")
    return lines


def _midnight_expr(day: date, timezone: str) -> str:
    return (
        f"datetime.combine(datetime({day.year}, {day.month}, {day.day}).date(), "
        f"time(), ZoneInfo({timezone!r}))"
    )


def _asset_expr(asset: AssetSpec) -> str:
    uri = "" if asset.uri == asset.name else f", {asset.uri!r}"
    return f"Asset({asset.name!r}{uri})"


def _condition_expr(part: AssetSpec | AssetCondition, airflow_imports: set[str]) -> str:
    if isinstance(part, AssetSpec):
        airflow_imports.add("Asset")
        return _asset_expr(part)
    name = "AssetAll" if part.kind == "all" else "AssetAny"
    airflow_imports.add(name)
    return f"{name}({', '.join(_condition_expr(item, airflow_imports) for item in part.parts)})"


def _render_schedule(
    pipeline: PipelineSpec,
    schedule: str | ScheduleSpec | AssetSchedule | None,
    airflow_imports: set[str],
    plugin_imports: list[str],
    deps: set[str],
) -> str:
    if isinstance(schedule, AssetSchedule):
        assets = _condition_expr(schedule.assets, airflow_imports)
        if schedule.time is None:
            return assets
        timetable = _render_schedule(pipeline, schedule.time, airflow_imports, plugin_imports, deps)
        name = "AssetOrTimeSchedule" if schedule.combine == "or" else "AssetAndTimeSchedule"
        airflow_imports.add(name)
        return f"{name}(assets={assets}, timetable={timetable})"
    if schedule in (None, "@once", "@continuous"):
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
    class_names: Mapping[str, str],
    pipeline_folder: Path,
    dag_id: str,
    has_named_outputs: bool,
) -> list[str]:
    op_ref = f"{task.operation}@{task.operation_version}"
    params = {name: thaw_value(value) for name, value in task.parameters.fields}
    settings_args = [
        f"        {name}={_setting_expr(value)}," for name, value in task.settings.items()
    ]
    for field, assets in (("inlets", task.inlets), ("outlets", task.outlets)):
        if assets:
            settings_args.append(f"        {field}=[{', '.join(map(_asset_expr, assets))}],")

    group, _, name = task.task_id.rpartition(".")
    task_id = [f"        task_id={name!r},"]
    if group:
        task_id.append(f"        task_group={var_names[group]},")

    if op_ref == "empty.run@1":
        return [
            f"    {var} = EmptyOperator(",
            *task_id,
            *settings_args,
            "    )",
        ]

    if op_ref == "shell.run@1":
        cmd = str(params["command"])
        return [
            f"    {var} = BashOperator(",
            *task_id,
            *_text_argument("bash_command", cmd, BASH_TEMPLATE_ENDINGS, "command"),
            # Without a folder, Airflow runs the command in a new temporary one.
            "        cwd=PIPELINE_FOLDER,",
            *settings_args,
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
            *task_id,
            f"        conn_id={params['connection']!r},",
            *_text_argument("sql", query, SQL_TEMPLATE_ENDINGS, "query"),
            *settings_args,
            "    )",
        ]

    if op_ref in _USE_CALLABLES:
        cname = str(params["callable"])
        arguments = params.get("arguments", {})
        function = callable_aliases[cname]
        op_kwargs = _value_expr(arguments, var_names)
        if arguments:
            op_kwargs = f"_check_arguments({task.task_id!r}, {cname!r}, {function}, {op_kwargs})"
        return [
            f"    {var} = {_OPERATOR_CLASSES[op_ref].rpartition('.')[2]}(",
            *task_id,
            f"        python_callable={function},",
            f"        op_kwargs={op_kwargs},",
            *(["        multiple_outputs=True,"] if has_named_outputs else []),
            *settings_args,
            "    )",
        ]

    if op_ref in OPERATOR_CALLS:
        call = OPERATOR_CALLS[op_ref](params)
        return [
            f"    {var} = {call.import_path.rpartition('.')[2]}(",
            *task_id,
            *(
                f"        {name}={_value_expr(value, var_names, callable_aliases)},"
                for name, value in call.arguments.items()
            ),
            *settings_args,
            "    )",
        ]

    if op_ref == AIRFLOW_OPERATOR.reference:
        operator_arguments: Any = params.get("arguments", {})
        return [
            f"    {var} = {class_names[task.task_id]}(",
            *task_id,
            *_keyword_arguments(operator_arguments, var_names),
            *settings_args,
            "    )",
        ]

    operation = op_map[(task.operation, task.operation_version)]
    port_names = {port.name for port in operation.input_ports}
    input_entries: list[str] = []
    container_args: dict[str, Any] = {}
    for name, value in params.items():
        if name in port_names:
            input_entries.append(f"{name!r}: {_value_expr(value, var_names)}")
        else:
            container_args[name] = value

    inputs_expr = "{" + ", ".join(input_entries) + "}"
    bindings = {name: str(thaw_value(value)) for name, value in task.bindings.fields}
    expected_outputs = tuple(port.name for port in operation.output_ports)

    lines = [
        f"    {var} = DagFoundryDockerOperator(",
        *task_id,
        "        runtime=CONTAINER_RUNTIME,",
        f"        operation={operation.reference!r},",
        f"        arguments={container_args!r},",
    ]
    if input_entries:
        lines.append(f"        inputs={inputs_expr},")
    if bindings:
        lines.append(f"        bindings={bindings!r},")
    # Always given: without it the operator accepts any output, and an empty one means none.
    lines.append(f"        expected_outputs={expected_outputs!r},")
    lines.extend(settings_args)
    lines.append("    )")
    return lines


def _setting_expr(value: object) -> str:
    if isinstance(value, timedelta):
        parts = duration_parts(value).items()
        return f"timedelta({', '.join(f'{unit}={number}' for unit, number in parts)})"
    return repr(value)


def _operator_paths(compiled: CompiledPipeline) -> dict[str, str]:
    """Return the import path of the class of each `airflow.operator@1` task, by task ID."""
    paths: dict[str, str] = {}
    for task in compiled.model.tasks:
        if _reference(task) == AIRFLOW_OPERATOR.reference:
            written = str(dict(task.parameters.fields)["class"])
            import_path = compiled.classes.import_path(written)
            if import_path is None:
                raise ExportError(
                    f'Task "{task.task_id}" of pipeline "{compiled.model.dag_id}" cannot use '
                    f'the operator class "{written}".'
                )
            paths[task.task_id] = import_path
    return paths


def _import_classes(
    paths: Iterable[str], import_lines: list[str]
) -> tuple[list[str], dict[str, str]]:
    """Return the statements that import some classes, and the name of each class by its path.

    A class keeps its own name, unless the module already uses that name for something else.
    """
    used = {*_RESERVED_NAMES} | _imported_names(import_lines)
    statements: list[str] = []
    names: dict[str, str] = {}
    for path in sorted(paths):
        module, _, name = path.rpartition(".")
        statement = f"from {module} import {name}"
        if statement in import_lines:  # A built-in operation uses the same class.
            names[path] = name
            continue
        alias = _unused_name(name, used)
        used.add(alias)
        names[path] = alias
        statements.append(statement if alias == name else f"{statement} as {alias}")
    return statements, names


def _keyword_arguments(arguments: Mapping[str, Any], var_names: Mapping[str, str]) -> list[str]:
    """Render the arguments of a call. A name that Python cannot write there goes in a mapping."""
    plain = {
        name: value
        for name, value in arguments.items()
        if name.isidentifier() and not keyword.iskeyword(name)
    }
    others = {name: value for name, value in arguments.items() if name not in plain}
    return [
        *(f"        {name}={_value_expr(value, var_names)}," for name, value in plain.items()),
        *([f"        **{_value_expr(others, var_names)},"] if others else []),
    ]


def _text_argument(name: str, text: str, endings: tuple[str, ...], what: str) -> list[str]:
    """Render a command or a query, and keep Airflow from opening a file in its place.

    Airflow opens a file when the text ends like a file name. A space at the end prevents that,
    which is what the Airflow documentation advises for BashOperator. The Airflow adapter adds
    the same space.
    """
    if not text.endswith(endings):
        return [f"        {name}={text!r},"]
    return [
        f"        # The space at the end keeps Airflow from loading this {what} from a file.",
        f"        {name}={text + ' '!r},",
    ]


def _pipeline_folder(pipeline_file: Path, output_dir: Path | None) -> str:
    """Return the folder of a pipeline file as an exported file in `output_dir` names it."""
    folder = pipeline_file.parent
    return _path_from(output_dir, folder) or Path(os.path.abspath(folder)).as_posix()


def _path_from(folder: Path | None, target: Path) -> str | None:
    """Return the path that leads from a folder to a file or a folder, if there is one."""
    if folder is None:
        return None
    try:
        relative = os.path.relpath(target, folder)
    except ValueError:  # On Windows, no path leads from one drive to another.
        return None
    return Path(relative).as_posix()


def _reference(task: TaskSpec) -> str:
    return f"{task.operation}@{task.operation_version}"


def _value_expr(
    value: object, var_names: Mapping[str, str], callable_aliases: Mapping[str, str] = {}
) -> str:
    """Render a value as `repr` does, with the output of a task for each reference to one."""
    if isinstance(value, OutputRef):
        output = f"{var_names[value.producer]}.output"
        return output if value.output is None else f"{output}[{value.output!r}]"
    if isinstance(value, CallableName):
        return callable_aliases[value.name]
    if isinstance(value, PodResources):
        return (
            f"k8s.V1ResourceRequirements(requests={_value_expr(value.requests, var_names)}, "
            f"limits={_value_expr(value.limits, var_names)})"
        )
    if isinstance(value, dict):
        items = (f"{name!r}: {_value_expr(item, var_names)}" for name, item in value.items())
        return "{" + ", ".join(items) + "}"
    if isinstance(value, list):
        return f"[{', '.join(_value_expr(item, var_names) for item in value)}]"
    return _setting_expr(value)


def _ordered_tasks(tasks: tuple[TaskSpec, ...]) -> list[TaskSpec]:
    by_id = {task.task_id: task for task in tasks}
    sorter: TopologicalSorter[str] = TopologicalSorter()
    for task in tasks:
        sorter.add(task.task_id, *task.dependencies)
    return [by_id[task_id] for task_id in sorter.static_order() if task_id in by_id]


def _imported_names(import_lines: Iterable[str]) -> set[str]:
    """Return the names that some import statements give to a module."""
    return {
        alias.asname or alias.name.partition(".")[0]
        for statement in ast.parse("\n".join(import_lines)).body
        if isinstance(statement, ast.Import | ast.ImportFrom)
        for alias in statement.names
    }


def _var_names(ids: Iterable[str], imported: set[str]) -> dict[str, str]:
    """Choose the variable of each group and task. None takes a name that is already in use."""
    used = {*_RESERVED_NAMES} | imported
    mapping: dict[str, str] = {}
    for name in ids:
        candidate = _unused_name(_safe_identifier(name), used)
        used.add(candidate)
        mapping[name] = candidate
    return mapping


def _unused_name(base: str, used: Collection[str]) -> str:
    candidate = base
    counter = 2
    while candidate in used:
        candidate = f"{base}_{counter}"
        counter += 1
    return candidate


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
