"""Compare two revisions of compiled pipelines or canonical plans and report change impact."""

from __future__ import annotations

import hashlib
import json
from collections import deque
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, TypeAlias, TypeVar

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.planner import PIPELINE_DEFAULTS, PLAN_VERSION, render_plan
from dagfoundry.core.diagnostics import Diagnostic, LogicalPath, Severity, SourceLocation
from dagfoundry.core.models import TASK_SETTINGS, FieldKey
from dagfoundry.registry.builtin import AIRFLOW_OPERATOR, PYTHON_CALLABLE, SQL

_DagT = TypeVar("_DagT")
# Finds where a field is written, from the task ID (None for the pipeline) and the path.
_Locate: TypeAlias = Callable[[str | None, LogicalPath], SourceLocation | None]

# Shown in place of the value of an environment variable, which can be a password.
_HIDDEN = "(hidden)"
_HIDDEN_CHANGED = "(hidden, changed)"
_UNREADABLE = "unreadable"
# Starts the name of a change in one of the container settings.
_SETTING = "container_runtime."


@dataclass(frozen=True)
class FieldChange:
    """One changed field between base and proposed revisions.

    The sources say where each revision writes the parts that differ. A side has none if it does
    not write them, and neither side has any if it comes from a saved plan.
    """

    field: str
    before: Any
    after: Any
    before_sources: tuple[SourceLocation, ...] = ()
    after_sources: tuple[SourceLocation, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "field": self.field,
            "before": self.before,
            "after": self.after,
            "before_sources": [_source_to_dict(place) for place in self.before_sources],
            "after_sources": [_source_to_dict(place) for place in self.after_sources],
        }


@dataclass(frozen=True)
class TaskChange:
    """Direct changes to a single task."""

    task_id: str
    changes: tuple[FieldChange, ...]


@dataclass(frozen=True)
class DownstreamReview:
    """A downstream task not directly edited, but affected by upstream changes."""

    task_id: str
    caused_by: tuple[str, ...]


@dataclass(frozen=True)
class DagDiff:
    """All direct and downstream changes within one modified DAG.

    `sources` says where the added tasks are, and where the removed ones were.
    """

    dag_id: str
    pipeline_changes: tuple[FieldChange, ...]
    added_tasks: tuple[str, ...]
    removed_tasks: tuple[str, ...]
    modified_tasks: tuple[TaskChange, ...]
    downstream_review: tuple[DownstreamReview, ...]
    sources: Mapping[str, SourceLocation] = field(default_factory=dict)

    @property
    def has_changes(self) -> bool:
        return bool(
            self.pipeline_changes or self.added_tasks or self.removed_tasks or self.modified_tasks
        )


@dataclass(frozen=True)
class PlanDiff:
    """Complete change-impact comparison between a base and proposed revision.

    `sources` says where the added DAGs are, and where the removed ones were.
    """

    added_dags: tuple[str, ...]
    removed_dags: tuple[str, ...]
    modified_dags: tuple[DagDiff, ...]
    unchanged_dags: tuple[str, ...]
    sources: Mapping[str, SourceLocation] = field(default_factory=dict)

    @property
    def has_changes(self) -> bool:
        return bool(self.added_dags or self.removed_dags or self.modified_dags)

    def to_dict(self) -> dict[str, Any]:
        """Return a deterministic JSON-serializable dictionary."""
        return {
            "summary": {
                "added_dags": len(self.added_dags),
                "removed_dags": len(self.removed_dags),
                "modified_dags": len(self.modified_dags),
                "unchanged_dags": len(self.unchanged_dags),
                "changed_tasks": sum(
                    len(d.added_tasks) + len(d.removed_tasks) + len(d.modified_tasks)
                    for d in self.modified_dags
                ),
                "downstream_review_tasks": sum(
                    len(d.downstream_review) for d in self.modified_dags
                ),
            },
            "added_dags": list(self.added_dags),
            "removed_dags": list(self.removed_dags),
            "dag_sources": _sources_to_dict(self.sources),
            "modified_dags": [
                {
                    "dag_id": d.dag_id,
                    "pipeline_changes": [c.to_dict() for c in d.pipeline_changes],
                    "added_tasks": list(d.added_tasks),
                    "removed_tasks": list(d.removed_tasks),
                    "task_sources": _sources_to_dict(d.sources),
                    "modified_tasks": [
                        {"task_id": t.task_id, "changes": [c.to_dict() for c in t.changes]}
                        for t in d.modified_tasks
                    ],
                    "downstream_review": [
                        {"task_id": r.task_id, "caused_by": list(r.caused_by)}
                        for r in d.downstream_review
                    ],
                }
                for d in self.modified_dags
            ],
            "unchanged_dags": list(self.unchanged_dags),
        }


def _source_to_dict(place: SourceLocation) -> dict[str, Any]:
    return {"file": place.file, "line": place.line}


def _sources_to_dict(sources: Mapping[str, SourceLocation]) -> dict[str, Any]:
    return {name: _source_to_dict(sources[name]) for name in sorted(sources)}


@dataclass(frozen=True)
class PlanComparison:
    """Result of comparing base and proposed paths, including any compile diagnostics.

    `diff` is None if a file has an error. Warnings come with a diff.
    """

    diff: PlanDiff | None
    diagnostics: tuple[Diagnostic, ...]

    @property
    def has_errors(self) -> bool:
        return any(item.severity is Severity.ERROR for item in self.diagnostics)


def compare_paths(base_paths: Iterable[Path], proposed_paths: Iterable[Path]) -> PlanComparison:
    """Compile (or load canonical plan JSON from) base and proposed paths and diff them."""
    base_list = list(base_paths)
    proposed_list = list(proposed_paths)

    base_docs, base_diags = _load_side(base_list)
    proposed_docs, proposed_diags = _load_side(proposed_list)
    all_diags = (*base_diags, *proposed_diags)
    if all_diags:
        return PlanComparison(diff=None, diagnostics=all_diags)
    return PlanComparison(diff=diff_plan_documents(base_docs, proposed_docs), diagnostics=())


def compare_compiled(
    base: Iterable[CompiledPipeline], proposed: Iterable[CompiledPipeline]
) -> PlanDiff:
    """Compare two collections of compiled pipelines."""
    return diff_plan_documents(_compiled_to_docs(base), _compiled_to_docs(proposed))


def diff_plan_documents(
    base_dags: Mapping[str, dict[str, Any]],
    proposed_dags: Mapping[str, dict[str, Any]],
) -> PlanDiff:
    """Compute a PlanDiff between two `{dag_id: normalized_pipeline_dict}` mappings."""
    return diff_dags(base_dags, proposed_dags, _diff_single_dag, lambda dag: _find(dag, None, ()))


def diff_dags(
    base_dags: Mapping[str, _DagT],
    proposed_dags: Mapping[str, _DagT],
    diff_dag: Callable[[str, _DagT, _DagT], DagDiff],
    locate: Callable[[_DagT], SourceLocation | None],
) -> PlanDiff:
    """Compute a PlanDiff, given how to compare one DAG and how to find where it is written."""
    base_ids = set(base_dags)
    proposed_ids = set(proposed_dags)

    added = tuple(sorted(proposed_ids - base_ids))
    removed = tuple(sorted(base_ids - proposed_ids))

    modified: list[DagDiff] = []
    unchanged: list[str] = []

    for dag_id in sorted(base_ids & proposed_ids):
        dag_diff = diff_dag(dag_id, base_dags[dag_id], proposed_dags[dag_id])
        if dag_diff.has_changes:
            modified.append(dag_diff)
        else:
            unchanged.append(dag_id)

    return PlanDiff(
        added_dags=added,
        removed_dags=removed,
        modified_dags=tuple(modified),
        unchanged_dags=tuple(unchanged),
        sources=_places(
            {
                **{dag_id: locate(proposed_dags[dag_id]) for dag_id in added},
                **{dag_id: locate(base_dags[dag_id]) for dag_id in removed},
            }
        ),
    )


def _places(places: Mapping[str, SourceLocation | None]) -> dict[str, SourceLocation]:
    return {name: place for name, place in places.items() if place is not None}


def _load_side(paths: list[Path]) -> tuple[dict[str, dict[str, Any]], tuple[Diagnostic, ...]]:
    if paths and all(path.suffix.lower() == ".json" and path.is_file() for path in paths):
        docs: dict[str, dict[str, Any]] = {}
        for path in paths:
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, dict) or data.get("plan_version") != PLAN_VERSION:
                raise ValueError(
                    f'"{path}" is not a valid DagFoundry plan (expected plan_version {PLAN_VERSION}).'
                )
            for item in data.get("pipelines", ()):
                docs[str(item["dag_id"])] = dict(item)
        return docs, ()

    result = compile_pipelines(paths)
    if result.has_errors:
        return {}, result.diagnostics
    return _compiled_to_docs(result.pipelines), ()


def _compiled_to_docs(pipelines: Iterable[CompiledPipeline]) -> dict[str, dict[str, Any]]:
    """Return the plan of each pipeline, with what its DAG takes from outside the pipeline file.

    That is the content of SQL files, the import paths of callables and listed operator classes,
    the outputs that the catalog declares and the container settings. A saved plan holds the model only, so it has none of them.
    """
    items = list(pipelines)
    raw = json.loads(render_plan(p.model for p in items))
    by_dag_id = {p.model.dag_id: p for p in items}
    docs: dict[str, dict[str, Any]] = {}
    for entry in raw["pipelines"]:
        dag_id = str(entry["dag_id"])
        compiled = by_dag_id[dag_id]
        container_ops = {op.reference: op for op in compiled.operations if op.kind == "container"}
        uses_container = False
        for task in entry["tasks"]:
            reference = _reference(task)
            if reference in container_ops:
                uses_container = True
                outputs = container_ops[reference].output_ports
                task["expected_outputs"] = [port.name for port in outputs]
            elif reference == SQL.reference:
                query = task["parameters"]["query"]
                # The Airflow adapter reads a file by the same rule, from the same folder.
                if query.endswith(".sql"):
                    task["files"] = {"query": _file_fingerprint(compiled.file.parent / query)}
            elif reference == PYTHON_CALLABLE.reference:
                name = task["parameters"]["callable"]
                task["callable_path"] = compiled.callables.import_path(name)
            elif reference == AIRFLOW_OPERATOR.reference:
                written = task["parameters"]["class"]
                import_path = compiled.classes.import_path(written)
                # A task that names the import path itself already shows it in its parameters.
                if import_path != written:
                    task["class_path"] = import_path
        # A pipeline without container tasks does not use the container settings.
        if uses_container and compiled.container_runtime is not None:
            runtime = _plain(dict(compiled.container_runtime))
            image = runtime.pop("image", None)
            if image is not None:
                entry["container_image"] = image
            entry["container_runtime"] = runtime
        entry["_container_ops"] = sorted(container_ops)
        entry["_locate"] = _locator(compiled)
        docs[dag_id] = entry
    return docs


def _locator(compiled: CompiledPipeline) -> _Locate:
    """Return a function that finds where a field of a pipeline or of one of its tasks is written.

    It takes names from the plan, and returns None for a field that no file writes.
    """
    source_map, dag_id = compiled.source_map, compiled.model.dag_id

    def in_project(*path: str) -> SourceLocation | None:
        project = compiled.project_source
        if project is None or path not in project.key_locations:
            return None
        return project.locate(path)

    def locate(task_id: str | None, path: LogicalPath) -> SourceLocation | None:
        match path:
            case ():
                path = ("name",) if task_id is None else ()
            case ("container_image",):
                return in_project("container_runtime", "image")
            case ("container_runtime", str(name), *rest):
                return in_project("container_runtime", name, *map(str, rest))
            case ("expected_outputs",):
                return in_project("catalogs")
            case ("files", str(name)):
                query = str(compiled.model_parameter(task_id, name))
                if not query.endswith(".sql"):
                    return None
                return SourceLocation((compiled.file.parent / query).as_posix())
            case ("callable_path",):
                return in_project("callables", str(compiled.model_parameter(task_id, "callable")))
            case ("class_path",):
                return in_project("operators", str(compiled.model_parameter(task_id, "class")))
            case ("operation" | "operation_version",):
                path = ("uses",)
            case ("dependencies",):
                path = ("needs",)
            case ("parameters", *rest):
                path = ("with", *rest)
        first = FieldKey(dag_id, task_id, path[:1])
        if first not in source_map:
            return None
        # A part that the plan writes in another way than the file is found by what is around it.
        while FieldKey(dag_id, task_id, path) not in source_map:
            path = path[:-1]
        return source_map[FieldKey(dag_id, task_id, path)]

    return locate


def _find(side: Mapping[str, Any], task_id: str | None, path: LogicalPath) -> SourceLocation | None:
    """Find where a revision writes a field. A saved plan does not know."""
    locate: _Locate | None = side.get("_locate")
    return None if locate is None else locate(task_id, path)


def changed_parts(before: Any, after: Any) -> Iterator[tuple[LogicalPath, bool, bool]]:
    """Yield the path of each part that differs, and whether each side has it."""
    if not (isinstance(before, dict) and isinstance(after, dict)):
        if not strict_equal(before, after):
            yield (), True, True
        return
    for name in sorted(before.keys() | after.keys()):
        if name in before and name in after:
            for path, has_before, has_after in changed_parts(before[name], after[name]):
                yield (name, *path), has_before, has_after
        else:
            yield (name,), name in before, name in after


def _change(
    base: Mapping[str, Any],
    proposed: Mapping[str, Any],
    task_id: str | None,
    path: LogicalPath,
    before: Any,
    after: Any,
    name: str = "",
) -> FieldChange:
    """Describe a change of a field, with the place of each part that differs."""
    places: tuple[list[SourceLocation], list[SourceLocation]] = ([], [])
    for part, *exists in changed_parts(before, after):
        for side, has_part, found in zip((base, proposed), exists, places, strict=True):
            place = _find(side, task_id, (*path, *part)) if has_part else None
            if place is not None and place not in found:
                found.append(place)
    return FieldChange(
        name or ".".join(map(str, path)), before, after, tuple(places[0]), tuple(places[1])
    )


def _reference(task: Mapping[str, Any]) -> str:
    return f"{task.get('operation')}@{task.get('operation_version')}"


def _file_fingerprint(file: Path) -> str:
    """Hash a file as the Airflow adapter reads it, so that line endings make no difference."""
    try:
        text = file.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return _UNREADABLE
    return f"sha256:{hashlib.sha256(text.encode('utf-8')).hexdigest()}"


def _plain(value: object) -> Any:
    """Copy a value from a project file with each date as text, so that JSON can hold it."""
    if isinstance(value, dict):
        return {name: _plain(item) for name, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    if isinstance(value, date):
        return value.isoformat()
    return value


_PIPELINE_FIELDS = (
    "schedule",
    "start_date",
    "timezone",
    "catchup",
    "owner",
    "tags",
    # Params are compared one by one.
    *(name for name in PIPELINE_DEFAULTS if name != "params"),
)
_TASK_FIELDS = (
    "operation",
    "operation_version",
    "parameters",
    "bindings",
    "dependencies",
    *TASK_SETTINGS,
    "callable_path",
    "class_path",
    "expected_outputs",
)


def _diff_single_dag(
    dag_id: str,
    base: Mapping[str, Any],
    proposed: Mapping[str, Any],
) -> DagDiff:
    pipeline_changes: list[FieldChange] = []
    for field_name in _PIPELINE_FIELDS:
        default = PIPELINE_DEFAULTS.get(field_name)
        before = base.get(field_name, default)
        after = proposed.get(field_name, default)
        if not strict_equal(before, after):
            pipeline_changes.append(_change(base, proposed, None, (field_name,), before, after))
    pipeline_changes.extend(_param_changes(base, proposed))
    runtime_changes = _runtime_changes(base, proposed)
    pipeline_changes.extend(runtime_changes)

    base_tasks = {str(t["task_id"]): t for t in base.get("tasks", ())}
    proposed_tasks = {str(t["task_id"]): t for t in proposed.get("tasks", ())}

    added_tasks = tuple(sorted(set(proposed_tasks) - set(base_tasks)))
    removed_tasks = tuple(sorted(set(base_tasks) - set(proposed_tasks)))

    proposed_container_ops = set(proposed.get("_container_ops", ()))
    task_runtime_changes = _fold_settings(runtime_changes)

    modified_tasks: list[TaskChange] = []
    for task_id in sorted(set(base_tasks) & set(proposed_tasks)):
        b_task = base_tasks[task_id]
        p_task = proposed_tasks[task_id]
        changes: list[FieldChange] = []
        for field_name in _TASK_FIELDS:
            before = b_task.get(field_name)
            after = p_task.get(field_name)
            if not strict_equal(before, after):
                changes.append(_change(base, proposed, task_id, (field_name,), before, after))
        changes.extend(_file_changes(base, proposed, b_task, p_task))
        # Every container task runs with the container settings, so a change there changes it.
        if _reference(p_task) in proposed_container_ops:
            changes.extend(task_runtime_changes)
        if changes:
            modified_tasks.append(TaskChange(task_id=task_id, changes=tuple(changes)))

    return build_dag_diff(
        dag_id,
        pipeline_changes,
        modified_tasks,
        {
            **{task_id: _find(proposed, task_id, ()) for task_id in added_tasks},
            **{task_id: _find(base, task_id, ()) for task_id in removed_tasks},
        },
        base_tasks.keys(),
        {task_id: task.get("dependencies", ()) for task_id, task in proposed_tasks.items()},
    )


def build_dag_diff(
    dag_id: str,
    pipeline_changes: Iterable[FieldChange],
    modified_tasks: Iterable[TaskChange],
    sources: Mapping[str, SourceLocation | None],
    base_tasks: Collection[str],
    dependencies: Mapping[str, Iterable[str]],
) -> DagDiff:
    """Add to the changes in a DAG the tasks that come and go, and the ones to review.

    `dependencies` holds the tasks that each task of the proposed revision needs.
    """
    added_tasks = tuple(sorted(dependencies.keys() - set(base_tasks)))
    removed_tasks = tuple(sorted(set(base_tasks) - dependencies.keys()))
    modified_tasks = tuple(modified_tasks)
    direct_changed = set(added_tasks) | set(removed_tasks) | {t.task_id for t in modified_tasks}
    downstream_review = _compute_downstream_review(dependencies, direct_changed)

    return DagDiff(
        dag_id=dag_id,
        pipeline_changes=tuple(pipeline_changes),
        added_tasks=added_tasks,
        removed_tasks=removed_tasks,
        modified_tasks=modified_tasks,
        downstream_review=downstream_review,
        sources=_places(sources),
    )


def _param_changes(base: Mapping[str, Any], proposed: Mapping[str, Any]) -> Iterator[FieldChange]:
    """Compare the params of two revisions of a pipeline, one change per param."""
    before, after = (
        {
            param["name"]: {name: value for name, value in param.items() if name != "name"}
            for param in side.get("params", ())
        }
        for side in (base, proposed)
    )
    for name in sorted(before.keys() | after.keys()):
        if not strict_equal(before.get(name), after.get(name)):
            path = ("params", name)
            yield _change(base, proposed, None, path, before.get(name), after.get(name))
    # The trigger form shows the params in this order.
    if before.keys() == after.keys() and list(before) != list(after):
        yield _change(base, proposed, None, ("params",), list(before), list(after), "params_order")


def _runtime_changes(base: Mapping[str, Any], proposed: Mapping[str, Any]) -> list[FieldChange]:
    """Compare the container settings of two revisions of a pipeline, one change per setting."""
    changes: list[FieldChange] = []
    before, after = base.get("container_image"), proposed.get("container_image")
    if not strict_equal(before, after):
        changes.append(_change(base, proposed, None, ("container_image",), before, after))
    before_runtime = base.get("container_runtime") or {}
    after_runtime = proposed.get("container_runtime") or {}
    for name in sorted(before_runtime.keys() | after_runtime.keys()):
        before, after = before_runtime.get(name), after_runtime.get(name)
        path: LogicalPath = ("container_runtime", name)
        if name != "environment_vars":
            if not strict_equal(before, after):
                changes.append(_change(base, proposed, None, path, before, after))
        elif isinstance(before, dict | None) and isinstance(after, dict | None):
            before_vars, after_vars = before or {}, after or {}
            for variable in sorted(before_vars.keys() | after_vars.keys()):
                before, after = before_vars.get(variable), after_vars.get(variable)
                changes.extend(_hidden_change(base, proposed, (*path, variable), before, after))
        else:
            changes.extend(_hidden_change(base, proposed, path, before, after))
    return changes


def _fold_settings(changes: list[FieldChange]) -> list[FieldChange]:
    """Fold the changed container settings into one change, which each container task repeats.

    The pipeline lists them one by one. Repeating that list on every task would bury the rest.
    """
    settings = [change for change in changes if change.field.startswith(_SETTING)]
    folded = [change for change in changes if not change.field.startswith(_SETTING)]
    if settings:
        folded.append(
            FieldChange(
                "container_runtime",
                {change.field.removeprefix(_SETTING): change.before for change in settings},
                {change.field.removeprefix(_SETTING): change.after for change in settings},
                tuple(place for change in settings for place in change.before_sources),
                tuple(place for change in settings for place in change.after_sources),
            )
        )
    return folded


def _hidden_change(
    base: Mapping[str, Any],
    proposed: Mapping[str, Any],
    path: LogicalPath,
    before: object,
    after: object,
) -> Iterator[FieldChange]:
    """Report that a value changed without showing it, or anything computed from it."""
    if strict_equal(before, after):
        return
    shown_before = None if before is None else _HIDDEN
    shown_after = None if after is None else _HIDDEN if before is None else _HIDDEN_CHANGED
    yield _change(base, proposed, None, path, shown_before, shown_after)


def _file_changes(
    base: Mapping[str, Any],
    proposed: Mapping[str, Any],
    base_task: Mapping[str, Any],
    proposed_task: Mapping[str, Any],
) -> Iterator[FieldChange]:
    """Report each file of a task whose content changed, by the parameter that names the file."""
    before_files = base_task.get("files") or {}
    after_files = proposed_task.get("files") or {}
    for parameter in sorted(before_files.keys() | after_files.keys()):
        before, after = before_files.get(parameter), after_files.get(parameter)
        if before != after:
            task_id, path = str(proposed_task["task_id"]), ("files", parameter)
            shown = _short(before), _short(after)
            yield _change(base, proposed, task_id, path, *shown, f"{parameter}_file")


def _short(fingerprint: str | None) -> str | None:
    """Shorten a hash for a report. The comparison has already used all of it."""
    if fingerprint is None or not fingerprint.startswith("sha256:"):
        return fingerprint
    return fingerprint[: len("sha256:") + 12]


def _compute_downstream_review(
    dependencies: Mapping[str, Iterable[str]],
    direct_changed: set[str],
) -> tuple[DownstreamReview, ...]:
    """Find the tasks that need one of `direct_changed`, directly or through other tasks."""
    children: dict[str, list[str]] = {}
    for task_id, needed in dependencies.items():
        for dep in needed:
            children.setdefault(str(dep), []).append(task_id)

    causes: dict[str, set[str]] = {}
    for origin in sorted(direct_changed):
        queue: deque[str] = deque(children.get(origin, ()))
        visited: set[str] = set()
        while queue:
            current = queue.popleft()
            if current in visited:
                continue
            visited.add(current)
            if current not in direct_changed:
                causes.setdefault(current, set()).add(origin)
            queue.extend(children.get(current, ()))

    return tuple(
        DownstreamReview(task_id=task_id, caused_by=tuple(sorted(origins)))
        for task_id, origins in sorted(causes.items())
    )


def strict_equal(left: Any, right: Any) -> bool:
    """Compare JSON values strictly so `1`, `1.0`, and `True` are not treated as equal."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(strict_equal(left[k], right[k]) for k in left)
    if isinstance(left, list):
        return len(left) == len(right) and all(
            strict_equal(a, b) for a, b in zip(left, right, strict=True)
        )
    return bool(left == right)


def render_diff_json(diff: PlanDiff) -> str:
    """Render a PlanDiff as deterministic JSON."""
    return json.dumps(diff.to_dict(), indent=2, ensure_ascii=False) + "\n"


def render_diff_text(diff: PlanDiff) -> str:
    """Render a PlanDiff for terminal review."""
    if not diff.has_changes:
        return f"No changes ({len(diff.unchanged_dags)} unchanged DAG(s)).\n"

    lines: list[str] = []
    for dag_id in diff.added_dags:
        lines.append(f"+ DAG {dag_id} (added){_at(diff.sources, dag_id)}")
    for dag_id in diff.removed_dags:
        lines.append(f"- DAG {dag_id} (removed){_at(diff.sources, dag_id)}")
    for dag in diff.modified_dags:
        lines.append(f"~ DAG {dag.dag_id} (modified)")
        for change in dag.pipeline_changes:
            lines.append(
                f"    pipeline.{change.field}: {_fmt(change.before)} -> {_fmt(change.after)}"
            )
            lines.extend(f"      {places}" for places in _sources_of(change, "->"))
        for task_id in dag.added_tasks:
            lines.append(f"    + task {task_id}{_at(dag.sources, task_id)}")
        for task_id in dag.removed_tasks:
            lines.append(f"    - task {task_id}{_at(dag.sources, task_id)}")
        for task in dag.modified_tasks:
            lines.append(f"    ~ task {task.task_id}")
            for change in task.changes:
                lines.append(
                    f"        {change.field}: {_fmt(change.before)} -> {_fmt(change.after)}"
                )
                lines.extend(f"          {places}" for places in _sources_of(change, "->"))
        if dag.downstream_review:
            lines.append("    downstream tasks to review:")
            for item in dag.downstream_review:
                origins = ", ".join(item.caused_by)
                lines.append(f"      * {item.task_id} (upstream changed: {origins})")

    summary = diff.to_dict()["summary"]
    lines.append(
        f"Plan: {summary['added_dags']} added, {summary['modified_dags']} modified, "
        f"{summary['removed_dags']} removed, {summary['unchanged_dags']} unchanged "
        f"({summary['changed_tasks']} changed task(s), "
        f"{summary['downstream_review_tasks']} downstream to review)."
    )
    return "\n".join(lines) + "\n"


def render_diff_markdown(diff: PlanDiff) -> str:
    """Render a PR-ready GitHub Flavored Markdown change-impact report."""
    summary = diff.to_dict()["summary"]
    lines: list[str] = [
        "## DagFoundry Plan",
        "",
        "| Metric | Count |",
        "| --- | ---: |",
        f"| Added DAGs | {summary['added_dags']} |",
        f"| Modified DAGs | {summary['modified_dags']} |",
        f"| Removed DAGs | {summary['removed_dags']} |",
        f"| Unchanged DAGs | {summary['unchanged_dags']} |",
        f"| Directly changed tasks | {summary['changed_tasks']} |",
        f"| Downstream tasks to review | {summary['downstream_review_tasks']} |",
    ]

    if not diff.has_changes:
        lines.extend(["", "No behavioral changes detected."])
        return "\n".join(lines) + "\n"

    if diff.added_dags:
        lines.extend(["", "### Added DAGs", ""])
        lines.extend(f"- `{dag_id}`{_at(diff.sources, dag_id, '`')}" for dag_id in diff.added_dags)

    if diff.removed_dags:
        lines.extend(["", "### Removed DAGs", ""])
        lines.extend(
            f"- `{dag_id}`{_at(diff.sources, dag_id, '`')}" for dag_id in diff.removed_dags
        )

    for dag in diff.modified_dags:
        lines.extend(["", f"### Modified DAG: `{dag.dag_id}`"])
        if dag.pipeline_changes:
            lines.extend(["", "**Pipeline settings**", ""])
            for change in dag.pipeline_changes:
                lines.append(
                    f"- `{change.field}`: `{_fmt(change.before)}` → `{_fmt(change.after)}`"
                )
                lines.extend(f"  - Source: {places}" for places in _sources_of(change, "→", "`"))
        if dag.added_tasks or dag.removed_tasks or dag.modified_tasks:
            lines.extend(["", "**Direct task changes**", ""])
            for label, task_ids in (("Added", dag.added_tasks), ("Removed", dag.removed_tasks)):
                lines.extend(
                    f"- {label} task `{task_id}`{_at(dag.sources, task_id, '`')}"
                    for task_id in task_ids
                )
            for task in dag.modified_tasks:
                changed_fields = ", ".join(f"`{c.field}`" for c in task.changes)
                lines.append(f"- Modified task `{task.task_id}` ({changed_fields})")
                for change in task.changes:
                    lines.append(
                        f"  - `{change.field}`: `{_fmt(change.before)}` → `{_fmt(change.after)}`"
                    )
                    lines.extend(
                        f"    - Source: {places}" for places in _sources_of(change, "→", "`")
                    )
        if dag.downstream_review:
            lines.extend(["", "**Downstream tasks to review**", ""])
            for item in dag.downstream_review:
                origins = ", ".join(f"`{o}`" for o in item.caused_by)
                lines.append(f"- `{item.task_id}` (upstream changed: {origins})")

    return "\n".join(lines) + "\n"


def _at(sources: Mapping[str, SourceLocation], name: str, quote: str = "") -> str:
    """Return where a DAG or task is, to put behind its name."""
    return f"  {quote}{sources[name]}{quote}" if name in sources else ""


def _sources_of(change: FieldChange, arrow: str, quote: str = "") -> Iterator[str]:
    """Yield one line with the places in both revisions, if either is known."""
    if change.before_sources or change.after_sources:
        yield f" {arrow} ".join(
            ", ".join(f"{quote}{place}{quote}" for place in places) or "(not set)"
            for places in (change.before_sources, change.after_sources)
        )


def _fmt(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True)
