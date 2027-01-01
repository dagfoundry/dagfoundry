"""Compare two revisions of compiled pipelines or canonical plans and report change impact."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import Any, TypeAlias, TypeVar

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.links import (
    DownstreamPipeline,
    LinkKind,
    PipelineLink,
    find_downstream_pipelines,
)
from dagfoundry.compiler.planner import PIPELINE_DEFAULTS, PLAN_VERSION, render_plan
from dagfoundry.compiler.project import ProjectFinder
from dagfoundry.compiler.risk import (
    ChangeClass,
    classify_setting,
    count_classes,
    find_renames,
    find_task_renames,
)
from dagfoundry.core.diagnostics import (
    Diagnostic,
    DiagnosticCollector,
    LogicalPath,
    Severity,
    SourceLocation,
)
from dagfoundry.core.graph import find_causes
from dagfoundry.core.groups import group_of
from dagfoundry.core.models import TASK_SETTINGS, FieldKey
from dagfoundry.registry.builtin import (
    AIRFLOW_OPERATOR,
    HTTP_REQUEST,
    HTTP_WAIT,
    PYTHON_BRANCH,
    PYTHON_OPERATIONS,
    SQL,
)
from dagfoundry.registry.redaction import Redaction, redact, strict_equal

_DagT = TypeVar("_DagT")
# Finds where a field is written, from the task ID (None for the pipeline) and the path.
_Locate: TypeAlias = Callable[[str | None, LogicalPath], SourceLocation | None]

# What a report still shows of a param whose name is sensitive.
_SHOWN_OF_PARAM = frozenset({"type", "description"})
_UNREADABLE = "unreadable"
_HAVE_CHECKS = (HTTP_REQUEST.reference, HTTP_WAIT.reference)
_USE_CALLABLES = frozenset(operation.reference for operation in PYTHON_OPERATIONS)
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
    change_class: ChangeClass = ChangeClass.OTHER

    def to_dict(self) -> dict[str, Any]:
        return {
            "field": self.field,
            "class": self.change_class,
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

    `sources` says where the added tasks are, and where the removed ones were. A renamed task is
    in both lists, because Airflow sees it so, and `renamed_tasks` gives its new ID by its old one.
    `task_groups` gives the ID of the closest group around each of these tasks that is in one.
    """

    dag_id: str
    pipeline_changes: tuple[FieldChange, ...]
    added_tasks: tuple[str, ...]
    removed_tasks: tuple[str, ...]
    modified_tasks: tuple[TaskChange, ...]
    downstream_review: tuple[DownstreamReview, ...]
    sources: Mapping[str, SourceLocation] = field(default_factory=dict)
    renamed_tasks: Mapping[str, str] = field(default_factory=dict)
    task_groups: Mapping[str, str] = field(default_factory=dict)

    @property
    def has_changes(self) -> bool:
        return bool(
            self.pipeline_changes or self.added_tasks or self.removed_tasks or self.modified_tasks
        )

    @property
    def task_classes(self) -> dict[str, ChangeClass]:
        """The class of each added and removed task."""
        return _classes_of(
            (self.added_tasks, ChangeClass.ADDED_TASK),
            (self.removed_tasks, ChangeClass.REMOVED_TASK),
            (_both_ids(self.renamed_tasks), ChangeClass.RENAMED_TASK),
        )


@dataclass(frozen=True)
class PlanDiff:
    """Complete change-impact comparison between a base and proposed revision.

    `sources` says where the added DAGs are, and where the removed ones were. A renamed DAG is in
    both lists, because Airflow sees it so, and `renamed_dags` gives its new ID by its old one.
    `downstream_pipelines` holds the unchanged ones that depend on a changed one. It stays empty for
    dag-factory files, whose links are not read.
    """

    added_dags: tuple[str, ...]
    removed_dags: tuple[str, ...]
    modified_dags: tuple[DagDiff, ...]
    unchanged_dags: tuple[str, ...]
    sources: Mapping[str, SourceLocation] = field(default_factory=dict)
    renamed_dags: Mapping[str, str] = field(default_factory=dict)
    downstream_pipelines: tuple[DownstreamPipeline, ...] = ()

    @property
    def has_changes(self) -> bool:
        return bool(self.added_dags or self.removed_dags or self.modified_dags)

    @property
    def dag_classes(self) -> dict[str, ChangeClass]:
        """The class of each added and removed DAG."""
        return _classes_of(
            (self.added_dags, ChangeClass.ADDED_DAG),
            (self.removed_dags, ChangeClass.REMOVED_DAG),
            (_both_ids(self.renamed_dags), ChangeClass.RENAMED_DAG),
        )

    @property
    def class_counts(self) -> dict[ChangeClass, int]:
        """How many changes there are of each class. A rename counts once."""

        def classes() -> Iterator[ChangeClass]:
            new_ids = set(self.renamed_dags.values())
            yield from (item for name, item in self.dag_classes.items() if name not in new_ids)
            for dag in self.modified_dags:
                new_ids = set(dag.renamed_tasks.values())
                yield from (item for name, item in dag.task_classes.items() if name not in new_ids)
                yield from (change.change_class for change in dag.pipeline_changes)
                for task in dag.modified_tasks:
                    yield from (change.change_class for change in task.changes)

        return count_classes(classes())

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
                "downstream_review_dags": len(self.downstream_pipelines),
                "classes": dict(self.class_counts),
            },
            "added_dags": list(self.added_dags),
            "removed_dags": list(self.removed_dags),
            "renamed_dags": dict(self.renamed_dags),
            "dag_classes": self.dag_classes,
            "dag_sources": _sources_to_dict(self.sources),
            "modified_dags": [
                {
                    "dag_id": d.dag_id,
                    "pipeline_changes": [c.to_dict() for c in d.pipeline_changes],
                    "added_tasks": list(d.added_tasks),
                    "removed_tasks": list(d.removed_tasks),
                    "renamed_tasks": dict(d.renamed_tasks),
                    "task_classes": d.task_classes,
                    "task_groups": dict(d.task_groups),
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
            "downstream_pipelines": [item.to_dict() for item in self.downstream_pipelines],
        }


def _classes_of(*groups: tuple[Iterable[str], ChangeClass]) -> dict[str, ChangeClass]:
    """Give each ID the class of the last group that has it."""
    found = {name: item for names, item in groups for name in names}
    return {name: found[name] for name in sorted(found)}


def _both_ids(renames: Mapping[str, str]) -> tuple[str, ...]:
    return (*renames.keys(), *renames.values())


def _source_to_dict(place: SourceLocation) -> dict[str, Any]:
    return {"file": place.file, "line": place.line}


def _sources_to_dict(sources: Mapping[str, SourceLocation]) -> dict[str, Any]:
    return {name: _source_to_dict(sources[name]) for name in sorted(sources)}


@dataclass(frozen=True)
class PlanComparison:
    """Result of comparing base and proposed paths, including any compile diagnostics.

    `diff` is None if a file has an error. The warnings of the proposed files come with a diff.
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
    if any(item.severity is Severity.ERROR for item in all_diags):
        return PlanComparison(diff=None, diagnostics=all_diags)
    return PlanComparison(diff_plan_documents(base_docs, proposed_docs), proposed_diags)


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
    diff = diff_dags(
        base_dags, proposed_dags, _diff_single_dag, lambda dag: _find(dag, None, ()), _dag_content
    )
    changed = {*diff.added_dags, *diff.removed_dags, *(dag.dag_id for dag in diff.modified_dags)}
    return replace(
        diff, downstream_pipelines=find_downstream_pipelines(base_dags, proposed_dags, changed)
    )


def _dag_content(dag: Mapping[str, Any]) -> str:
    """Return everything in a DAG except its ID, to find it again under another one."""
    return _fmt({name: dag[name] for name in dag if name != "dag_id" and name[0] != "_"})


def _task_content(task: Mapping[str, Any], renames: Mapping[str, str]) -> str:
    """Return everything in a task except its ID, with some of the tasks it needs renamed."""

    def follow(value: Any) -> Any:
        if isinstance(value, list):
            return [follow(item) for item in value]
        if not isinstance(value, dict):
            return value
        if value.keys() == {"$output_ref"}:
            reference = value["$output_ref"]
            producer = renames.get(reference["from"], reference["from"])
            return {"$output_ref": {**reference, "from": producer}}
        return {name: follow(item) for name, item in value.items()}

    content = {name: follow(value) for name, value in task.items() if name != "task_id"}
    if _reference(task) == PYTHON_BRANCH.reference:
        parameters = content["parameters"]
        # A choice comes after the branch, so its own new ID is not known yet. The name without
        # the groups stays the same when a whole group gets another name.
        choices = [name.rpartition(".")[2] for name in parameters["choices"]]
        content["parameters"] = {**parameters, "choices": choices}
    needed = task.get("dependencies", ())
    content["dependencies"] = sorted(renames.get(name, name) for name in needed)
    return _fmt(content)


def diff_dags(
    base_dags: Mapping[str, _DagT],
    proposed_dags: Mapping[str, _DagT],
    diff_dag: Callable[[str, _DagT, _DagT], DagDiff],
    locate: Callable[[_DagT], SourceLocation | None],
    content: Callable[[_DagT], str],
) -> PlanDiff:
    """Compute a PlanDiff, given how to compare one DAG and how to find where it is written.

    `content` returns everything in a DAG except its ID.
    """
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
        renamed_dags=find_renames(
            {dag_id: content(base_dags[dag_id]) for dag_id in removed},
            {dag_id: content(proposed_dags[dag_id]) for dag_id in added},
        ),
    )


def _places(places: Mapping[str, SourceLocation | None]) -> dict[str, SourceLocation]:
    return {name: place for name, place in places.items() if place is not None}


def _load_side(paths: list[Path]) -> tuple[dict[str, dict[str, Any]], tuple[Diagnostic, ...]]:
    if paths and all(path.suffix.lower() == ".json" and path.is_file() for path in paths):
        docs: dict[str, dict[str, Any]] = {}
        collector = DiagnosticCollector()
        projects = ProjectFinder(collector)
        for path in paths:
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, dict) or data.get("plan_version") != PLAN_VERSION:
                raise ValueError(
                    f'"{path}" is not a valid DagFoundry plan (expected plan_version {PLAN_VERSION}).'
                )
            for item in data.get("pipelines", ()):
                # A saved plan holds every value, and not which of them are sensitive.
                redaction = projects.project_of(path).redaction
                docs[str(item["dag_id"])] = {**item, "_redaction": redaction}
        return docs, collector.diagnostics

    result = compile_pipelines(paths)
    if result.has_errors:
        return {}, result.diagnostics
    return _compiled_to_docs(result.pipelines), result.diagnostics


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
            elif reference in _USE_CALLABLES:
                name = task["parameters"]["callable"]
                task["callable_path"] = compiled.callables.import_path(name)
            elif reference in _HAVE_CHECKS and "check" in task["parameters"]:
                name = task["parameters"]["check"]
                task["check_path"] = compiled.callables.import_path(name)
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
        entry["_redaction"] = compiled.redaction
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
            case ("check_path",):
                return in_project("callables", str(compiled.model_parameter(task_id, "check")))
            case ("class_path",):
                return in_project("operators", str(compiled.model_parameter(task_id, "class")))
            case ("operation" | "operation_version",):
                path = ("uses",)
            case ("dependencies", *rest):
                path = ("needs", *rest)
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
    hidden: Iterable[LogicalPath] = (),
) -> FieldChange:
    """Describe a change of a field, with the place of each part that differs.

    `hidden` holds the parts not to show, besides the ones that have a sensitive name.
    """
    places: tuple[list[SourceLocation], list[SourceLocation]] = ([], [])
    for part, *exists in changed_parts(before, after):
        for side, has_part, found in zip((base, proposed), exists, places, strict=True):
            place = _find(side, task_id, (*path, *part)) if has_part else None
            if place is not None and place not in found:
                found.append(place)
    named = (
        part
        for rules in _redactions(base, proposed)
        for value in (before, after)
        for part in rules.find_named(value)
    )
    before, after = redact(before, after, {*hidden, *named})
    return FieldChange(
        name or ".".join(map(str, path)), before, after, tuple(places[0]), tuple(places[1])
    )


def _redactions(base: Mapping[str, Any], proposed: Mapping[str, Any]) -> tuple[Redaction, ...]:
    """Return what each revision hides. A report hides what either of them does."""
    return tuple(side.get("_redaction") or Redaction() for side in (base, proposed))


def _is_sensitive(base: Mapping[str, Any], proposed: Mapping[str, Any], name: str) -> bool:
    return any(rules.hides(name) for rules in _redactions(base, proposed))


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
    "inlets",
    "outlets",
    "callable_path",
    "check_path",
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
            change = _change(base, proposed, None, (field_name,), before, after)
            found = classify_setting(field_name, before, after)
            pipeline_changes.append(replace(change, change_class=found))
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
                marked = (
                    part
                    for rules in _redactions(base, proposed)
                    for task in (b_task, p_task)
                    for part in rules.find_marked(_reference(task), task.get("parameters"))
                    if field_name == "parameters"
                )
                change = _change(
                    base, proposed, task_id, (field_name,), before, after, hidden=marked
                )
                if field_name == "dependencies":
                    change = _locate_needs(change, base, proposed, task_id)
                found = _classify_task_field(field_name, b_task, p_task)
                changes.append(replace(change, change_class=found))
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
        find_task_renames(base_tasks, proposed_tasks, _task_content),
        {task_id: group_of(task_id) for task_id in (*base_tasks, *proposed_tasks)},
    )


def _locate_needs(
    change: FieldChange, base: Mapping[str, Any], proposed: Mapping[str, Any], task_id: str
) -> FieldChange:
    """Locate the dependencies that only one revision has. A group around the task can add some."""

    def places(
        side: Mapping[str, Any], names: Any, others: Any, found: tuple[SourceLocation, ...]
    ) -> tuple[SourceLocation, ...]:
        own = (
            _find(side, task_id, ("dependencies", name))
            for name in names or ()
            if name not in (others or ())
        )
        return tuple(dict.fromkeys(place for place in own if place is not None)) or found

    before, after = change.before, change.after
    return replace(
        change,
        before_sources=places(base, before, after, change.before_sources),
        after_sources=places(proposed, after, before, change.after_sources),
    )


def _classify_task_field(
    name: str, base: Mapping[str, Any], proposed: Mapping[str, Any]
) -> ChangeClass:
    if name == "operation":
        return ChangeClass.CHANGED_OPERATOR
    if name in ("parameters", "class_path"):
        # Another way to write the same class is not another class.
        is_same = _operator_class(base) == _operator_class(proposed)
        return ChangeClass.OTHER if is_same else ChangeClass.CHANGED_OPERATOR
    return classify_setting(name, base.get(name), proposed.get(name))


def _operator_class(task: Mapping[str, Any]) -> object:
    """Return the class that a task names, or None for an operation that chooses its own."""
    if task.get("operation") != AIRFLOW_OPERATOR.reference.partition("@")[0]:
        return None
    return task.get("class_path") or task["parameters"]["class"]


def build_dag_diff(
    dag_id: str,
    pipeline_changes: Iterable[FieldChange],
    modified_tasks: Iterable[TaskChange],
    sources: Mapping[str, SourceLocation | None],
    base_tasks: Collection[str],
    dependencies: Mapping[str, Iterable[str]],
    renamed_tasks: Mapping[str, str],
    groups: Mapping[str, str],
) -> DagDiff:
    """Add to the changes in a DAG the tasks that come and go, and the ones to review.

    `dependencies` holds the tasks that each task of the proposed revision needs, and `groups` the
    ID of the group around each task, which is empty for a task outside any group.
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
        renamed_tasks=renamed_tasks,
        task_groups={name: groups[name] for name in sorted(direct_changed) if groups.get(name)},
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
            sides = before.get(name), after.get(name)
            hidden: set[LogicalPath] = set()
            if _is_sensitive(base, proposed, name):
                hidden = {
                    (part,) for side in sides for part in side or () if part not in _SHOWN_OF_PARAM
                }
            yield _change(base, proposed, None, path, *sides, hidden=hidden)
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

    def compare(path: LogicalPath, before: object, after: object, is_hidden: bool) -> None:
        if not strict_equal(before, after):
            hidden: tuple[LogicalPath, ...] = ((),) if is_hidden else ()
            changes.append(_change(base, proposed, None, path, before, after, hidden=hidden))

    for name in sorted(before_runtime.keys() | after_runtime.keys()):
        before, after = before_runtime.get(name), after_runtime.get(name)
        path: LogicalPath = ("container_runtime", name)
        if name != "environment_vars":
            compare(path, before, after, _is_sensitive(base, proposed, name))
        elif isinstance(before, dict | None) and isinstance(after, dict | None):
            before_vars, after_vars = before or {}, after or {}
            for variable in sorted(before_vars.keys() | after_vars.keys()):
                # Any variable can hold a password, whatever its name is.
                compare(
                    (*path, variable), before_vars.get(variable), after_vars.get(variable), True
                )
        else:
            compare(path, before, after, True)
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
            path: LogicalPath = ("files", parameter)
            hidden: tuple[LogicalPath, ...] = ()
            if _is_sensitive(base, proposed, parameter):
                # The name of the file is the value of the parameter, so name its line instead.
                path, hidden = ("parameters", parameter), ((),)
            yield _change(
                base,
                proposed,
                str(proposed_task["task_id"]),
                path,
                _short(before),
                _short(after),
                f"{parameter}_file",
                hidden,
            )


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
    causes = find_causes(
        {task_id: {str(name) for name in needed} for task_id, needed in dependencies.items()},
        direct_changed,
    )
    return tuple(DownstreamReview(task_id, origins) for task_id, origins in causes.items())


def render_diff_json(diff: PlanDiff) -> str:
    """Render a PlanDiff as deterministic JSON."""
    return json.dumps(diff.to_dict(), indent=2, ensure_ascii=False) + "\n"


def render_diff_text(diff: PlanDiff) -> str:
    """Render a PlanDiff for terminal review."""
    if not diff.has_changes:
        return f"No changes ({len(diff.unchanged_dags)} unchanged DAG(s)).\n"

    lines: list[str] = []
    for dag_id in diff.added_dags:
        what = _renamed_from(diff.renamed_dags, dag_id) or "added"
        lines.append(f"+ DAG {dag_id} ({what}){_at(diff.sources, dag_id)}")
    for dag_id in diff.removed_dags:
        what = _renamed_to(diff.renamed_dags, dag_id) or "removed"
        lines.append(f"- DAG {dag_id} ({what}){_at(diff.sources, dag_id)}")
    for dag in diff.modified_dags:
        lines.append(f"~ DAG {dag.dag_id} (modified)")
        for change in dag.pipeline_changes:
            lines.append(
                f"    pipeline.{change.field}: {_fmt(change.before)} -> {_fmt(change.after)}"
                f"{_risk_of(change)}"
            )
            lines.extend(f"      {places}" for places in _sources_of(change, "->"))
        for group, part in _by_group(dag):
            indent = "    "
            if group:
                lines.append(f"    group {group}")
                indent = "      "
            for task_id in part.added_tasks:
                what = _in_brackets(_renamed_from(dag.renamed_tasks, task_id))
                lines.append(f"{indent}+ task {task_id}{what}{_at(dag.sources, task_id)}")
            for task_id in part.removed_tasks:
                what = _in_brackets(_renamed_to(dag.renamed_tasks, task_id))
                lines.append(f"{indent}- task {task_id}{what}{_at(dag.sources, task_id)}")
            for task in part.modified_tasks:
                lines.append(f"{indent}~ task {task.task_id}")
                for change in task.changes:
                    lines.append(
                        f"{indent}    {change.field}: {_fmt(change.before)} -> "
                        f"{_fmt(change.after)}{_risk_of(change)}"
                    )
                    lines.extend(f"{indent}      {places}" for places in _sources_of(change, "->"))
        if dag.downstream_review:
            lines.append("    downstream tasks to review:")
            for item in dag.downstream_review:
                origins = ", ".join(item.caused_by)
                lines.append(f"      * {item.task_id} (upstream changed: {origins})")
    if diff.downstream_pipelines:
        lines.append("Downstream pipelines to review:")
        for pipeline in diff.downstream_pipelines:
            origins = ", ".join(pipeline.caused_by)
            lines.append(f"  * {pipeline.dag_id} (upstream changed: {origins})")
            lines.extend(f"      {text}" for text in _describe_links(pipeline))

    summary = diff.to_dict()["summary"]
    lines.append(
        f"Plan: {summary['added_dags']} added, {summary['modified_dags']} modified, "
        f"{summary['removed_dags']} removed, {summary['unchanged_dags']} unchanged "
        f"({summary['changed_tasks']} changed task(s), "
        f"{summary['downstream_review_tasks']} downstream to review)."
    )
    if risks := _risks(diff):
        lines.append(f"Risks: {risks}.")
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
    if count := len(diff.downstream_pipelines):
        lines.append(f"| Downstream pipelines to review | {count} |")

    if not diff.has_changes:
        lines.extend(["", "No behavioral changes detected."])
        return "\n".join(lines) + "\n"

    if risks := _risks(diff, "`"):
        lines.extend(["", f"**Risks:** {risks}"])

    if diff.added_dags:
        lines.extend(["", "### Added DAGs", ""])
        for dag_id in diff.added_dags:
            what = _in_brackets(_renamed_from(diff.renamed_dags, dag_id, "`"))
            lines.append(f"- `{dag_id}`{what}{_at(diff.sources, dag_id, '`')}")

    if diff.removed_dags:
        lines.extend(["", "### Removed DAGs", ""])
        for dag_id in diff.removed_dags:
            what = _in_brackets(_renamed_to(diff.renamed_dags, dag_id, "`"))
            lines.append(f"- `{dag_id}`{what}{_at(diff.sources, dag_id, '`')}")

    for dag in diff.modified_dags:
        lines.extend(["", f"### Modified DAG: `{dag.dag_id}`"])
        if dag.pipeline_changes:
            lines.extend(["", "**Pipeline settings**", ""])
            for change in dag.pipeline_changes:
                lines.append(
                    f"- `{change.field}`: `{_fmt(change.before)}` → `{_fmt(change.after)}`"
                    f"{_risk_of(change, '**')}"
                )
                lines.extend(f"  - Source: {places}" for places in _sources_of(change, "→", "`"))
        if dag.added_tasks or dag.removed_tasks or dag.modified_tasks:
            lines.extend(["", "**Direct task changes**", ""])
            for group, part in _by_group(dag):
                first_line = len(lines)
                for label, task_ids, renamed in (
                    ("Added", part.added_tasks, _renamed_from),
                    ("Removed", part.removed_tasks, _renamed_to),
                ):
                    for task_id in task_ids:
                        what = _in_brackets(renamed(dag.renamed_tasks, task_id, "`"))
                        place = _at(dag.sources, task_id, "`")
                        lines.append(f"- {label} task `{task_id}`{what}{place}")
                for task in part.modified_tasks:
                    changed_fields = ", ".join(f"`{c.field}`" for c in task.changes)
                    lines.append(f"- Modified task `{task.task_id}` ({changed_fields})")
                    for change in task.changes:
                        lines.append(
                            f"  - `{change.field}`: `{_fmt(change.before)}` → `{_fmt(change.after)}`"
                            f"{_risk_of(change, '**')}"
                        )
                        lines.extend(
                            f"    - Source: {places}" for places in _sources_of(change, "→", "`")
                        )
                if group:
                    # A list inside a list, so that a reader can see what belongs together.
                    tasks = [f"  {line}" for line in lines[first_line:]]
                    lines[first_line:] = [f"- Group `{group}`", *tasks]
        if dag.downstream_review:
            lines.extend(["", "**Downstream tasks to review**", ""])
            for item in dag.downstream_review:
                origins = ", ".join(f"`{o}`" for o in item.caused_by)
                lines.append(f"- `{item.task_id}` (upstream changed: {origins})")

    if diff.downstream_pipelines:
        lines.extend(["", "### Downstream pipelines to review", ""])
        for pipeline in diff.downstream_pipelines:
            origins = ", ".join(f"`{name}`" for name in pipeline.caused_by)
            lines.append(f"- `{pipeline.dag_id}` (upstream changed: {origins})")
            lines.extend(f"  - {text}" for text in _describe_links(pipeline, "`", "**"))

    return "\n".join(lines) + "\n"


def _describe_links(
    pipeline: DownstreamPipeline, quote: str = "", strong: str = ""
) -> Iterator[str]:
    """Say how a pipeline depends on each of the others, and which of these links are gone."""

    def describe(link: PipelineLink) -> str:
        name, upstream = f"{quote}{link.name}{quote}", f"{quote}{link.upstream}{quote}"
        match link.kind:
            case LinkKind.SCHEDULE:
                return f"runs after asset {name} of {upstream}"
            case LinkKind.INLET:
                return f"reads asset {name} of {upstream}"
            case LinkKind.TRIGGER:
                return f"is started by task {name} of {upstream}"
            case LinkKind.WAIT:
                return (
                    f"waits for task {name} of {upstream}" if link.name else f"waits for {upstream}"
                )

    for link in pipeline.links:
        lost = f"  {strong}[link lost]{strong}" if link in pipeline.lost_links else ""
        yield describe(link) + lost


def _by_group(dag: DagDiff) -> Iterator[tuple[str, DagDiff]]:
    """Split the changed tasks of a DAG by the group they are in. Those in no group come first."""

    def is_in(group: str, task_id: str) -> bool:
        return dag.task_groups.get(task_id, "") == group

    for group in sorted({"", *dag.task_groups.values()}):
        yield (
            group,
            replace(
                dag,
                added_tasks=tuple(name for name in dag.added_tasks if is_in(group, name)),
                removed_tasks=tuple(name for name in dag.removed_tasks if is_in(group, name)),
                modified_tasks=tuple(
                    task for task in dag.modified_tasks if is_in(group, task.task_id)
                ),
            ),
        )


def _risks(diff: PlanDiff, quote: str = "") -> str:
    """Count the risky changes by class, such as `fewer-retries (2), removed-dag (1)`."""
    counts = diff.class_counts.items()
    return ", ".join(f"{quote}{item}{quote} ({count})" for item, count in counts if item.is_risk)


def _risk_of(change: FieldChange, quote: str = "") -> str:
    """Return the class of a change to put behind it, if the class is a risk."""
    item = change.change_class
    return f"  {quote}[{item}]{quote}" if item.is_risk else ""


def _renamed_from(renames: Mapping[str, str], name: str, quote: str = "") -> str:
    old = next((old for old, new in renames.items() if new == name), None)
    return "" if old is None else f"renamed from {quote}{old}{quote}"


def _renamed_to(renames: Mapping[str, str], name: str, quote: str = "") -> str:
    return f"renamed to {quote}{renames[name]}{quote}" if name in renames else ""


def _in_brackets(text: str) -> str:
    return f" ({text})" if text else ""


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
