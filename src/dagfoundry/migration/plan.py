"""Compare two revisions of a dag-factory repository, as `dagfoundry plan` does for pipelines."""

import json
import math
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import date, datetime
from pathlib import Path
from typing import Any, TypeAlias

from dagfoundry.compiler.diff import (
    DagDiff,
    FieldChange,
    PlanComparison,
    TaskChange,
    build_dag_diff,
    changed_parts,
    diff_dags,
)
from dagfoundry.compiler.project import ProjectFinder
from dagfoundry.compiler.risk import ChangeClass, classify_setting, find_task_renames
from dagfoundry.core.diagnostics import (
    DiagnosticCollector,
    LogicalPath,
    SourceLocation,
    format_path,
)
from dagfoundry.migration.dagfactory import SPECIAL_KEYS, DagFactoryDag, read_dag_factory
from dagfoundry.parsers.yaml import TaggedValue
from dagfoundry.registry.redaction import Redaction, redact, strict_equal

# How a TaskFlow task names a task whose output it reads: +extract or +extract["key"].
_TASK_OUTPUT = re.compile(r"\+(\w*)(?:\[['\"].*['\"]\])?")
# How dag-factory finds the task in a mapped value such as XcomArg(extract).
_XCOM_ARG = re.compile(r"\(+(.*?)\)")
# The keys that _plain adds.
_MARKS = frozenset({"$date", "$tag", "$float"})
# Finds the class of a change from its path in the DAG and the two values.
_Classify: TypeAlias = Callable[[LogicalPath, Any, Any], ChangeClass]


def compare_dag_factory(
    base: Iterable[Path],
    proposed: Iterable[Path],
    base_defaults_folder: Path | None = None,
    defaults_folder: Path | None = None,
) -> PlanComparison:
    """Compare two revisions of dag-factory files, with every default merged into each DAG.

    If either has an error there is no diff, and the diagnostics say why. Otherwise the
    diagnostics are the warnings about the proposed revision.
    """
    before = read_dag_factory(base, base_defaults_folder)
    after = read_dag_factory(proposed, defaults_folder)
    if before.has_errors or after.has_errors:
        return PlanComparison(None, (*before.diagnostics, *after.diagnostics))
    # Only its sensitive names matter here. dag-factory does not know the project file.
    collector = DiagnosticCollector()
    projects = ProjectFinder(collector)
    redactions = {
        dag.file: projects.project_of(dag.file).redaction for dag in (*before.dags, *after.dags)
    }
    if collector.diagnostics:
        return PlanComparison(None, collector.diagnostics)

    def diff_dag(dag_id: str, base: DagFactoryDag, proposed: DagFactoryDag) -> DagDiff:
        rules = (redactions[base.file], redactions[proposed.file])
        return _diff_dag(dag_id, base, proposed, rules)

    diff = diff_dags(
        {dag.dag_id: dag for dag in before.dags},
        {dag.dag_id: dag for dag in after.dags},
        diff_dag,
        lambda dag: dag.location,
        lambda dag: _content(_normalize(dag.config)),
    )
    return PlanComparison(diff, after.diagnostics)


def _diff_dag(
    dag_id: str, base: DagFactoryDag, proposed: DagFactoryDag, rules: tuple[Redaction, ...]
) -> DagDiff:
    before, after = _normalize(base.config), _normalize(proposed.config)
    classify = _classifier(base, proposed)
    before_tasks, after_tasks = before.pop("tasks"), after.pop("tasks")
    modified = []
    for task_id in sorted(before_tasks.keys() & after_tasks.keys()):
        path = ("tasks", task_id)
        sides = before_tasks[task_id], after_tasks[task_id]
        changes = _changes(base, proposed, path, *sides, classify, rules)
        if found := tuple(changes):
            modified.append(TaskChange(task_id, found))
    return build_dag_diff(
        dag_id,
        _changes(base, proposed, (), before, after, classify, rules),
        modified,
        {
            task_id: dag.origins.get(("tasks", task_id))
            for dag, tasks in ((base, before_tasks), (proposed, after_tasks))
            for task_id in before_tasks.keys() ^ after_tasks.keys()
            if task_id in tasks
        },
        before_tasks.keys(),
        find_dependencies(proposed.config),
        find_task_renames(before_tasks, after_tasks, _task_content),
        {**_group_ids(base.config), **_group_ids(proposed.config)},
    )


# What kind of change it is


def _classifier(base: DagFactoryDag, proposed: DagFactoryDag) -> _Classify:
    """Return a function that classifies the changes between two revisions of a DAG."""
    before, after = _normalize(base.config), _normalize(proposed.config)
    # A task has another ID in Airflow when it moves to another group, or when its group does.
    old_ids, new_ids = airflow_task_ids(base.config), airflow_task_ids(proposed.config)
    moved = {name for name in old_ids.keys() & new_ids.keys() if old_ids[name] != new_ids[name]}
    groups_of_moved = {
        group for dag in (before, after) for name in moved for group in _groups_around(dag, name)
    }

    def classify(path: LogicalPath, old: Any, new: Any) -> ChangeClass:
        match path:
            case ("tasks", _, "operator" | "decorator"):
                return ChangeClass.CHANGED_OPERATOR
            case ("tasks", str(task_id), "task_group_name") if task_id in moved:
                return ChangeClass.RENAMED_TASK
            case ("tasks", str(task_id), "retries" | "execution_timeout" | "start_date" as name):
                # A task without a value of its own inherits one.
                return classify_setting(
                    name, _task_setting(before, task_id, name), _task_setting(after, task_id, name)
                )
            case ("task_groups", group) | (
                "task_groups",
                group,
                "prefix_group_id" | "parent_group_name",
            ) if group in groups_of_moved:
                return ChangeClass.RENAMED_TASK
            case (*_, "default_args"):
                return _classify_defaults(old, new)
            case (*_, "default_args", "retries" | "execution_timeout" | "start_date" as name):
                return classify_setting(name, old, new)
            case ("schedule" | "timetable" | "timezone" as name, *_):
                return classify_setting(name, old, new)
            case ("catchup" | "start_date" | "dagrun_timeout" as name,):
                return classify_setting(name, old, new)
        return ChangeClass.OTHER

    return classify


def _classify_defaults(old: Any, new: Any) -> ChangeClass:
    """Classify a change that adds or removes all the default arguments of a group."""
    old, new = (side if isinstance(side, dict) else {} for side in (old, new))
    for name in ("start_date", "retries", "execution_timeout"):
        found = classify_setting(name, old.get(name), new.get(name))
        if found.is_risk:
            return found
    return ChangeClass.OTHER


def _task_setting(dag: Mapping[str, Any], task_id: str, name: str) -> Any:
    """Return the value of a task, or else the default of the closest group or of the DAG."""
    task = dag["tasks"][task_id]
    groups = (dag["task_groups"][group] for group in _groups_around(dag, task_id))
    for fields in (task, *(group.get("default_args") for group in groups), dag["default_args"]):
        if isinstance(fields, dict) and name in fields:
            return fields[name]
    return None


def _groups_around(dag: Mapping[str, Any], task_id: str) -> list[str]:
    """Return the groups that a task is in, the closest one first."""
    found: list[str] = []
    group = dag["tasks"][task_id].get("task_group_name")
    while isinstance(group, str) and group in dag["task_groups"] and group not in found:
        found.append(group)
        group = dag["task_groups"][group].get("parent_group_name")
    return found


def _task_content(task: Mapping[str, Any], renames: Mapping[str, str]) -> str:
    """Return everything in a task except its ID, with some of the tasks it needs renamed."""
    needed = sorted(renames.get(name, name) for name in task["dependencies"])
    return _content({**task, "dependencies": needed})


def _content(value: Mapping[str, Any]) -> str:
    return json.dumps(value, sort_keys=True)


# What dag-factory builds from a value


def _normalize(config: Mapping[str, object]) -> dict[str, Any]:
    """Copy a DAG so that JSON can hold it, and so that two spellings of one thing are equal."""
    dag: dict[str, Any] = _plain(dict(config))
    dag.setdefault("default_args", {})
    # dag-factory reads these two from text as well.
    for original, fields in (
        (config, dag),
        (config.get("default_args") or {}, dag["default_args"]),
    ):
        assert isinstance(original, Mapping)
        for name in ("start_date", "end_date"):
            value = original.get(name)
            if isinstance(value, date) and not isinstance(value, datetime):
                fields[name] = value.isoformat()
    tags = dag.get("tags")
    if isinstance(tags, list) and all(isinstance(tag, str) for tag in tags):
        dag["tags"] = sorted(set(tags))
    for entry in (*dag["tasks"].values(), *dag["task_groups"].values()):
        # A list in most files, but dag-factory takes whatever it can loop over.
        needed = entry.get("dependencies", ())
        entry["dependencies"] = sorted({str(name) for name in needed})
    return dag


def _plain(value: object) -> Any:
    """Copy a value, and mark what JSON would confuse with text."""
    if isinstance(value, dict):
        return {name: _plain(item) for name, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    if isinstance(value, date):
        return {"$date": value.isoformat()}
    if isinstance(value, TaggedValue):
        return {"$tag": value.tag, "value": value.text}
    if isinstance(value, float) and not math.isfinite(value):
        return {"$float": str(value)}
    return value


def airflow_task_ids(config: Mapping[str, object]) -> dict[str, str]:
    """Return the ID of each task in Airflow, which starts with the names of its groups."""
    dag = _normalize(config)
    groups: dict[str, dict[str, Any]] = dag["task_groups"]

    def full_id(name: str, group: object, inside: frozenset[str]) -> str:
        if not isinstance(group, str) or group not in groups or group in inside:
            return name
        if not groups[group].get("prefix_group_id", True):
            return name
        parent = groups[group].get("parent_group_name")
        return f"{full_id(group, parent, inside | {group})}.{name}"

    return {
        task_id: full_id(task_id, task.get("task_group_name"), frozenset())
        for task_id, task in dag["tasks"].items()
    }


def _group_ids(config: Mapping[str, object]) -> dict[str, str]:
    """Return the group that each task is in, after the names of the groups around that."""
    dag = _normalize(config)
    return {name: ".".join(reversed(_groups_around(dag, name))) for name in dag["tasks"]}


def find_dependencies(config: Mapping[str, object]) -> dict[str, set[str]]:
    """Return the tasks that each task needs, through its groups and the outputs it reads too."""
    dag = _normalize(config)
    tasks: dict[str, dict[str, Any]] = dag["tasks"]
    groups: dict[str, dict[str, Any]] = dag["task_groups"]
    parents = {name: group.get("parent_group_name") for name, group in groups.items()}
    members: dict[str, set[str]] = {name: set() for name in groups}
    around: dict[str, set[str]] = {}
    for task_id, task in tasks.items():
        around[task_id] = set()
        group = task.get("task_group_name")
        while isinstance(group, str) and group in groups and group not in around[task_id]:
            around[task_id].add(group)
            members[group].add(task_id)
            group = parents[group]

    # An operator names the output of a task by its ID in Airflow, and a TaskFlow task does not.
    by_airflow_id = {full_id: task_id for task_id, full_id in airflow_task_ids(config).items()}
    result: dict[str, set[str]] = {}
    for task_id, task in tasks.items():
        needed = set(task["dependencies"])
        for group in around[task_id]:
            needed.update(groups[group]["dependencies"])
        # A name that is a task and a group means the group to dag-factory.
        result[task_id] = {
            found for name in needed for found in members.get(name, {name}) if found in tasks
        }
        outputs = _outputs_read(task)
        if "operator" in task:
            outputs = (by_airflow_id.get(name, "") for name in outputs)
        result[task_id].update(name for name in outputs if name in tasks)
    return result


def _outputs_read(task: Mapping[str, Any]) -> Iterator[str]:
    """Yield the names of the tasks whose output a task reads without naming a dependency."""
    mapped = task.get("expand")
    if "operator" in task:
        for value in mapped.values() if isinstance(mapped, dict) else ():
            if isinstance(value, str) and ".output" in value:
                yield value.partition(".output")[0]
            elif isinstance(value, str) and "XcomArg" in value:
                yield from _XCOM_ARG.findall(value)[:1]
        return
    for fields in (task, mapped, task.get("partial")):
        for value in fields.values() if isinstance(fields, dict) else ():
            if isinstance(value, str) and (match := _TASK_OUTPUT.fullmatch(value)):
                yield match[1]


# Changes


def _changes(
    base: DagFactoryDag,
    proposed: DagFactoryDag,
    path: LogicalPath,
    before: Any,
    after: Any,
    classify: _Classify,
    rules: tuple[Redaction, ...],
) -> Iterator[FieldChange]:
    """Compare two mappings field by field, down to the smallest one that differs."""
    for name in sorted(before.keys() | after.keys()):
        inner = (*path, name)
        old, new = before.get(name), after.get(name)
        if name in before and name in after:
            if _has_fields(old) and _has_fields(new):
                yield from _changes(base, proposed, inner, old, new, classify, rules)
                continue
            if strict_equal(old, new):
                continue
        # The report already names the task, so its fields are named without it.
        shown = inner[2:] if inner[0] == "tasks" else inner
        yield FieldChange(
            format_path(shown),
            *_redact(inner, old, new, rules),
            _places(base, inner, old, new),
            _places(proposed, inner, new, old),
            classify(inner, old, new),
        )


def _redact(
    path: LogicalPath, before: Any, after: Any, rules: tuple[Redaction, ...]
) -> tuple[Any, Any]:
    """Take out of a change what one of the revisions hides."""
    # The ID of a task or of a group is not the name of a value.
    names = path[2:] if path[0] in ("tasks", "task_groups") else path
    if any(rule.hides(name) for rule in rules for name in names):
        return redact(before, after, {()})
    parts = {part for rule in rules for side in (before, after) for part in rule.find_named(side)}
    return redact(before, after, parts)


def _has_fields(value: object) -> bool:
    """Say whether a value is a mapping that dag-factory merges, and not an object."""
    return isinstance(value, dict) and not value.keys() & (SPECIAL_KEYS | _MARKS)


def _places(
    dag: DagFactoryDag, path: LogicalPath, value: Any, other: Any
) -> tuple[SourceLocation, ...]:
    """Find the lines where a DAG writes what the other revision does not have."""
    if path not in dag.origins:
        return ()
    parts: list[LogicalPath] = []
    if isinstance(value, list) and isinstance(other, list):
        written = _written(dag.config, path)
        for index, item in enumerate(written if isinstance(written, list) else ()):
            if _plain(item) not in other:
                parts.append((index,))
    else:
        parts += (part for part, is_here, _ in changed_parts(value, other) if is_here)
    found: list[SourceLocation] = []
    for part in parts or [()]:
        while (*path, *part) not in dag.origins:
            part = part[:-1]
        place = dag.origins[(*path, *part)]
        if place not in found:
            found.append(place)
    return tuple(found)


def _written(value: Any, path: LogicalPath) -> Any:
    for name in path:
        value = value[name]
    return value
