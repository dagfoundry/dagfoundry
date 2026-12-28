"""Compare two revisions of compiled pipelines or canonical plans and report change impact."""

from __future__ import annotations

import json
from collections import deque
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.planner import PLAN_VERSION, render_plan
from dagfoundry.core.diagnostics import Diagnostic


@dataclass(frozen=True)
class FieldChange:
    """One changed field between base and proposed revisions."""

    field: str
    before: Any
    after: Any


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
    """All direct and downstream changes within one modified DAG."""

    dag_id: str
    pipeline_changes: tuple[FieldChange, ...]
    added_tasks: tuple[str, ...]
    removed_tasks: tuple[str, ...]
    modified_tasks: tuple[TaskChange, ...]
    downstream_review: tuple[DownstreamReview, ...]

    @property
    def has_changes(self) -> bool:
        return bool(
            self.pipeline_changes or self.added_tasks or self.removed_tasks or self.modified_tasks
        )


@dataclass(frozen=True)
class PlanDiff:
    """Complete change-impact comparison between a base and proposed revision."""

    added_dags: tuple[str, ...]
    removed_dags: tuple[str, ...]
    modified_dags: tuple[DagDiff, ...]
    unchanged_dags: tuple[str, ...]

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
            "modified_dags": [
                {
                    "dag_id": d.dag_id,
                    "pipeline_changes": [
                        {"field": c.field, "before": c.before, "after": c.after}
                        for c in d.pipeline_changes
                    ],
                    "added_tasks": list(d.added_tasks),
                    "removed_tasks": list(d.removed_tasks),
                    "modified_tasks": [
                        {
                            "task_id": t.task_id,
                            "changes": [
                                {"field": c.field, "before": c.before, "after": c.after}
                                for c in t.changes
                            ],
                        }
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


@dataclass(frozen=True)
class PlanComparison:
    """Result of comparing base and proposed paths, including any compile diagnostics."""

    diff: PlanDiff | None
    diagnostics: tuple[Diagnostic, ...]

    @property
    def has_errors(self) -> bool:
        return bool(self.diagnostics)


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
    base_ids = set(base_dags)
    proposed_ids = set(proposed_dags)

    added = tuple(sorted(proposed_ids - base_ids))
    removed = tuple(sorted(base_ids - proposed_ids))

    modified: list[DagDiff] = []
    unchanged: list[str] = []

    for dag_id in sorted(base_ids & proposed_ids):
        dag_diff = _diff_single_dag(dag_id, base_dags[dag_id], proposed_dags[dag_id])
        if dag_diff.has_changes:
            modified.append(dag_diff)
        else:
            unchanged.append(dag_id)

    return PlanDiff(
        added_dags=added,
        removed_dags=removed,
        modified_dags=tuple(modified),
        unchanged_dags=tuple(unchanged),
    )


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
    items = list(pipelines)
    raw = json.loads(render_plan(p.model for p in items))
    by_dag_id = {p.model.dag_id: p for p in items}
    docs: dict[str, dict[str, Any]] = {}
    for entry in raw["pipelines"]:
        dag_id = str(entry["dag_id"])
        compiled = by_dag_id[dag_id]
        container_image = (
            compiled.container_runtime.get("image")
            if compiled.container_runtime is not None
            else None
        )
        if container_image is not None:
            entry["container_image"] = container_image
        container_ops = {
            f"{op.id}@{op.version}" for op in compiled.operations if op.kind == "container"
        }
        entry["_container_ops"] = sorted(container_ops)
        docs[dag_id] = entry
    return docs


_PIPELINE_FIELDS = (
    "schedule",
    "start_date",
    "timezone",
    "catchup",
    "owner",
    "tags",
    "container_image",
)
_TASK_FIELDS = (
    "operation",
    "operation_version",
    "parameters",
    "bindings",
    "dependencies",
    "retries",
)


def _diff_single_dag(
    dag_id: str,
    base: Mapping[str, Any],
    proposed: Mapping[str, Any],
) -> DagDiff:
    pipeline_changes: list[FieldChange] = []
    for field_name in _PIPELINE_FIELDS:
        before = base.get(field_name)
        after = proposed.get(field_name)
        if not _strict_equal(before, after):
            pipeline_changes.append(FieldChange(field_name, before, after))

    base_tasks = {str(t["task_id"]): t for t in base.get("tasks", ())}
    proposed_tasks = {str(t["task_id"]): t for t in proposed.get("tasks", ())}

    added_tasks = tuple(sorted(set(proposed_tasks) - set(base_tasks)))
    removed_tasks = tuple(sorted(set(base_tasks) - set(proposed_tasks)))

    base_image = base.get("container_image")
    proposed_image = proposed.get("container_image")
    image_changed = not _strict_equal(base_image, proposed_image)
    proposed_container_ops = set(proposed.get("_container_ops", ()))

    modified_tasks: list[TaskChange] = []
    for task_id in sorted(set(base_tasks) & set(proposed_tasks)):
        b_task = base_tasks[task_id]
        p_task = proposed_tasks[task_id]
        changes: list[FieldChange] = []
        for field_name in _TASK_FIELDS:
            before = b_task.get(field_name)
            after = p_task.get(field_name)
            if not _strict_equal(before, after):
                changes.append(FieldChange(field_name, before, after))
        op_ref = f"{p_task.get('operation')}@{p_task.get('operation_version')}"
        if image_changed and op_ref in proposed_container_ops:
            changes.append(FieldChange("container_image", base_image, proposed_image))
        if changes:
            modified_tasks.append(TaskChange(task_id=task_id, changes=tuple(changes)))

    direct_changed = set(added_tasks) | set(removed_tasks) | {t.task_id for t in modified_tasks}
    downstream_review = _compute_downstream_review(proposed_tasks, direct_changed)

    return DagDiff(
        dag_id=dag_id,
        pipeline_changes=tuple(pipeline_changes),
        added_tasks=added_tasks,
        removed_tasks=removed_tasks,
        modified_tasks=tuple(modified_tasks),
        downstream_review=downstream_review,
    )


def _compute_downstream_review(
    proposed_tasks: Mapping[str, Mapping[str, Any]],
    direct_changed: set[str],
) -> tuple[DownstreamReview, ...]:
    """Find transitive downstream tasks in `proposed_tasks` affected by `direct_changed`."""
    children: dict[str, list[str]] = {}
    for task_id, task in proposed_tasks.items():
        for dep in task.get("dependencies", ()):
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


def _strict_equal(left: Any, right: Any) -> bool:
    """Compare JSON values strictly so `1`, `1.0`, and `True` are not treated as equal."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(_strict_equal(left[k], right[k]) for k in left)
    if isinstance(left, list):
        return len(left) == len(right) and all(
            _strict_equal(a, b) for a, b in zip(left, right, strict=True)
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
        lines.append(f"+ DAG {dag_id} (added)")
    for dag_id in diff.removed_dags:
        lines.append(f"- DAG {dag_id} (removed)")
    for dag in diff.modified_dags:
        lines.append(f"~ DAG {dag.dag_id} (modified)")
        for change in dag.pipeline_changes:
            lines.append(
                f"    pipeline.{change.field}: {_fmt(change.before)} -> {_fmt(change.after)}"
            )
        for task_id in dag.added_tasks:
            lines.append(f"    + task {task_id}")
        for task_id in dag.removed_tasks:
            lines.append(f"    - task {task_id}")
        for task in dag.modified_tasks:
            lines.append(f"    ~ task {task.task_id}")
            for change in task.changes:
                lines.append(
                    f"        {change.field}: {_fmt(change.before)} -> {_fmt(change.after)}"
                )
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
        lines.extend(f"- `{dag_id}`" for dag_id in diff.added_dags)

    if diff.removed_dags:
        lines.extend(["", "### Removed DAGs", ""])
        lines.extend(f"- `{dag_id}`" for dag_id in diff.removed_dags)

    for dag in diff.modified_dags:
        lines.extend(["", f"### Modified DAG: `{dag.dag_id}`"])
        if dag.pipeline_changes:
            lines.extend(["", "**Pipeline settings**", ""])
            for change in dag.pipeline_changes:
                lines.append(
                    f"- `{change.field}`: `{_fmt(change.before)}` → `{_fmt(change.after)}`"
                )
        if dag.added_tasks or dag.removed_tasks or dag.modified_tasks:
            lines.extend(["", "**Direct task changes**", ""])
            lines.extend(f"- Added task `{task_id}`" for task_id in dag.added_tasks)
            lines.extend(f"- Removed task `{task_id}`" for task_id in dag.removed_tasks)
            for task in dag.modified_tasks:
                changed_fields = ", ".join(f"`{c.field}`" for c in task.changes)
                lines.append(f"- Modified task `{task.task_id}` ({changed_fields})")
                for change in task.changes:
                    lines.append(
                        f"  - `{change.field}`: `{_fmt(change.before)}` → `{_fmt(change.after)}`"
                    )
        if dag.downstream_review:
            lines.extend(["", "**Downstream tasks to review**", ""])
            for item in dag.downstream_review:
                origins = ", ".join(f"`{o}`" for o in item.caused_by)
                lines.append(f"- `{item.task_id}` (upstream changed: {origins})")

    return "\n".join(lines) + "\n"


def _fmt(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True)
