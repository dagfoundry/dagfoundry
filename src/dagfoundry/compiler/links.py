"""Find which pipelines depend on each other, in the plans of two revisions."""

from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from dagfoundry.core.graph import find_causes
from dagfoundry.registry.builtin import DAG_TRIGGER, DAG_WAIT


class LinkKind(StrEnum):
    """How a pipeline depends on another one."""

    SCHEDULE = "schedule"
    INLET = "inlet"
    TRIGGER = "trigger"
    WAIT = "wait"


@dataclass(frozen=True, order=True)
class PipelineLink:
    """A pipeline that depends on another one, which is the upstream.

    The name is that of the asset, or the ID of the task of the upstream pipeline that starts this
    one or that it waits for. It is empty for a wait for a whole run.
    """

    upstream: str
    downstream: str
    kind: LinkKind
    name: str


@dataclass(frozen=True)
class DownstreamPipeline:
    """A pipeline that did not change, but depends on one that did.

    `links` holds the links to the changed pipelines and to the others that depend on them. Those
    in `lost_links` too are in the base revision only.
    """

    dag_id: str
    caused_by: tuple[str, ...]
    links: tuple[PipelineLink, ...]
    lost_links: frozenset[PipelineLink] = frozenset()

    def to_dict(self) -> dict[str, Any]:
        return {
            "dag_id": self.dag_id,
            "caused_by": list(self.caused_by),
            "links": [
                {
                    "upstream": link.upstream,
                    "kind": link.kind,
                    "name": link.name or None,
                    "is_lost": link in self.lost_links,
                }
                for link in self.links
            ],
        }


def find_downstream_pipelines(
    base: Mapping[str, Mapping[str, Any]],
    proposed: Mapping[str, Mapping[str, Any]],
    changed: Collection[str],
) -> tuple[DownstreamPipeline, ...]:
    """Find the unchanged pipelines that depend on a changed one, also through others.

    A pipeline whose upstream renamed an asset has its link in the base revision only, so the
    links of both revisions count.
    """
    before, after = _find_links(base), _find_links(proposed)
    links = sorted(before | after)
    upstreams: dict[str, set[str]] = {}
    for link in links:
        upstreams.setdefault(link.downstream, set()).add(link.upstream)
    causes = find_causes(upstreams, changed)
    affected = {*changed, *causes}
    return tuple(
        DownstreamPipeline(
            dag_id,
            origins,
            tuple(
                link for link in links if link.downstream == dag_id and link.upstream in affected
            ),
            frozenset(link for link in before - after if link.downstream == dag_id),
        )
        for dag_id, origins in causes.items()
    )


def _find_links(dags: Mapping[str, Mapping[str, Any]]) -> set[PipelineLink]:
    """Find the links between the pipelines of one revision, and not those to anything else."""
    producers: dict[str, set[str]] = {}
    for dag_id, dag in dags.items():
        for task in dag.get("tasks", ()):
            for asset in task.get("outlets") or ():
                producers.setdefault(_asset_name(asset), set()).add(dag_id)

    def links() -> Iterator[PipelineLink]:
        for dag_id, dag in dags.items():
            schedule = dag.get("schedule")
            if isinstance(schedule, Mapping) and "assets" in schedule:
                for name in _assets_in(schedule["assets"]):
                    for producer in producers.get(name, ()):
                        yield PipelineLink(producer, dag_id, LinkKind.SCHEDULE, name)
            for task in dag.get("tasks", ()):
                for asset in task.get("inlets") or ():
                    name = _asset_name(asset)
                    for producer in producers.get(name, ()):
                        yield PipelineLink(producer, dag_id, LinkKind.INLET, name)
                reference = f"{task.get('operation')}@{task.get('operation_version')}"
                other = (task.get("parameters") or {}).get("dag")
                # A template is not the ID of a pipeline either.
                if not isinstance(other, str) or other not in dags:
                    continue
                if reference == DAG_TRIGGER.reference:
                    yield PipelineLink(dag_id, other, LinkKind.TRIGGER, str(task["task_id"]))
                elif reference == DAG_WAIT.reference:
                    awaited = str(task["parameters"].get("task") or "")
                    yield PipelineLink(other, dag_id, LinkKind.WAIT, awaited)

    return {link for link in links() if link.upstream != link.downstream}


def _asset_name(asset: Any) -> str:
    return str(asset["name"] if isinstance(asset, Mapping) else asset)


def _assets_in(condition: Any) -> Iterator[str]:
    """Yield the name of each asset in a condition, as a plan writes it."""
    if isinstance(condition, Mapping) and "name" not in condition:
        for parts in condition.values():
            for part in parts:
                yield from _assets_in(part)
    else:
        yield _asset_name(condition)
