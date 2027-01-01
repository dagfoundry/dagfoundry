"""Turn files into models: the one entry point for everything that needs a pipeline."""

import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dagfoundry.compiler.discovery import discover_files
from dagfoundry.compiler.freeze import build_model, build_source_map
from dagfoundry.compiler.inheritance import apply_defaults
from dagfoundry.compiler.project import PROJECT_FILE, Project, ProjectFinder
from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector, Severity
from dagfoundry.core.models import PipelineSpec, SourceMap
from dagfoundry.parsers.yaml import ParsedFile, parse_yaml
from dagfoundry.registry.builtin import BUILTIN_OPERATIONS
from dagfoundry.registry.operations import CallableRegistry, Operation, OperatorClasses
from dagfoundry.registry.redaction import Redaction
from dagfoundry.validation.dependencies import check_dependencies
from dagfoundry.validation.links import check_links
from dagfoundry.validation.schema import CheckedFile, check_pipeline_file
from dagfoundry.validation.semantic import (
    check_asset_conflicts,
    check_awaited_tasks,
    check_duplicate_dag_ids,
    check_operations,
)


@dataclass(frozen=True)
class CompiledPipeline:
    """A valid pipeline, with what is needed to explain it and to build it."""

    file: Path
    model: PipelineSpec
    source_map: SourceMap
    callables: CallableRegistry
    operations: tuple[Operation, ...] = ()
    container_runtime: Mapping[str, Any] | None = None
    classes: OperatorClasses = field(default_factory=OperatorClasses)
    project_source: ParsedFile | None = None
    redaction: Redaction = field(default_factory=Redaction)

    def model_parameter(self, task_id: str | None, name: str) -> object:
        """Return a parameter of a task, or None if it has no such parameter."""
        for task in self.model.tasks:
            if task.task_id == task_id:
                return dict(task.parameters.fields).get(name)
        return None


@dataclass(frozen=True)
class Compilation:
    """The valid pipelines in order of DAG ID, and every problem in the files."""

    pipelines: tuple[CompiledPipeline, ...]
    diagnostics: tuple[Diagnostic, ...]

    @property
    def has_errors(self) -> bool:
        return any(diagnostic.severity is Severity.ERROR for diagnostic in self.diagnostics)


def find_pipeline(folder: Path, dag_id: str) -> CompiledPipeline | None:
    """Compile the pipeline with a DAG ID, without parsing the files that never mention the ID.

    Errors in other files are ignored. Return None if there is no single valid pipeline with the
    ID among the files that mention it. Compile the whole folder then, to find out why.
    """
    files = [
        file for file in discover_files([folder], DiagnosticCollector()) if _mentions(file, dag_id)
    ]
    for pipeline in compile_pipelines(files).pipelines:
        if pipeline.model.dag_id == dag_id:
            return pipeline
    return None


def _mentions(file: Path, dag_id: str) -> bool:
    try:
        return dag_id.encode() in file.read_bytes()
    except OSError:
        return False


def compile_pipelines(inputs: Iterable[Path]) -> Compilation:
    """Compile files and folders together, and report every independent problem in them.

    A pipeline with an error is left out. The others are still returned.
    """
    inputs = tuple(inputs)
    collector = DiagnosticCollector()
    projects = ProjectFinder(collector)
    checked: list[tuple[Path, CheckedFile, Project, tuple[Operation, ...]]] = []
    for file in discover_files(inputs, collector):
        project = projects.project_of(file)
        # A pattern such as *.yaml can name the project file too. It has just been checked.
        if file.name == PROJECT_FILE and os.path.isfile(file):
            continue
        source = parse_yaml(file, collector)
        checked_file = (
            None if source is None else check_pipeline_file(source, collector, project.redaction)
        )
        if checked_file is not None:
            catalog = (*BUILTIN_OPERATIONS, *project.operations)
            check_dependencies(checked_file, collector, catalog)
            check_operations(
                checked_file,
                catalog,
                project.callables,
                collector,
                classes=project.classes,
                redaction=project.redaction,
            )
            checked.append((file, checked_file, project, catalog))
    files = [checked_file for _, checked_file, _, _ in checked]
    check_duplicate_dag_ids(files, collector)
    check_awaited_tasks(files, collector)
    check_asset_conflicts(files, collector)

    # A duplicate DAG ID is reported once, but it is an error in each of its files.
    broken: set[str] = set()
    for diagnostic in collector.diagnostics:
        if diagnostic.severity is Severity.ERROR:
            broken.add(diagnostic.location.file)
            broken.update(place.location.file for place in diagnostic.related)
    pipelines = []
    linked = []
    for file, checked_file, project, catalog in checked:
        content, source = checked_file.content, checked_file.source
        if source.file in broken or content is None or project.callables is None:
            continue
        content, origins = apply_defaults(content, source, project.defaults)
        model = build_model(content, catalog)
        linked.append((checked_file, model))
        pipelines.append(
            CompiledPipeline(
                file=file,
                model=model,
                source_map=build_source_map(content, source, origins, catalog),
                callables=project.callables,
                operations=project.operations,
                container_runtime=project.container_runtime,
                classes=project.classes,
                project_source=project.defaults.source if project.defaults else None,
                redaction=project.redaction,
            )
        )
    # A name can also be missing because its file has an error, or was not given.
    is_complete = not broken and any(os.path.isdir(path) for path in inputs)
    check_links(linked, collector, is_complete=is_complete)
    return Compilation(
        pipelines=tuple(sorted(pipelines, key=lambda pipeline: pipeline.model.dag_id)),
        diagnostics=collector.diagnostics,
    )
