"""Turn files into models: the one entry point for everything that needs a pipeline."""

import os
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from dagfoundry.compiler.discovery import discover_files
from dagfoundry.compiler.freeze import build_model, build_source_map
from dagfoundry.compiler.project import PROJECT_FILE, ProjectFinder
from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector, Severity
from dagfoundry.core.models import PipelineSpec, SourceMap
from dagfoundry.parsers.yaml import parse_yaml
from dagfoundry.registry.builtin import BUILTIN_OPERATIONS
from dagfoundry.registry.operations import CallableRegistry
from dagfoundry.validation.dependencies import check_dependencies
from dagfoundry.validation.schema import CheckedFile, check_pipeline_file
from dagfoundry.validation.semantic import check_duplicate_dag_ids, check_operations


@dataclass(frozen=True)
class CompiledPipeline:
    """A valid pipeline, with what is needed to explain it and to build it."""

    file: Path
    model: PipelineSpec
    source_map: SourceMap
    callables: CallableRegistry


@dataclass(frozen=True)
class Compilation:
    """The valid pipelines in order of DAG ID, and every problem in the files."""

    pipelines: tuple[CompiledPipeline, ...]
    diagnostics: tuple[Diagnostic, ...]

    @property
    def has_errors(self) -> bool:
        return any(diagnostic.severity is Severity.ERROR for diagnostic in self.diagnostics)


def compile_pipelines(inputs: Iterable[Path]) -> Compilation:
    """Compile files and folders together, and report every independent problem in them.

    A pipeline with an error is left out. The others are still returned.
    """
    collector = DiagnosticCollector()
    projects = ProjectFinder(collector)
    checked: list[tuple[Path, CheckedFile, CallableRegistry | None]] = []
    for file in discover_files(inputs, collector):
        callables = projects.project_of(file).callables
        # A pattern such as *.yaml can name the project file too. It has just been checked.
        if file.name == PROJECT_FILE and os.path.isfile(file):
            continue
        source = parse_yaml(file, collector)
        content = None if source is None else check_pipeline_file(source, collector)
        if content is not None:
            check_dependencies(content, collector)
            check_operations(content, BUILTIN_OPERATIONS, callables, collector)
            checked.append((file, content, callables))
    check_duplicate_dag_ids([content for _, content, _ in checked], collector)

    # A duplicate DAG ID is reported once, but it is an error in each of its files.
    broken: set[str] = set()
    for diagnostic in collector.diagnostics:
        if diagnostic.severity is Severity.ERROR:
            broken.add(diagnostic.location.file)
            broken.update(place.location.file for place in diagnostic.related)
    pipelines = [
        CompiledPipeline(
            file=file,
            model=(model := build_model(content.content)),
            source_map=build_source_map(model.dag_id, content.source),
            callables=callables,
        )
        for file, content, callables in checked
        if content.source.file not in broken
        and content.content is not None
        and callables is not None
    ]
    return Compilation(
        pipelines=tuple(sorted(pipelines, key=lambda pipeline: pipeline.model.dag_id)),
        diagnostics=collector.diagnostics,
    )
