"""Find and read the project file, which holds what the pipelines of a project share."""

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dagfoundry.compiler.inheritance import DefaultsLayer
from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector
from dagfoundry.parsers.yaml import parse_yaml
from dagfoundry.registry.builtin import BUILTIN_OPERATIONS
from dagfoundry.registry.etl import CatalogLoadError, load_etl_catalog
from dagfoundry.registry.operations import CallableRegistry, Operation, OperatorClasses
from dagfoundry.registry.redaction import Redaction
from dagfoundry.validation.schema import check_project_file

PROJECT_FILE = "dagfoundry.yaml"


@dataclass(frozen=True)
class Project:
    """The settings of a project. `callables` is None if the file that lists them has a problem."""

    callables: CallableRegistry | None
    operations: tuple[Operation, ...] = ()
    container_runtime: Mapping[str, Any] | None = None
    classes: OperatorClasses = field(default_factory=OperatorClasses)
    defaults: DefaultsLayer | None = None
    redaction: Redaction = field(default_factory=Redaction)


def read_project(folder: Path) -> tuple[Project, tuple[Diagnostic, ...]]:
    """Return the project of the files in a folder, and the problems in its project file."""
    collector = DiagnosticCollector()
    return ProjectFinder(collector).project_of(folder / PROJECT_FILE), collector.diagnostics


class ProjectFinder:
    """Finds the project of each pipeline file, and reads each project file once."""

    def __init__(self, collector: DiagnosticCollector) -> None:
        self._collector = collector
        self._projects: dict[Path, Project] = {}

    def project_of(self, file: Path) -> Project:
        """Return the project of a file: the closest project file in its folder or above it.

        The search starts at the file, so that the working directory does not change the result.
        """
        folder = Path(os.path.abspath(file)).parent
        for candidate in (folder, *folder.parents):
            project_file = candidate / PROJECT_FILE
            if os.path.isfile(project_file):
                if project_file not in self._projects:
                    self._projects[project_file] = self._read(project_file, file)
                return self._projects[project_file]
        return Project(CallableRegistry())

    def _read(self, project_file: Path, file: Path) -> Project:
        project_dir = project_file.parent
        # Show the path the way the author wrote the path of the pipeline file, where possible.
        if not file.is_absolute() and project_file.is_relative_to(Path.cwd()):
            project_file = project_file.relative_to(Path.cwd())
        source = parse_yaml(project_file, self._collector)
        if source is None:
            return Project(None)
        content = check_project_file(source, self._collector)
        if content is None:
            return Project(None)
        callables = CallableRegistry()
        valid = True
        for name, import_path in content.callables.items():
            try:
                callables.register(name, import_path)
            except ValueError as error:
                valid = False
                path = ("callables", name)
                self._collector.add(
                    Diagnostic(
                        code="DF008",
                        location=source.locate_value(path),
                        path=path,
                        message=str(error),
                    )
                )

        for name, import_path in (content.operators or {}).items():
            try:
                OperatorClasses({name: import_path})
            except ValueError as error:
                valid = False
                path = ("operators", name)
                self._collector.add(
                    Diagnostic(
                        code="DF008",
                        location=source.locate_value(path),
                        path=path,
                        message=str(error),
                    )
                )

        seen_refs = {op.reference for op in BUILTIN_OPERATIONS}
        operations: list[Operation] = []
        for index, catalog_entry in enumerate(content.catalogs):
            catalog_path = project_dir / catalog_entry
            catalog_loc_path = ("catalogs", index)
            try:
                loaded = load_etl_catalog(catalog_path)
            except CatalogLoadError as error:
                valid = False
                self._collector.add(
                    Diagnostic(
                        code="DF008",
                        location=source.locate_value(catalog_loc_path),
                        path=catalog_loc_path,
                        message=str(error),
                    )
                )
                continue
            for operation in loaded:
                if operation.reference in seen_refs:
                    valid = False
                    self._collector.add(
                        Diagnostic(
                            code="DF008",
                            location=source.locate_value(catalog_loc_path),
                            path=catalog_loc_path,
                            message=(
                                f'Catalog "{catalog_entry}" redefines operation '
                                f'"{operation.reference}".'
                            ),
                        )
                    )
                else:
                    seen_refs.add(operation.reference)
                    operations.append(operation)

        return Project(
            callables if valid else None,
            tuple(operations),
            content.container_runtime,
            OperatorClasses(content.operators) if valid else OperatorClasses(),
            DefaultsLayer(content.defaults, source),
            Redaction(
                tuple(content.sensitive_names),
                {
                    operation.reference: operation.arguments_schema
                    for operation in operations
                    if operation.arguments_schema is not None
                },
            ),
        )
