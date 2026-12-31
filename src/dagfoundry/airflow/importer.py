"""Let Airflow load pipeline files itself, without a Python file in the DAG folder.

Airflow 3.4.0 added the importer interface, and calls it experimental: it can change in a minor
release. Nothing else in DagFoundry imports this module, so the rest works with every Airflow 3.
"""

import re
import traceback
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

from airflow.sdk.importers import (
    AbstractDagImporter,
    DagDefinition,
    DagImportError,
    DagImportResult,
    DagSourceCode,
    FilesystemDagDefinition,
    find_file_dag_definitions,
    get_file_suffix,
)
from airflow.sdk.importers.yaml_importer import YamlDagImporter

from dagfoundry.airflow.builder import build_compiled
from dagfoundry.airflow.operators import DagBuildError
from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.compiler.project import PROJECT_FILE
from dagfoundry.core.diagnostics import Diagnostic
from dagfoundry.core.exceptions import InvalidPipelineError

if TYPE_CHECKING:
    from airflow.dag_processing.bundles.base import BaseDagBundle

# A key of a pipeline file. One of the two is enough, so that a file with a misspelled or missing
# key is still an import error and does not disappear.
_PIPELINE_KEY = re.compile(
    rb"""(?:^|[{,])[ \t]*["']?(?:pipeline|tasks)["']?[ \t]*:""", re.MULTILINE
)


# Without Airflow the base class has no type. With it, there is nothing to ignore.
class PipelineImporter(AbstractDagImporter[FilesystemDagDefinition]):  # type: ignore[misc, unused-ignore]
    """Loads the pipeline files of a DAG bundle.

    Airflow gives each file extension to one importer. A file in Airflow's own YAML format, which
    names its `$schema`, therefore goes on to Airflow's importer, so that a bundle can hold both.
    """

    def __init__(self) -> None:
        # Airflow replaces this with the `extensions` in its configuration, if there are any.
        self.supported_extensions = [".yaml", ".yml"]
        self._airflow_format = YamlDagImporter()

    def can_handle(self, definition: DagDefinition | str | Path) -> bool:
        """Say whether a file has one of the extensions."""
        return get_file_suffix(definition) in self.supported_extensions

    def list_dag_definitions(
        self, bundle: "BaseDagBundle", *, safe_mode: bool = True
    ) -> Iterator[FilesystemDagDefinition | DagImportError]:
        """Yield the files that `dagfoundry validate` would read, except what .airflowignore names.

        In safe mode, which is Airflow's default, YAML files for other tools are left out too.
        """
        for definition in find_file_dag_definitions(bundle.path, self.supported_extensions):
            # Only the names below the bundle count, because its own folder can start with a dot.
            names = Path(definition.get_relative_loc(bundle.path)).parts
            if definition.path.name == PROJECT_FILE or any(name.startswith(".") for name in names):
                continue
            if self.might_contain_dag(definition, safe_mode):
                yield definition

    def might_contain_dag(self, definition: DagDefinition, safe_mode: bool) -> bool:
        """Look for a key of a pipeline file, or for Airflow's own format."""
        if not safe_mode:
            return True
        try:
            content = definition.read_bytes()
        except OSError:
            return True  # The import reports why it cannot be read.
        return _PIPELINE_KEY.search(content) is not None or self._is_airflow_format(definition)

    def import_definition(
        self, definition: FilesystemDagDefinition, bundle: "BaseDagBundle"
    ) -> DagImportResult:
        """Build the DAG of a file. A problem in it does not affect the other files."""
        if self._is_airflow_format(definition):
            return self._airflow_format.import_definition(definition, bundle)
        result = DagImportResult(definition=definition)
        compilation = compile_pipelines([definition.path])
        if compilation.has_errors:
            result.errors.append(_describe_errors(definition, compilation.diagnostics))
            return result
        try:
            result.dags += [build_compiled(pipeline) for pipeline in compilation.pipelines]
        except DagBuildError as error:
            result.errors.append(DagImportError(repr(definition), str(error)))
        except Exception as error:  # noqa: BLE001 - Airflow can refuse a DAG with any exception.
            result.errors.append(
                DagImportError(repr(definition), str(error), stacktrace=traceback.format_exc())
            )
        return result

    def get_source_code(
        self, definition: DagDefinition, dag_id: str | None = None
    ) -> DagSourceCode:
        """Return the file as it is, for the Code tab."""
        return DagSourceCode(source_code=definition.read_text(), language="yaml")

    def _is_airflow_format(self, definition: DagDefinition) -> bool:
        try:
            definition.read_bytes()
        except OSError:
            return False
        return bool(self._airflow_format.might_contain_dag(definition, safe_mode=True))


def _describe_errors(
    definition: FilesystemDagDefinition, diagnostics: tuple[Diagnostic, ...]
) -> DagImportError:
    """Put every problem in one import error, because Airflow keeps only one for each file.

    Its other fields hold the first problem in the file. It belongs to the pipeline file even if
    the problem is in the project file, since that is the DAG that is missing.
    """
    error = DagImportError(
        repr(definition), str(InvalidPipelineError(diagnostics)), error_type="validation"
    )
    file = definition.path.as_posix()
    for diagnostic in diagnostics:
        if diagnostic.location.file == file:
            error.line_number = diagnostic.location.line
            error.column_number = diagnostic.location.column
            error.suggestion = diagnostic.suggestion
            break
    return error
