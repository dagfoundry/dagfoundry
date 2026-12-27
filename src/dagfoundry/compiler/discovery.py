"""Find the files to compile, in the same order on every system."""

import os
from collections.abc import Iterable
from pathlib import Path

from dagfoundry.compiler.project import PROJECT_FILE
from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector, SourceLocation

_EXTENSIONS = (".yaml", ".yml")


def discover_files(inputs: Iterable[Path], collector: DiagnosticCollector) -> tuple[Path, ...]:
    """Return the given files and the YAML files in the given folders, each file once.

    A file that is named directly is returned whatever its extension, and even if it does not
    exist, because the parser reports that. Folders are searched to any depth, leaving out project
    files, names that start with a dot and links to other folders.
    """
    # Keyed by the real path, since a file can be reached by several names. The result must not
    # depend on which name came first.
    found: dict[str, Path] = {}
    for path in dict.fromkeys(inputs):
        for file in _files_in(path, collector) if os.path.isdir(path) else [path]:
            real_path = os.path.realpath(file)
            found[real_path] = min(file, found.get(real_path, file), key=Path.as_posix)
    # Path objects ignore case when they are compared on Windows. Strings never do.
    return tuple(sorted(found.values(), key=Path.as_posix))


def _files_in(folder: Path, collector: DiagnosticCollector) -> list[Path]:
    errors: list[OSError] = []
    files: list[Path] = []
    # Path.rglob treats links to folders differently from one Python version to the next.
    for parent, folders, names in os.walk(folder, onerror=errors.append):
        folders[:] = [name for name in folders if not name.startswith(".")]
        files += [
            Path(parent, name)
            for name in names
            if name.lower().endswith(_EXTENSIONS)
            and not name.startswith(".")
            and name != PROJECT_FILE
        ]
    for error in errors:
        collector.add(
            Diagnostic(
                code="DF001",
                location=SourceLocation(Path(error.filename).as_posix()),
                message=f"Cannot read the folder: {error.strerror}.",
            )
        )
    if not files and not errors:
        # Checking nothing must not look like success.
        collector.add(
            Diagnostic(
                code="DF005",
                location=SourceLocation(folder.as_posix()),
                message="The folder has no pipeline files (.yaml or .yml).",
            )
        )
    return files
