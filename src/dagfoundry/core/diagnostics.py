"""Problems found in configuration files: their codes, their order and how they are shown."""

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import TypeAlias

from rich.console import Console
from rich.text import Text

# Every code and its title. docs/diagnostics.md lists the same codes and explains the number
# ranges. A released code never changes meaning.
CODES: Mapping[str, str] = MappingProxyType(
    {
        "DF001": "Unreadable file or folder",
        "DF002": "Invalid YAML",
        "DF003": "Unsupported YAML",
        "DF004": "Repeated key",
        "DF005": "Empty folder",
        "DF006": "Unknown field",
        "DF007": "Missing field",
        "DF008": "Invalid value",
        "DF009": "Unsupported schema version",
        "DF101": "Unknown reference",
        "DF102": "Duplicate DAG ID",
        "DF103": "Conflicting asset",
        "DF104": "Asset that no pipeline produces",
        "DF203": "Dependency cycle",
        "DF204": "Branch that does not match its choices",
        "DF205": "Loop between pipelines",
        "DF301": "Unknown operation",
        "DF302": "Missing parameter",
        "DF303": "Invalid parameter value",
        "DF304": "Unknown parameter",
        "DF305": "Unregistered callable",
        "DF306": "Unsupported output reference",
        "DF307": "Unlisted operator class",
        "DF401": "Unsupported dag-factory construct",
        "DF402": "Merge rule that depends on the version",
    }
)

# A string is a mapping key and an integer is a list index.
LogicalPath: TypeAlias = tuple[str | int, ...]

_PLAIN_KEY = re.compile(r"[\w-]+")
_CONTROL_CHARACTER = re.compile(r"[\x00-\x1f\x7f-\x9f]")


class Severity(StrEnum):
    """How serious a diagnostic is. Only an error makes a run fail."""

    ERROR = "error"
    WARNING = "warning"


@dataclass(frozen=True)
class SourceLocation:
    """A place in a file. Lines and columns count from 1; a whole-file problem has neither."""

    file: str
    line: int | None = None
    column: int | None = None

    def __post_init__(self) -> None:
        if self.line is None and self.column is not None:
            raise ValueError("A column needs a line.")
        if any(number is not None and number < 1 for number in (self.line, self.column)):
            raise ValueError("Lines and columns count from 1.")

    def __str__(self) -> str:
        return self.file if self.line is None else f"{self.file}:{self.line}"


@dataclass(frozen=True)
class RelatedLocation:
    """Another place that helps explain a diagnostic, such as the first of two definitions."""

    location: SourceLocation
    label: str


@dataclass(frozen=True, kw_only=True)
class Diagnostic:
    """One problem. The message and the suggestion are separate sentences, shown together."""

    code: str
    location: SourceLocation
    path: LogicalPath = ()
    message: str
    suggestion: str | None = None
    severity: Severity = Severity.ERROR
    related: tuple[RelatedLocation, ...] = ()

    def __post_init__(self) -> None:
        if self.code not in CODES:
            raise ValueError(
                f'Diagnostic code "{self.code}" is not registered. '
                "Add it to CODES in dagfoundry/core/diagnostics.py and to docs/diagnostics.md."
            )


class DiagnosticCollector:
    """Gathers diagnostics, so that one run reports every problem and not only the first."""

    def __init__(self) -> None:
        self._diagnostics: list[Diagnostic] = []

    def add(self, diagnostic: Diagnostic) -> None:
        self._diagnostics.append(diagnostic)

    @property
    def diagnostics(self) -> tuple[Diagnostic, ...]:
        """Everything collected so far, in the order of sort_diagnostics."""
        return sort_diagnostics(self._diagnostics)


def sort_diagnostics(diagnostics: Iterable[Diagnostic]) -> tuple[Diagnostic, ...]:
    """Order by file, line, column and code. Whole-file problems come first in their file."""

    def key(diagnostic: Diagnostic) -> tuple[str, int, int, str, str]:
        location = diagnostic.location
        # The repr holds every field, so only equal diagnostics can tie.
        return (
            location.file,
            location.line or 0,
            location.column or 0,
            diagnostic.code,
            repr(diagnostic),
        )

    return tuple(sorted(diagnostics, key=key))


def format_path(path: LogicalPath) -> str:
    """Write a path as tasks.load.needs[0]. An unusual key is quoted, as in tasks["a.b"].uses."""
    text = ""
    for segment in path:
        if isinstance(segment, int):
            text += f"[{segment}]"
        elif _PLAIN_KEY.fullmatch(segment):
            text += f".{segment}" if text else segment
        else:
            text += f"[{json.dumps(segment, ensure_ascii=False)}]"
    return text


def render_text(diagnostics: Iterable[Diagnostic], console: Console, note: str = "") -> None:
    """Print diagnostics for a person to read, then a summary line that ends with the note."""

    def line(text: str) -> Text:
        # Text keeps the string as it is, so "[red]" in a file is not read as Rich markup.
        return Text(_printable(text, console))

    ordered = sort_diagnostics(diagnostics)
    lines: list[Text] = []
    for diagnostic in ordered:
        is_warning = diagnostic.severity is Severity.WARNING
        path = format_path(diagnostic.path)
        header = line(f"{diagnostic.code}  {diagnostic.location}" + (f"  {path}" if path else ""))
        header.stylize("bold yellow" if is_warning else "bold red", 0, len(diagnostic.code))
        message = f"Warning: {diagnostic.message}" if is_warning else diagnostic.message
        if diagnostic.suggestion:
            message += f" {diagnostic.suggestion}"
        indent = " " * (len(diagnostic.code) + 2)
        lines += [
            header,
            line(indent + message),
            *(line(f"{indent}{item.location}  {item.label}") for item in diagnostic.related),
        ]

    counts = _count(ordered)
    problems = " and ".join(
        _plural(count, noun)
        for count, noun in ((counts["errors"], "error"), (counts["warnings"], "warning"))
        if count
    )
    summary = f"{problems} in {_plural(counts['files'], 'file')}." if problems else "No errors."
    lines.append(line(f"{summary} {note}".rstrip()))
    # Soft wrapping leaves long lines whole when the output goes to a file or a pipe.
    console.print(Text("\n").join(lines), soft_wrap=True)


def render_json(diagnostics: Iterable[Diagnostic]) -> str:
    """Return diagnostics as JSON for tools. Every key is always present."""
    ordered = sort_diagnostics(diagnostics)
    document = {
        # Nothing in this release checks a pipeline against Airflow. Say so to tools as well.
        "summary": {**_count(ordered), "airflow_checked": False},
        "diagnostics": [
            {
                "code": diagnostic.code,
                "severity": diagnostic.severity,
                **_location_fields(diagnostic.location),
                "path": diagnostic.path,
                "message": diagnostic.message,
                "suggestion": diagnostic.suggestion,
                "related": [
                    {**_location_fields(related.location), "label": related.label}
                    for related in diagnostic.related
                ],
            }
            for diagnostic in ordered
        ],
    }
    text = json.dumps(document, ensure_ascii=False, indent=2)
    # Half of a surrogate pair is legal in a JSON input file but cannot be written as UTF-8.
    # The replacement, such as \ud800, is a valid JSON escape for the same character.
    return text.encode("utf-8", "backslashreplace").decode("utf-8")


def _location_fields(location: SourceLocation) -> dict[str, str | int | None]:
    return {"file": location.file, "line": location.line, "column": location.column}


def _count(diagnostics: tuple[Diagnostic, ...]) -> dict[str, int]:
    severities = [diagnostic.severity for diagnostic in diagnostics]
    return {
        "errors": severities.count(Severity.ERROR),
        "warnings": severities.count(Severity.WARNING),
        "files": len({diagnostic.location.file for diagnostic in diagnostics}),
    }


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}" if count == 1 else f"{count} {noun}s"


def _printable(text: str, console: Console) -> str:
    """Escape control characters, which can recolour a terminal, and what cannot be encoded."""
    text = _CONTROL_CHARACTER.sub(lambda match: match[0].encode("unicode_escape").decode(), text)
    return text.encode(console.encoding, "backslashreplace").decode(console.encoding)
