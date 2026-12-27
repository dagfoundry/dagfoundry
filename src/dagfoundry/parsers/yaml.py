"""Read a YAML file into plain values and keep the location of every key and value."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

from ruamel.yaml import YAML
from ruamel.yaml.constructor import ConstructorError
from ruamel.yaml.error import MarkedYAMLError
from ruamel.yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode
from ruamel.yaml.reader import ReaderError

from dagfoundry.core.diagnostics import (
    Diagnostic,
    DiagnosticCollector,
    LogicalPath,
    RelatedLocation,
    SourceLocation,
)

_STANDARD_TAG = "tag:yaml.org,2002:"
_STRING_TAG = f"{_STANDARD_TAG}str"
_MAPPING_TAG = f"{_STANDARD_TAG}map"
_SEQUENCE_TAG = f"{_STANDARD_TAG}seq"
_MERGE_TAG = f"{_STANDARD_TAG}merge"
# What to call each supported type of plain value in a message.
_SCALAR_TAGS = {
    _STRING_TAG: "string",
    f"{_STANDARD_TAG}int": "integer",
    f"{_STANDARD_TAG}float": "number",
    f"{_STANDARD_TAG}bool": "boolean",
    f"{_STANDARD_TAG}null": "null",
    f"{_STANDARD_TAG}timestamp": "date",
}

# Every use of an alias counts, so a small file with nested aliases can grow without limit.
MAX_VALUES = 100_000


@dataclass(frozen=True)
class ParsedFile:
    """The values in one file, and where each of them is.

    `data` holds only dictionaries with string keys, lists, strings, numbers, booleans, None,
    dates and datetimes. It is None for an empty file.

    Both location tables are keyed by logical path, such as ("tasks", "load", "needs", 0). Only a
    mapping key has a key location. An indented list or mapping starts at its first item. A value
    that comes from an alias or a merge is located where it is written, and an empty value at its
    key.
    """

    file: str
    data: object
    key_locations: Mapping[LogicalPath, SourceLocation]
    value_locations: Mapping[LogicalPath, SourceLocation]

    def locate(self, path: LogicalPath) -> SourceLocation:
        """Find a field by its key, and a list item by its value.

        For a field that is missing, find the closest mapping or list around it.
        """
        while path:
            for locations in (self.key_locations, self.value_locations):
                if path in locations:
                    return locations[path]
            path = path[:-1]
        return self.value_locations.get((), SourceLocation(self.file))

    def locate_value(self, path: LogicalPath) -> SourceLocation:
        """Find a value, or its key if the value is a list or mapping on the lines below it."""
        field = self.locate(path)
        value = self.value_locations.get(path, field)
        return value if value.line == field.line else field


def parse_yaml(path: Path, collector: DiagnosticCollector) -> ParsedFile | None:
    """Parse one file. Report any problem to the collector and return None."""
    # The same path on every system, so that reports from Windows and Linux agree.
    file = path.as_posix()
    whole_file = SourceLocation(file)
    try:
        text = path.read_bytes().decode("utf-8-sig")
    except OSError as error:
        message = f"Cannot read the file: {error.strerror}."
        collector.add(Diagnostic(code="DF001", location=whole_file, message=message))
        return None
    except UnicodeDecodeError:
        collector.add(
            Diagnostic(
                code="DF001",
                location=whole_file,
                message="The file is not UTF-8 text.",
                suggestion="Save it with UTF-8 encoding.",
            )
        )
        return None

    # The pure Python parser is the same everywhere. The C one is an optional extra.
    yaml = YAML(typ="safe", pure=True)
    # YAML allows an anchor name to be used again, so this needs no warning on stderr.
    yaml.composer.warn_double_anchors = False
    builder = _Builder(file, yaml, collector)
    try:
        root = yaml.compose(text)
        data = None if root is None else builder.build(root, (), _location(file, root))
    except MarkedYAMLError as error:
        collector.add(_syntax_problem(file, error))
        return None
    except ReaderError as error:
        collector.add(_character_problem(file, text, error.position))
        return None
    except _TooManyValues:
        message = f"The file has more than {MAX_VALUES:,} values, counting every use of an alias."
        collector.add(Diagnostic(code="DF003", location=whole_file, message=message))
        return None
    except RecursionError:
        message = "Lists and mappings are nested too deeply."
        collector.add(Diagnostic(code="DF003", location=whole_file, message=message))
        return None
    if builder.reported:
        return None
    return ParsedFile(file, data, builder.key_locations, builder.value_locations)


class _TooManyValues(Exception):
    """The file grows past MAX_VALUES."""


class _Builder:
    """Turns the nodes of one file into plain values, and fills the location tables."""

    def __init__(self, file: str, yaml: YAML, collector: DiagnosticCollector) -> None:
        self.key_locations: dict[LogicalPath, SourceLocation] = {}
        self.value_locations: dict[LogicalPath, SourceLocation] = {}
        self.reported: set[tuple[SourceLocation, str]] = set()
        self._file = file
        self._yaml = yaml
        self._collector = collector

    def build(
        self,
        node: Node,
        path: LogicalPath,
        location: SourceLocation,
        parents: tuple[Node, ...] = (),
    ) -> object:
        """Return the value of a node. Where that fails, report it and return None."""
        if len(self.value_locations) == MAX_VALUES:
            raise _TooManyValues
        self.value_locations[path] = location
        if node in parents:
            self._report_loop(node, path)
        elif isinstance(node, MappingNode) and node.tag == _MAPPING_TAG:
            return self._mapping(node, path, (*parents, node))
        elif isinstance(node, SequenceNode) and node.tag == _SEQUENCE_TAG:
            return [
                self.build(item, (*path, index), _location(self._file, item), (*parents, node))
                for index, item in enumerate(node.value)
            ]
        elif isinstance(node, ScalarNode) and node.tag in _SCALAR_TAGS:
            return self._scalar(node, path)
        else:
            tag = str(node.tag).replace(_STANDARD_TAG, "!!")
            self._report("DF003", node, path, f'Tag "{tag}" is not supported.', "Remove the tag.")
        return None

    def _mapping(
        self, node: MappingNode, path: LogicalPath, parents: tuple[Node, ...]
    ) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in self._fields(node, path, parents):
            if not (isinstance(key, ScalarNode) and key.tag == _STRING_TAG):
                self._report_key(key, path)
            # A mapping's own fields come first, so they win over the ones it merges in.
            elif key.value not in result:
                field = (*path, key.value)
                key_location = _location(self._file, key)
                # The parser places an empty value after any blank lines, by the next field.
                is_empty = value.start_mark.index == value.end_mark.index
                location = key_location if is_empty else _location(self._file, value)
                self.key_locations[field] = key_location
                result[key.value] = self.build(value, field, location, parents)
        return result

    def _fields(
        self, node: MappingNode, path: LogicalPath, parents: tuple[Node, ...]
    ) -> Iterator[tuple[Node, Node]]:
        """Yield the fields of a mapping, then those of each mapping it merges in with `<<`."""
        self._report_repeated_keys(node, path)
        sources: list[Node] = []
        for key, value in node.value:
            if key.tag != _MERGE_TAG:
                yield key, value
            elif isinstance(value, SequenceNode):
                sources += value.value
            else:
                sources.append(value)
        for source in sources:
            if source in parents:
                self._report_loop(source, path)
            elif isinstance(source, MappingNode):
                yield from self._fields(source, path, (*parents, source))
            else:
                self._report("DF003", source, path, 'Only a mapping can be merged with "<<".')

    def _scalar(self, node: ScalarNode, path: LogicalPath) -> object:
        try:
            value: object = self._yaml.constructor.construct_object(node)
        # Which one it is depends on the type of the value.
        except (ValueError, LookupError, ConstructorError):
            self._report(
                "DF002",
                node,
                path,
                f'"{node.value}" is not a valid {_SCALAR_TAGS[str(node.tag)]}.',
                "Correct it, or put quotes around it if it is text.",
            )
            return None
        return value

    def _report_repeated_keys(self, node: MappingNode, path: LogicalPath) -> None:
        """Report each key that one mapping defines more than once."""
        # The tag keeps a merge apart from a field that is really called "<<".
        definitions: dict[tuple[str, str], list[Node]] = {}
        for key, _ in node.value:
            if isinstance(key, ScalarNode) and key.tag in (_STRING_TAG, _MERGE_TAG):
                definitions.setdefault((key.tag, key.value), []).append(key)
        for (_, name), (first, *repeats) in definitions.items():
            if repeats:
                self._report(
                    "DF004",
                    repeats[0],
                    (*path, name),
                    f'Key "{name}" is repeated.',
                    "Keep only one definition.",
                    related=(
                        RelatedLocation(_location(self._file, first), "first definition"),
                        *(
                            RelatedLocation(_location(self._file, key), "another definition")
                            for key in repeats[1:]
                        ),
                    ),
                )

    def _report_key(self, key: Node, path: LogicalPath) -> None:
        if isinstance(key, ScalarNode):
            message = f'Key "{key.value}" is not a string.'
            self._report("DF003", key, path, message, "Put quotes around it.")
        else:
            self._report("DF003", key, path, "A list or a mapping cannot be a key.")

    def _report_loop(self, node: Node, path: LogicalPath) -> None:
        message = f'The value with anchor "{node.anchor}" contains itself.'
        self._report("DF003", node, path, message)

    def _report(
        self,
        code: str,
        node: Node,
        path: LogicalPath,
        message: str,
        suggestion: str | None = None,
        related: tuple[RelatedLocation, ...] = (),
    ) -> None:
        location = _location(self._file, node)
        # An alias reaches the same text again under another path.
        if (location, message) not in self.reported:
            self.reported.add((location, message))
            self._collector.add(
                Diagnostic(
                    code=code,
                    location=location,
                    path=path,
                    message=message,
                    suggestion=suggestion,
                    related=related,
                )
            )


def _location(file: str, node: Node) -> SourceLocation:
    return SourceLocation(file, node.start_mark.line + 1, node.start_mark.column + 1)


def _syntax_problem(file: str, error: MarkedYAMLError) -> Diagnostic:
    problem = str(error.problem)
    mark = error.problem_mark
    context = error.context_mark
    if problem == "but found another document":
        # Half a sentence. The other half is the context, which only points at the first line.
        problem = "the file has more than one document"
        context = None
    return Diagnostic(
        code="DF002",
        location=SourceLocation(file, mark.line + 1, mark.column + 1),
        message=f"Invalid YAML: {problem}.",
        related=(
            RelatedLocation(
                SourceLocation(file, context.line + 1, context.column + 1), str(error.context)
            ),
        )
        if context is not None
        else (),
    )


def _character_problem(file: str, text: str, position: int) -> Diagnostic:
    line = text.count("\n", 0, position) + 1
    column = position - text.rfind("\n", 0, position)
    return Diagnostic(
        code="DF002",
        location=SourceLocation(file, line, column),
        message=f"Invalid YAML: character U+{ord(text[position]):04X} is not allowed.",
    )
