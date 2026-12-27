"""Checks on parsed values, on the location of every field and on files that cannot be parsed."""

import warnings
from datetime import date, datetime
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector, LogicalPath
from dagfoundry.parsers import yaml as yaml_parser
from dagfoundry.parsers.yaml import ParsedFile, parse_yaml

EXAMPLES = Path(__file__).parents[2] / "examples"


def parse(folder: Path, content: str | bytes) -> tuple[ParsedFile | None, tuple[Diagnostic, ...]]:
    """Write a file and parse it. Bytes keep their line endings and encoding."""
    file = folder / "pipeline.yaml"
    file.write_bytes(content if isinstance(content, bytes) else content.encode())
    collector = DiagnosticCollector()
    return parse_yaml(file, collector), collector.diagnostics


def parse_valid(folder: Path, content: str | bytes) -> ParsedFile:
    parsed, diagnostics = parse(folder, content)
    assert diagnostics == ()
    assert parsed is not None
    return parsed


def problems(folder: Path, content: str | bytes) -> list[tuple[str, int | None, int | None, str]]:
    """Parse a bad file and return the code, line, column and message of each problem."""
    parsed, diagnostics = parse(folder, content)
    assert parsed is None
    return [(d.code, d.location.line, d.location.column, d.message) for d in diagnostics]


def positions(parsed: ParsedFile, path: LogicalPath) -> tuple[tuple[int | None, int | None], ...]:
    """Return the line and column of a field's key, then of its value."""
    found = parsed.key_locations[path], parsed.value_locations[path]
    return tuple((location.line, location.column) for location in found)


def test_the_customer_example_has_the_location_of_every_field() -> None:
    file = EXAMPLES / "customer.yaml"
    collector = DiagnosticCollector()
    parsed = parse_yaml(file, collector)
    assert parsed is not None and collector.diagnostics == ()
    assert parsed.file == file.as_posix()
    assert {location.file for location in parsed.value_locations.values()} == {parsed.file}

    assert positions(parsed, ("version",)) == ((2, 1), (2, 10))
    assert positions(parsed, ("pipeline", "schedule")) == ((7, 3), (7, 13))
    assert positions(parsed, ("tasks", "transform", "uses")) == ((21, 5), (21, 11))
    needs = parsed.value_locations["tasks", "transform", "needs", 0]
    assert (needs.line, needs.column) == (24, 13)

    # Every location points at the text of its key or value.
    lines = file.read_text(encoding="utf-8").splitlines()
    for path, location in parsed.key_locations.items():
        assert location.line and location.column
        assert lines[location.line - 1][location.column - 1 :].startswith(f"{path[-1]}:")
    assert set(paths_in(parsed.data)) == set(parsed.value_locations)


def paths_in(value: object, path: LogicalPath = ()) -> list[LogicalPath]:
    """List the path of a value and of everything inside it."""
    paths = [path]
    if isinstance(value, dict):
        for key, item in value.items():
            paths += paths_in(item, (*path, key))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            paths += paths_in(item, (*path, index))
    return paths


def test_values_are_plain_python_values(tmp_path: Path) -> None:
    content = """
        text: "42"
        block: |
          two
          lines
        integer: 42
        zero_first: 017
        number: 1.5
        flag: &flag true
        same_flag: *flag
        word: yes
        nothing: null
        day: 2026-01-01
        moment: 2026-01-01 02:00:00
        list: [a, {b: 1}]
    """
    data = parse_valid(tmp_path, content).data
    assert data == {
        "text": "42",
        "block": "two\nlines\n",
        "integer": 42,
        "zero_first": 17,
        "number": 1.5,
        "flag": True,
        "same_flag": True,
        "word": "yes",
        "nothing": None,
        "day": date(2026, 1, 1),
        "moment": datetime(2026, 1, 1, 2),
        "list": ["a", {"b": 1}],
    }
    # Equal is not enough: the library has its own list, mapping, number and boolean types.
    assert isinstance(data, dict)
    assert type(data) is dict
    assert [type(value) for value in data.values()] == [
        str, str, int, int, float, bool, bool, str, type(None), date, datetime, list,
    ]  # fmt: skip
    assert type(data["list"][1]) is dict


@pytest.mark.parametrize("content", ["", "\n\n", "# Only a comment.\n"])
def test_an_empty_file_has_no_data(tmp_path: Path, content: str) -> None:
    parsed = parse_valid(tmp_path, content)
    assert parsed.data is None
    assert parsed.value_locations == {}


def test_a_file_can_hold_a_single_value(tmp_path: Path) -> None:
    parsed = parse_valid(tmp_path, "\n  text\n")
    assert parsed.data == "text"
    assert (parsed.value_locations[()].line, parsed.value_locations[()].column) == (2, 3)


@pytest.mark.parametrize("content", ["a: 1\r\n\r\nb: 2\r\n", b"\xef\xbb\xbfa: 1\n\nb: 2\n"])
def test_windows_files_have_the_same_locations(tmp_path: Path, content: str | bytes) -> None:
    parsed = parse_valid(tmp_path, content)
    assert parsed.data == {"a": 1, "b": 2}
    assert positions(parsed, ("a",)) == ((1, 1), (1, 4))
    assert positions(parsed, ("b",)) == ((3, 1), (3, 4))


def test_columns_count_characters_and_not_bytes(tmp_path: Path) -> None:
    parsed = parse_valid(tmp_path, "{données: 1, b: 2}")
    assert positions(parsed, ("b",)) == ((1, 14), (1, 17))


@pytest.mark.parametrize("empty", ["", "   # A note.\n\n"])
def test_an_empty_value_is_located_at_its_key(tmp_path: Path, empty: str) -> None:
    parsed = parse_valid(tmp_path, f"a: 1\nowner:{empty}\ntags: []\n")
    assert parsed.data == {"a": 1, "owner": None, "tags": []}
    assert positions(parsed, ("owner",)) == ((2, 1), (2, 1))


def test_an_indented_mapping_starts_at_its_first_key(tmp_path: Path) -> None:
    parsed = parse_valid(tmp_path, "tasks:\n  load:\n    needs:\n      - a\n      -\n")
    assert positions(parsed, ("tasks", "load")) == ((2, 3), (3, 5))
    assert positions(parsed, ("tasks", "load", "needs")) == ((3, 5), (4, 7))
    # An empty list item has no key, so it is located by its dash.
    assert parsed.value_locations["tasks", "load", "needs", 1].line == 5


def test_an_alias_is_located_where_its_value_is_written(tmp_path: Path) -> None:
    parsed = parse_valid(tmp_path, "a: &shared\n  x: 1\nb: *shared\n")
    assert parsed.data == {"a": {"x": 1}, "b": {"x": 1}}
    assert positions(parsed, ("b",)) == ((3, 1), (1, 4))
    assert positions(parsed, ("b", "x")) == ((2, 3), (2, 6))


def test_an_anchor_name_can_be_used_again(tmp_path: Path) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        parsed = parse_valid(tmp_path, "a: &x 1\nb: &x 2\nc: *x\n")
    assert parsed.data == {"a": 1, "b": 2, "c": 2}


def test_merged_fields_give_way_to_a_mappings_own(tmp_path: Path) -> None:
    content = (
        "first: &first {p: 1, q: 1}\n"
        "second: &second {q: 2, r: 2}\n"
        "both:\n"
        "  <<: [*first, *second]\n"
        "  p: 3\n"
        "nested: &nested\n"
        "  <<: *second\n"
        "  s: 4\n"
        "last: {<<: *nested}\n"
        '"<<": 5\n'
    )
    parsed = parse_valid(tmp_path, content)
    assert isinstance(parsed.data, dict)
    assert parsed.data["both"] == {"p": 3, "q": 1, "r": 2}
    assert parsed.data["last"] == {"q": 2, "r": 2, "s": 4}
    assert parsed.data["<<"] == 5
    assert positions(parsed, ("both", "p")) == ((5, 3), (5, 6))
    assert positions(parsed, ("both", "r")) == ((2, 24), (2, 27))


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (
            "pipeline:\n  schedule: @daily\n",
            (2, 13, "found character '@' that cannot start any token"),
        ),
        ("a:\n\tb: 1\n", (2, 1, r"found character '\t' that cannot start any token")),
        ("a: b: c\n", (1, 5, "mapping values are not allowed here")),
        ("a: *nope\n", (1, 4, "found undefined alias 'nope'")),
        ("a: 1\n---\nb: 2\n", (2, 1, "the file has more than one document")),
        ("a: 1\r\nb: \x07\r\n", (2, 4, "character U+0007 is not allowed")),
        # The byte order mark that some Windows editors add is not a column.
        ("\ufeffa: \x07\n", (1, 4, "character U+0007 is not allowed")),
    ],
)
def test_invalid_yaml_is_reported_at_its_place(
    tmp_path: Path, content: str, expected: tuple[int, int, str]
) -> None:
    line, column, problem = expected
    assert problems(tmp_path, content) == [("DF002", line, column, f"Invalid YAML: {problem}.")]


def test_an_unclosed_bracket_shows_where_it_was_opened(tmp_path: Path) -> None:
    _, (diagnostic,) = parse(tmp_path, "a: 1\nneeds: [b, c\nd: 1\n")
    assert diagnostic.location.line == 3
    (opened,) = diagnostic.related
    assert (opened.location.line, opened.location.column) == (2, 8)
    assert opened.label == "while parsing a flow sequence"


def test_every_unsupported_value_in_a_file_is_reported(tmp_path: Path) -> None:
    content = (
        "day: 2026-02-30\n"
        "count: !!int many\n"
        "none: !!int\n"
        "maybe: !!bool perhaps\n"
        "secret: !vault abc\n"
        "blob: !!binary aGk=\n"
        "2026: a\n"
        "true: b\n"
        "? [x, y]\n"
        ": c\n"
        "merged: {<<: 1}\n"
    )
    assert problems(tmp_path, content) == [
        ("DF002", 1, 6, '"2026-02-30" is not a valid date.'),
        ("DF002", 2, 8, '"many" is not a valid integer.'),
        ("DF002", 3, 7, '"" is not a valid integer.'),
        ("DF002", 4, 8, '"perhaps" is not a valid boolean.'),
        ("DF003", 5, 9, 'Tag "!vault" is not supported.'),
        ("DF003", 6, 7, 'Tag "!!binary" is not supported.'),
        ("DF003", 7, 1, 'Key "2026" is not a string.'),
        ("DF003", 8, 1, 'Key "true" is not a string.'),
        ("DF003", 9, 3, "A list or a mapping cannot be a key."),
        ("DF003", 11, 14, 'Only a mapping can be merged with "<<".'),
    ]


def test_a_repeated_key_is_one_problem_that_shows_both_definitions(tmp_path: Path) -> None:
    content = (
        "version: 1\n"
        "tasks:\n"
        "  extract:\n"
        "    uses: empty.run@1\n"
        "  load:\n"
        "    uses: empty.run@1\n"
        '  "extract":\n'
        "    uses: shell.run@1\n"
    )
    parsed, diagnostics = parse(tmp_path, content)
    assert parsed is None
    (diagnostic,) = diagnostics
    assert (diagnostic.code, diagnostic.message) == ("DF004", 'Key "extract" is repeated.')
    assert diagnostic.path == ("tasks", "extract")
    assert (diagnostic.location.line, diagnostic.location.column) == (7, 3)
    (first,) = diagnostic.related
    assert (first.location.line, first.location.column) == (3, 3)
    assert first.label == "first definition"


def test_a_key_defined_three_times_is_still_one_problem(tmp_path: Path) -> None:
    _, (diagnostic,) = parse(tmp_path, "a: 1\na: 1\na: 1\n")
    assert diagnostic.location.line == 2
    assert [(place.location.line, place.label) for place in diagnostic.related] == [
        (1, "first definition"),
        (3, "another definition"),
    ]


def test_every_repeated_key_is_reported_with_other_problems(tmp_path: Path) -> None:
    content = "a: {x: 1, x: 2}\nb: [{y: 1, y: 2}]\nc: !tag 1\nb: 3\n"
    assert problems(tmp_path, content) == [
        ("DF004", 1, 11, 'Key "x" is repeated.'),
        ("DF004", 2, 12, 'Key "y" is repeated.'),
        ("DF003", 3, 4, 'Tag "!tag" is not supported.'),
        ("DF004", 4, 1, 'Key "b" is repeated.'),
    ]


@pytest.mark.parametrize(
    "content",
    [
        "a: {name: 1}\nb: {name: 2}\n",
        "a: &a {name: 1}\nb: {<<: *a, name: 2}\n",
        "a: &a {name: 1}\nb: &b {name: 2}\nc: {<<: [*a, *b]}\n",
        'a: &a {name: 1}\nb: {<<: *a, "<<": 2}\n',
        "name: 1\nName: 2\n",
    ],
)
def test_these_keys_are_not_repeated(tmp_path: Path, content: str) -> None:
    parse_valid(tmp_path, content)


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        # Two merges need one "<<" with a list.
        ("a: &a {x: 1}\nb:\n  <<: *a\n  <<: *a\n", (4, 3, 'Key "<<" is repeated.')),
        ("a: {<<: {x: 1, x: 2}}\n", (1, 16, 'Key "x" is repeated.')),
        # The mapping is used three times but written once.
        ("a: &a {x: 1, x: 2}\nb: *a\nc: {<<: *a}\n", (1, 14, 'Key "x" is repeated.')),
    ],
)
def test_a_repeated_key_in_or_behind_a_merge_is_reported_once(
    tmp_path: Path, content: str, expected: tuple[int, int, str]
) -> None:
    assert problems(tmp_path, content) == [("DF004", *expected)]


def test_a_problem_has_the_path_of_its_field(tmp_path: Path) -> None:
    _, diagnostics = parse(tmp_path, "tasks:\n  load:\n    needs: [a, !x b]\n    1: c\n")
    assert [diagnostic.path for diagnostic in diagnostics] == [
        ("tasks", "load", "needs", 1),
        ("tasks", "load"),
    ]


def test_a_problem_behind_an_alias_is_reported_once(tmp_path: Path) -> None:
    content = "a: &shared {1: x}\nb: *shared\nc: {<<: *shared}\n"
    assert problems(tmp_path, content) == [("DF003", 1, 13, 'Key "1" is not a string.')]


@pytest.mark.parametrize("content", ["a: &loop {b: [*loop]}\n", "a: &loop {<<: *loop, b: 1}\n"])
def test_a_value_that_contains_itself_is_reported(tmp_path: Path, content: str) -> None:
    message = 'The value with anchor "loop" contains itself.'
    assert problems(tmp_path, content) == [("DF003", 1, 4, message)]


def test_aliases_cannot_grow_a_file_without_limit(tmp_path: Path) -> None:
    lines = ["a0: &a0 [x]"]
    lines += [f"a{n}: &a{n} [{', '.join([f'*a{n - 1}'] * 9)}]" for n in range(1, 12)]
    ((code, line, _, message),) = problems(tmp_path, "\n".join(lines))
    assert (code, line) == ("DF003", None)
    assert "more than 100,000 values" in message


def test_the_limit_is_the_highest_allowed_number(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The mapping, the list and its two items.
    monkeypatch.setattr(yaml_parser, "MAX_VALUES", 4)
    parse_valid(tmp_path, "a: [1, 2]")
    assert len(problems(tmp_path, "a: [1, 2, 3]")) == 1


def test_deep_nesting_is_reported(tmp_path: Path) -> None:
    ((code, line, _, message),) = problems(tmp_path, "[" * 2000)
    assert (code, line, message) == ("DF003", None, "Lists and mappings are nested too deeply.")


@pytest.mark.parametrize("content", [b"a: caf\xe9\n", "a: 1\n".encode("utf-16")])
def test_a_file_in_another_encoding_is_reported(tmp_path: Path, content: bytes) -> None:
    assert problems(tmp_path, content) == [("DF001", None, None, "The file is not UTF-8 text.")]


def test_a_file_that_cannot_be_read_is_reported(tmp_path: Path) -> None:
    for path in (tmp_path / "missing.yaml", tmp_path):
        collector = DiagnosticCollector()
        assert parse_yaml(path, collector) is None
        (diagnostic,) = collector.diagnostics
        assert diagnostic.code == "DF001"
        assert diagnostic.location.file == path.as_posix()
        assert diagnostic.message.startswith("Cannot read the file: ")


# Characters that mean something in YAML, so that random text often has some structure.
YAML_TEXT = st.text(st.sampled_from("ab1 \n\t:-,[]{}&*!|>'\"#%@?<=~.é\x00")) | st.text()


# The folder is shared between examples on purpose: each one overwrites the file.
@settings(deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(content=YAML_TEXT)
def test_any_text_gives_a_result_or_a_diagnostic(tmp_path: Path, content: str) -> None:
    parsed, diagnostics = parse(tmp_path, content.encode("utf-8", "surrogatepass"))
    assert (parsed is None) == bool(diagnostics)
    if parsed is not None and parsed.data is not None:
        assert set(paths_in(parsed.data)) == set(parsed.value_locations)
