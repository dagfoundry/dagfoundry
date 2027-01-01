"""Compares the schemas for editors with what the validate command accepts."""

import math
from collections.abc import Iterator, Mapping
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft7Validator, FormatChecker

from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.compiler.editor import (
    FIELD_DESCRIPTIONS,
    PIPELINE_SCHEMA,
    PROJECT_SCHEMA,
    editor_schemas,
    render_schema,
)
from dagfoundry.compiler.project import Project, ProjectFinder
from dagfoundry.core.diagnostics import DiagnosticCollector
from dagfoundry.parsers.yaml import parse_yaml
from dagfoundry.registry.etl import parse_etl_catalog, validate_arguments_against_schema
from dagfoundry.validation.schema import check_project_file, field_names

ROOT = Path(__file__).parents[2]
SCHEMAS = ROOT / "src/dagfoundry/schemas"
PIPELINE = "version: 1\npipeline:\n  name: a\n  schedule: null\n  start_date: 2026-01-01\n"
TASK = PIPELINE + "tasks:\n  t:\n"
FILES = sorted(
    file
    for folder in ("examples", "tests/corpus", "tests/golden", "tests/compiler/risks")
    for file in (ROOT / folder).rglob("*.yaml")
    if file.name != "dagfoundry.yaml"
    and "dagfactory" not in file.parts
    and not compile_pipelines([file]).has_errors
)


def test_the_packaged_schemas_are_up_to_date() -> None:
    """If this fails, run the command in the message."""
    for name, schema in editor_schemas().items():
        assert (SCHEMAS / name).read_text(encoding="utf-8") == render_schema(schema), (
            'Run: python -c "from pathlib import Path; from dagfoundry.compiler.editor import *; '
            "[Path('src/dagfoundry/schemas', name).write_text(render_schema(schema), 'utf-8', "
            "newline='\\n') for name, schema in editor_schemas().items()]\""
        )


def test_the_schemas_are_valid() -> None:
    for schema in (*editor_schemas().values(), *editor_schemas(CONTAINER_PROJECT).values()):
        Draft7Validator.check_schema(schema)
        # A reference to nothing is only found when something uses it.
        for reference in _references(schema):
            assert reference.removeprefix("#/definitions/") in schema["definitions"]


def test_every_field_of_the_models_is_in_the_schemas() -> None:
    schemas = editor_schemas()
    for model in FIELD_DESCRIPTIONS:
        schema = schemas[
            PROJECT_SCHEMA if model.__name__.startswith("Project") else PIPELINE_SCHEMA
        ]
        shape = schema["definitions"].get(model.__name__, schema)
        assert set(shape["properties"]) == set(field_names(model))
        assert shape["additionalProperties"] is False
        assert all(field["description"] for field in shape["properties"].values())


@pytest.mark.parametrize("file", FILES, ids=lambda file: file.relative_to(ROOT).as_posix())
def test_an_editor_marks_nothing_that_validate_accepts(file: Path) -> None:
    data = _read(file)
    assert _problems(editor_schemas()[PIPELINE_SCHEMA], data) == []
    assert _problems(editor_schemas(_project(file))[PIPELINE_SCHEMA], data) == []


# Each is valid.
VALUES = {
    "schedule": ['"0 2 * * 1-5"', '" 0  2 * * MON "', '"@daily"', '"*/5 * * * fri#2"', "null"]
    + ["{uses: exchange.nyse@1}"]
    + ["{uses: exchange.nyse@1, with: {delay_minutes: 5, include_special_closures: true}}"]
    + ["{uses: exchange.nse@1, with: {extra_holidays: [2026-01-01], extra_working_days: []}}"]
    + ["{assets: orders}", "{assets: [orders, 's3://lake/a', {name: b, uri: 'x:b'}]}"]
    + ["{assets: {any: [a, {all: [b, {any: [c, d]}]}]}, or_time: '@daily'}"]
    + ["{assets: {all: [a, [b, c]]}, and_time: {uses: exchange.nyse@1}}"],
    "start_date": ["2026-01-01", '"2026-01-01"'],
    "end_date": ["2027-01-01"],
    "name": ["a.b-c_d", '"1"'],
    "tags": ["[]", "[a, b c]"],
    "dagrun_timeout": ["5m", "1w2d3h4m5s", "PT1H30M", "P1DT1S", "P2W"],
    "max_active_runs": ["1", "2147483647"],
    "params": [
        "{p: {type: string}}",
        "{p: {type: integer, enum: [1, 2], default: 1}}",
        "{p: {type: number, minimum: 0.5, maximum: 2, default: null}}",
        "{p-1: {type: object, default: {a: [1]}, description: x}}",
    ],
}
TASK_VALUES = {
    "retries": ["0", "null"],
    "retry_delay": ["0s", "null"],
    "retry_exponential_backoff": ["0", "1.5", "null"],
    "trigger_rule": ["all_done", "null"],
    "pool": ["a b", "null"],
    "priority_weight": ["-2147483648"],
    "depends_on_past": ["true", "null"],
    "needs": ["[]"],
    "bindings": ["{}"],
    "inlets": ["[]", "[a, 's3://lake/b']"],
    "outlets": ["[{name: a, uri: 's3://lake/a'}]"],
}


@pytest.mark.parametrize(("field", "value"), [(f, v) for f, vs in VALUES.items() for v in vs])
def test_a_valid_pipeline_setting_is_accepted(tmp_path: Path, field: str, value: str) -> None:
    lines = [line for line in PIPELINE.splitlines() if not line.startswith(f"  {field}:")]
    text = "\n".join([*lines, f"  {field}: {value}", "tasks: {t: {uses: empty.run@1}}", ""])
    assert _verdicts(tmp_path, text) == (True, True)


@pytest.mark.parametrize(("field", "value"), [(f, v) for f, vs in TASK_VALUES.items() for v in vs])
def test_a_valid_task_setting_is_accepted(tmp_path: Path, field: str, value: str) -> None:
    assert _verdicts(tmp_path, f"{TASK}    uses: empty.run@1\n    {field}: {value}\n") == (
        True,
        True,
    )


# What an editor should find while someone types.
MISTAKES = [
    PIPELINE.replace("version: 1", "version: 2") + "tasks: {t: {uses: empty.run@1}}\n",
    PIPELINE + "tasks: {}\n",
    PIPELINE + "tasks: {t t: {uses: empty.run@1}}\n",
    PIPELINE + "  scheduel: 1\ntasks: {t: {uses: empty.run@1}}\n",
    PIPELINE + "  owner: null\ntasks: {t: {uses: empty.run@1}}\n",
    PIPELINE.replace("schedule: null", "schedule: {assets: []}")
    + "tasks: {t: {uses: empty.run@1}}\n",
    PIPELINE.replace("schedule: null", "schedule: {assets: a, or_time: '@once'}")
    + "tasks: {t: {uses: empty.run@1}}\n",
    f"{TASK}    uses: empty.run@1\n    outlets: orders\n",
    f"{TASK}    uses: empty.run@1\n    outlets: [{{name: a}}]\n",
    PIPELINE + "  dagrun_timeout: 5 minutes\ntasks: {t: {uses: empty.run@1}}\n",
    PIPELINE.replace("schedule: null", 'schedule: "@dayly"') + "tasks: {t: {uses: empty.run@1}}\n",
    PIPELINE.replace("schedule: null", "schedule: {uses: exchange.nse@1, with: {delay: 1}}")
    + "tasks: {t: {uses: empty.run@1}}\n",
    PIPELINE.replace("2026-01-01", '"2026-13-01"') + "tasks: {t: {uses: empty.run@1}}\n",
    PIPELINE + "  params: {p: {type: text}}\ntasks: {t: {uses: empty.run@1}}\n",
    PIPELINE + "  params: {p: {type: string, minimum: null}}\ntasks: {t: {uses: empty.run@1}}\n",
    TASK + "    with: {}\n",
    TASK + "    uses: empty.run@1\n    retry: 1\n",
    TASK + "    uses: empty.run@1\n    retries: -1\n",
    TASK + "    uses: empty.run@1\n    with: {command: a}\n",
    TASK + "    uses: empty.run@1\n    bindings: {store: a}\n",
    TASK + "    uses: shell.run@1\n",
    TASK + "    uses: shell.run@1\n    with: {comand: a}\n",
    TASK + "    uses: shell.run@1\n    with: {command: 1}\n",
    TASK + "    uses: airflow.operator@1\n    with: {class: a.B, arguments: {retries: 1}}\n",
    TASK + "    uses: file.wait@1\n    with: {path: a, mode: pok}\n",
    TASK + "    uses: http.request@1\n    with: {method: get}\n",
    TASK + "    uses: http.request@1\n    with: {headers: {a: 1}}\n",
    TASK + "    uses: kubernetes.pod@1\n    with: {image: a, command: b}\n",
    TASK + "    uses: kubernetes.pod@1\n    with: {image: a, args: [1]}\n",
    TASK + "    uses: kubernetes.pod@1\n    with: {image: {from: t}}\n",
    TASK + "    tasks: {}\n",
    TASK + "    tasks: {a: {uses: empty.run@1}}\n    retries: 1\n",
    TASK + "    tasks: {a: {uses: empty.run@1, retry: 1}}\n",
    TASK + "    tasks: {a: {tasks: {b: {uses: shell.run@1}}}}\n",
    TASK + "    tasks: {a.b: {uses: empty.run@1}}\n",
    TASK + "    tasks: {a: {uses: empty.run@1}}\n    defaults: {retry: 1}\n",
]


@pytest.mark.parametrize("text", MISTAKES)
def test_an_editor_finds_a_mistake(tmp_path: Path, text: str) -> None:
    assert _verdicts(tmp_path, text) == (False, False)


@pytest.mark.parametrize(
    ("text", "valid"),
    [
        ("version: 1\n", True),
        ("version: 1\ncallables: {a: b:c}\noperators: {}\ncontainer_runtime: {image: a}\n", True),
        ("version: 1\ndefaults: {retries: 1, retry_delay: 5m}\nsensitive_names: ['*_db']\n", True),
        ("version: 1\ndefaults: {retries: null}\n", False),
        ("version: 1\noperators: null\n", False),
        ("version: 1\ncallable: {}\n", False),
        ("callables: {}\n", False),
        ("version: 1\nsensitive_names: ['']\n", False),
    ],
)
def test_the_project_schema_agrees_with_validate(tmp_path: Path, text: str, valid: bool) -> None:
    file = tmp_path / "dagfoundry.yaml"
    file.write_text(text, encoding="utf-8")
    collector = DiagnosticCollector()
    source = parse_yaml(file, collector)
    assert source is not None
    assert (check_project_file(source, collector) is not None) is valid
    assert (_problems(editor_schemas()[PROJECT_SCHEMA], _as_json(source.data)) == []) is valid


def test_a_schema_without_a_project_allows_the_names_of_any_project() -> None:
    schema = editor_schemas()[PIPELINE_SCHEMA]
    assert _problems(schema, _task(uses="database.extract@1", **{"with": {"a": 1}})) == []
    call = _task(uses="python.call@1", **{"with": {"callable": "anything"}})
    assert _problems(schema, call) == []


def test_a_project_limits_the_names(tmp_path: Path) -> None:
    (tmp_path / "dagfoundry.yaml").write_text(
        "version: 1\ncallables: {clean: a:b}\noperators: {copy: a.b.Copy}\n", encoding="utf-8"
    )
    schema = editor_schemas(_project(tmp_path / "a.yaml"))[PIPELINE_SCHEMA]
    for uses, parameters, valid in [
        ("python.call@1", {"callable": "clean"}, True),
        ("python.call@1", {"callable": "clear"}, False),
        ("airflow.operator@1", {"class": "copy"}, True),
        ("airflow.operator@1", {"class": "a.b.Copy"}, True),
        ("airflow.operator@1", {"class": "a.b.Move"}, False),
        ("database.extract@1", {}, False),
    ]:
        assert (_problems(schema, _task(uses=uses, **{"with": parameters})) == []) is valid


CONTAINER_PROJECT = Project(
    None,
    parse_etl_catalog(
        {
            "protocol": 1,
            "operations": {
                "load.table@1": {
                    "outputs": {"type": "object", "properties": {}},
                    "request": {
                        "$defs": {
                            "Records": {"type": "object", "title": "Records"},
                            "Tree/1": {
                                "type": "object",
                                "properties": {
                                    "name": {"type": "string"},
                                    "children": {
                                        "type": "array",
                                        "items": {"$ref": "#/$defs/Tree/1"},
                                    },
                                },
                                "required": ["name"],
                                "additionalProperties": False,
                            },
                        },
                        "properties": {
                            "arguments": {
                                "type": "object",
                                "properties": {
                                    "day": {
                                        "type": "string",
                                        "format": "date",
                                        "pattern": "^2",
                                        "description": "The day to load.",
                                    },
                                    "mode": {"enum": ["append", "replace"]},
                                    "limit": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                                    "tree": {"$ref": "#/$defs/Tree/1"},
                                    "labels": {
                                        "type": "object",
                                        "additionalProperties": {"type": "string"},
                                    },
                                },
                                "required": ["day"],
                                "additionalProperties": False,
                            },
                            "inputs": {
                                "type": "object",
                                "properties": {
                                    "records": {"$ref": "#/$defs/Records"},
                                    "more": {"type": "array", "items": {"$ref": "#/$defs/Records"}},
                                },
                                "required": ["records"],
                            },
                            "bindings": {"type": "object", "properties": {"store": {}}},
                        },
                    },
                }
            },
        }
    ),
)
RECORDS = {"from": "a", "output": "b"}


@pytest.mark.parametrize(
    ("change", "valid"),
    [
        # The run fills in a template, so its text matches neither the pattern nor the format.
        ({"day": "{{ ds }}"}, True),
        ({"mode": "append", "limit": None, "labels": {"a": "b"}, "more": [RECORDS]}, True),
        ({"tree": {"name": "a", "children": [{"name": "b", "children": []}]}}, True),
        ({"tree": {"name": "a", "children": [{"nam": "b"}]}}, False),
        ({"day": 1}, False),
        ({"mode": "merge"}, False),
        ({"limit": "1"}, False),
        ({"labels": {"a": 1}}, False),
        ({"other": 1}, False),
        ({"more": []}, False),
        ({"records": "a"}, False),
        ({"records": {"from": "a"}}, False),
    ],
)
def test_the_parameters_of_a_container_operation(change: Mapping[str, Any], valid: bool) -> None:
    parameters = {"day": "2026-01-01", "records": RECORDS, **change}
    schema = editor_schemas(CONTAINER_PROJECT)[PIPELINE_SCHEMA]
    task = _task(uses="load.table@1", bindings={"store": "main"}, **{"with": parameters})
    assert (_problems(schema, task) == []) is valid
    (operation,) = CONTAINER_PROJECT.operations
    arguments = {key: value for key, value in parameters.items() if key not in ("records", "more")}
    if not change.keys() & {"records", "more"}:
        assert operation.arguments_schema is not None
        found = validate_arguments_against_schema(arguments, operation.arguments_schema)
        assert (found == ()) is valid


def test_a_container_operation_shows_what_it_needs() -> None:
    schema = editor_schemas(CONTAINER_PROJECT)[PIPELINE_SCHEMA]
    assert len(_problems(schema, _task(uses="load.table@1"))) == 1
    assert len(_problems(schema, _task(uses="load.table@1", **{"with": {}}))) == 2
    bindings = _task(
        uses="load.table@1", bindings={"stor": "a"}, **{"with": {"day": "", "records": RECORDS}}
    )
    assert len(_problems(schema, bindings)) == 1
    (operation,) = [
        item["then"]["properties"]["with"]
        for item in schema["definitions"]["TaskSettings"]["allOf"]
        if item["if"]["properties"]["uses"]["const"] == "load.table@1"
    ]
    assert operation["properties"]["day"]["description"] == "The day to load."
    assert 'type "Records"' in operation["properties"]["records"]["description"]


def _verdicts(folder: Path, text: str) -> tuple[bool, bool]:
    """Say whether validate accepts a file, and whether an editor does."""
    file = folder / "a.yaml"
    file.write_text(text, encoding="utf-8")
    schema = editor_schemas(_project(file))[PIPELINE_SCHEMA]
    return not compile_pipelines([file]).has_errors, _problems(schema, _read(file)) == []


def _task(**fields: object) -> dict[str, object]:
    pipeline = {"name": "a", "schedule": None, "start_date": "2026-01-01"}
    return {"version": 1, "pipeline": pipeline, "tasks": {"t": fields}}


def _problems(schema: Mapping[str, Any], data: object) -> list[str]:
    validator = Draft7Validator(schema, format_checker=FormatChecker(["date"]))
    return [f"{error.json_path}: {error.message}" for error in validator.iter_errors(data)]


def _project(file: Path) -> Project:
    collector = DiagnosticCollector()
    project = ProjectFinder(collector).project_of(file)
    assert collector.diagnostics == ()
    return project


def _read(file: Path) -> object:
    source = parse_yaml(file, DiagnosticCollector())
    assert source is not None
    return _as_json(source.data)


def _as_json(value: Any) -> Any:
    """Read a value as an editor does, for which an unquoted date is text."""
    if isinstance(value, dict):
        return {str(key): _as_json(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_as_json(item) for item in value]
    assert not isinstance(value, float) or math.isfinite(value)
    return value.isoformat() if isinstance(value, date) else value


def _references(schema: object) -> Iterator[str]:
    for part in schema.values() if isinstance(schema, dict) else ():
        yield from _references(part)
    for part in schema if isinstance(schema, list) else ():
        yield from _references(part)
    if isinstance(schema, dict) and isinstance(schema.get("$ref"), str):
        yield schema["$ref"]
