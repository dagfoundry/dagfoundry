"""Check the shape of a pipeline file against the schema that its version selects."""

import re
import zoneinfo
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from functools import cache
from typing import Annotated, Any, TypeVar

from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, Field, ValidationError
from pydantic_core import ErrorDetails, PydanticCustomError

from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector, LogicalPath
from dagfoundry.core.wording import closest, did_you_mean, type_name, with_article
from dagfoundry.parsers.yaml import ParsedFile
from dagfoundry.validation.schedule import schedule_problem, timetable_schedule_problem

SCHEMA_VERSION = 1

_DATE = re.compile(r"\d{4}-\d{2}-\d{2}", re.ASCII)

# What each Pydantic type error expected to find.
_EXPECTED_TYPES = {
    "string_type": "string",
    "int_type": "integer",
    "bool_type": "boolean",
    "list_type": "list",
    "dict_type": "mapping",
    "model_type": "mapping",
    "date_type": "date",
}


def invalid_value(message: str, suggestion: str | None = None) -> PydanticCustomError:
    """Build the error that a validator raises to give its own message."""
    # The message is an argument and not the template, so braces in it are safe.
    return PydanticCustomError(
        "invalid_value", "{message}", {"message": message, "suggestion": suggestion}
    )


def _identifier(kind: str, pattern: str, characters: str) -> AfterValidator:
    allowed = re.compile(pattern, re.ASCII)

    def check(value: str) -> str:
        if not allowed.fullmatch(value):
            raise invalid_value(
                f'"{value}" is not a valid {kind}.',
                f"Use up to 250 letters, digits, {characters}.",
            )
        return value

    return AfterValidator(check)


def _not_null(expected: str) -> BeforeValidator:
    """Refuse null for an optional field, whose default is None."""

    def check(value: object) -> object:
        if value is None:
            raise PydanticCustomError(f"{expected}_type", "null")
        return value

    return BeforeValidator(check)


def _check_schedule(value: object) -> object:
    if value is None:
        return None
    if isinstance(value, str):
        if problem := schedule_problem(value):
            raise invalid_value(*problem)
        return value
    if isinstance(value, dict):
        if problem := timetable_schedule_problem(value):
            raise invalid_value(*problem)
        params = dict(value.get("with", {}))
        for list_key in ("extra_holidays", "extra_working_days"):
            if list_key in params:
                params[list_key] = [
                    item.isoformat() if isinstance(item, date) else item
                    for item in params[list_key]
                ]
        return ScheduleSettings(uses=value["uses"], parameters=params)
    raise PydanticCustomError("string_type", "Expected a string")


def _read_date(value: object) -> object:
    """Accept a quoted date too. Strict models refuse a string for a date."""
    if not isinstance(value, str):
        return value
    try:
        if _DATE.fullmatch(value):
            return date.fromisoformat(value)
    except ValueError:
        pass
    raise invalid_value(f'"{value}" is not a date.', 'Write it like "2026-01-31".')


@cache
def _time_zones() -> frozenset[str]:
    return frozenset(zoneinfo.available_timezones())


def _check_time_zone(value: str) -> str:
    # Looking the name up as a file would ignore case on Windows and not on Linux.
    if value not in _time_zones():
        raise invalid_value(
            f'Unknown time zone "{value}".',
            did_you_mean(closest(value, _time_zones())) or 'Use a name such as "Europe/Paris".',
        )
    return value


def _check_tag(value: str) -> str:
    if len(value) > 100:
        raise invalid_value("The tag is longer than 100 characters.", "Shorten it.")
    return value


class StrictFields(BaseModel):
    """A mapping with known fields only, and no conversion between types."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class ScheduleSettings(StrictFields):
    """A structured schedule referencing a registered timetable."""

    uses: str
    parameters: dict[str, Any] = {}


class PipelineSettings(StrictFields):
    """The fields under `pipeline`."""

    name: Annotated[str, _identifier("DAG ID", r"[\w.-]{1,250}", '"_", "-" and "."')]
    schedule: Annotated[str | ScheduleSettings | None, BeforeValidator(_check_schedule)]
    start_date: Annotated[date, BeforeValidator(_read_date)]
    timezone: Annotated[str, AfterValidator(_check_time_zone)] = "UTC"
    catchup: bool = False
    owner: Annotated[str | None, _not_null("string")] = None
    tags: list[Annotated[str, AfterValidator(_check_tag)]] = []


class TaskSettings(StrictFields):
    """The fields of one task. Operations and their parameters are checked later."""

    uses: str
    parameters: dict[str, Any] = Field(default={}, alias="with")
    needs: list[str] = []
    retries: Annotated[Annotated[int, Field(ge=0)] | None, _not_null("int")] = None
    bindings: dict[str, str] = {}


class PipelineFile(StrictFields):
    """A whole version 1 pipeline file."""

    version: int
    pipeline: PipelineSettings
    tasks: Annotated[
        dict[
            Annotated[str, _identifier("task ID", r"[\w-]{1,250}", '"_" and "-"')],
            TaskSettings,
        ],
        Field(min_length=1),
    ]


class ProjectFile(StrictFields):
    """A whole version 1 project file. The import paths are checked when they are registered."""

    version: int
    callables: dict[str, str] = {}
    # None allows every operator class, and an empty mapping allows none.
    operators: Annotated[dict[str, str] | None, _not_null("dict")] = None
    catalogs: list[str] = []
    container_runtime: Annotated[dict[str, Any] | None, _not_null("dict")] = None


@dataclass(frozen=True)
class UsableTask:
    """What later checks can rely on in a task. A field that has a problem is None."""

    uses: str | None
    parameters: dict[str, object] | None
    needs: list[str] | None
    bindings: dict[str, str] | None = None


@dataclass(frozen=True)
class CheckedFile:
    """One file after the check of its shape.

    `content` is None if there was any problem. The other fields hold the parts that have none, so
    that one mistake does not hide what is wrong elsewhere in the file. `tasks` has every task ID.
    """

    source: ParsedFile
    content: PipelineFile | None
    dag_id: str | None
    tasks: Mapping[str, UsableTask]


def check_pipeline_file(source: ParsedFile, collector: DiagnosticCollector) -> CheckedFile | None:
    """Check one file. Return None if there is nothing in it that later checks could use."""
    if not _has_known_version(source, collector) or not isinstance(source.data, dict):
        return None
    content, problems = _check_shape(PipelineFile, _pipeline_model_at, source, collector)

    def usable(path: LogicalPath, default: Any = None) -> Any:
        """Return the value at a path, unless a problem concerns it or something around it."""
        for problem in problems:
            shared = min(len(problem), len(path))
            if problem[:shared] == path[:shared]:
                return None
        value: Any = source.data
        for segment in path:
            if segment not in value:
                return default
            value = value[segment]
        return value

    tasks = source.data.get("tasks")
    return CheckedFile(
        source,
        content,
        dag_id=usable(("pipeline", "name")),
        tasks={
            task_id: UsableTask(
                uses=usable(("tasks", task_id, "uses")),
                parameters=usable(("tasks", task_id, "with"), {}),
                needs=usable(("tasks", task_id, "needs"), []),
                bindings=usable(("tasks", task_id, "bindings")),
            )
            for task_id in (tasks if isinstance(tasks, dict) else {})
        },
    )


def check_project_file(source: ParsedFile, collector: DiagnosticCollector) -> ProjectFile | None:
    """Check a project file. Return None if there is any problem."""
    if not _has_known_version(source, collector):
        return None
    return _check_shape(ProjectFile, lambda path: ProjectFile, source, collector)[0]


def _has_known_version(source: ParsedFile, collector: DiagnosticCollector) -> bool:
    """Say whether version 1 can describe the file. A missing version is reported with the rest."""
    if not isinstance(source.data, dict):
        _report_not_a_mapping(source, collector)
        return False
    version = source.data.get("version")
    if type(version) is not int or version == SCHEMA_VERSION:
        return True
    collector.add(
        Diagnostic(
            code="DF009",
            location=source.locate_value(("version",)),
            path=("version",),
            message=f"Schema version {version} is not supported.",
            suggestion=f"Use version {SCHEMA_VERSION}.",
        )
    )
    return False


def _pipeline_model_at(path: LogicalPath) -> type[BaseModel]:
    if not path:
        return PipelineFile
    return PipelineSettings if path == ("pipeline",) else TaskSettings


Model = TypeVar("Model", bound=BaseModel)


def _check_shape(
    model: type[Model],
    model_at: Callable[[LogicalPath], type[BaseModel]],
    source: ParsedFile,
    collector: DiagnosticCollector,
) -> tuple[Model | None, list[LogicalPath]]:
    """Check a file against a model. Return the content if it is valid, and where it is not.

    `model_at` gives the model of the mapping at a path, to suggest a name for an unknown field.
    """
    try:
        return model.model_validate(source.data), []
    except ValidationError as error:
        errors = error.errors(include_url=False)

    # A misspelled required field is one mistake, although it is both unknown and missing.
    misspelled: dict[LogicalPath, str | None] = {}
    for item in errors:
        if item["type"] == "extra_forbidden":
            *parent, name = item["loc"]
            option = closest(str(name), field_names(model_at(tuple(parent))))
            misspelled[item["loc"]] = option
    explained = {(*path[:-1], option) for path, option in misspelled.items() if option}

    for item in errors:
        path = item["loc"]
        if item["type"] == "extra_forbidden":
            message = f'Unknown field "{path[-1]}".'
            suggestion = did_you_mean(misspelled[path])
            code, location = "DF006", source.locate(path)
        elif item["type"] == "missing":
            if path in explained:
                continue
            message, suggestion = f'Missing field "{path[-1]}".', None
            code, location = "DF007", source.locate(path)
        else:
            message, suggestion = _describe(item)
            # Pydantic ends the path of a problem with a key like this.
            if path[-1] == "[key]":
                path = path[:-1]
                code, location = "DF008", source.locate(path)
            else:
                code, location = "DF008", source.locate_value(path)
        collector.add(
            Diagnostic(
                code=code, location=location, path=path, message=message, suggestion=suggestion
            )
        )
    return None, [item["loc"] for item in errors]


def field_names(model: type[BaseModel]) -> list[str]:
    """List the fields of a model by the names a file uses."""
    return [field.alias or name for name, field in model.model_fields.items()]


def _report_not_a_mapping(source: ParsedFile, collector: DiagnosticCollector) -> None:
    if source.data is None:
        message = "The file is empty."
    else:
        message = f"Expected a mapping, found {with_article(type_name(source.data))}."
    collector.add(Diagnostic(code="DF008", location=source.locate(()), message=message))


def _describe(error: ErrorDetails) -> tuple[str, str | None]:
    """Return the message and suggestion for a value that is not allowed."""
    value = error["input"]
    if error["type"] == "invalid_value":
        return error["ctx"]["message"], error["ctx"]["suggestion"]
    if error["type"] == "greater_than_equal":
        return f"Expected {error['ctx']['ge']} or more, found {value}.", None
    if error["type"] == "too_short":
        return "A pipeline needs at least one task.", None
    expected = _EXPECTED_TYPES[error["type"]]
    message = f"Expected {with_article(expected)}, found {with_article(type_name(value))}."
    return message, _type_suggestion(expected, value)


def _type_suggestion(expected: str, value: object) -> str | None:
    if value is None:
        return "Give it a value, or remove the field if it is optional."
    if expected == "boolean":
        return "Write true or false, without quotes."
    if expected == "string" and isinstance(value, int | float | date):
        return "Put quotes around it."
    if expected == "integer" and isinstance(value, str) and value.isdecimal():
        return "Remove the quotes."
    if expected == "list" and isinstance(value, str):
        return f"Write [{value}]."
    return None
