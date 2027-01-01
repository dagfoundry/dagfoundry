"""Check the shape of a pipeline file against the schema that its version selects."""

import re
import zoneinfo
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date, timedelta
from functools import cache
from typing import Annotated, Any, TypeAlias, TypeVar

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Discriminator,
    Field,
    GetCoreSchemaHandler,
    GetJsonSchemaHandler,
    Tag,
    ValidationError,
    ValidationInfo,
    WithJsonSchema,
    field_validator,
)
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import (
    CoreSchema,
    ErrorDetails,
    InitErrorDetails,
    PydanticCustomError,
    core_schema,
)

from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector, LogicalPath
from dagfoundry.core.duration import DURATION_PATTERN, MAX_DURATION, parse_duration
from dagfoundry.core.groups import join_id
from dagfoundry.core.models import (
    IS_PAUSED_UPON_CREATION,
    MAX_ACTIVE_RUNS,
    MAX_ACTIVE_TASKS,
    AssetSchedule,
    AssetSpec,
)
from dagfoundry.core.wording import closest, did_you_mean, one_of, type_name, with_article
from dagfoundry.parsers.yaml import ParsedFile
from dagfoundry.registry.operations import json_problems
from dagfoundry.registry.redaction import Redaction
from dagfoundry.validation.assets import AssetProblems, read_assets
from dagfoundry.validation.schedule import (
    PRESETS,
    TIMETABLE_PARAMETERS,
    is_asset_schedule,
    read_asset_schedule,
    schedule_problem,
    timetable_parameters,
    timetable_schedule_problem,
)

SCHEMA_VERSION = 1

_DATE = re.compile(r"\d{4}-\d{2}-\d{2}", re.ASCII)

# Airflow's own list, which tests/integration/test_operators.py compares with this one.
TRIGGER_RULES = (
    "all_success",
    "all_failed",
    "all_done",
    "all_done_min_one_success",
    "all_done_setup_success",
    "all_skipped",
    "one_success",
    "one_failed",
    "one_done",
    "none_failed",
    "none_failed_min_one_success",
    "none_skipped",
    "always",
)
# Airflow stores these numbers in 32 bits and these names in 256 characters.
_MAX_INTEGER = 2**31 - 1
_MAX_NAME = 256
# What it accepts for the ID of a task with the names of its groups, and for the name of a group.
_MAX_ID = 250
_MAX_GROUP_NAME = 200

# The types of a param, by the names that JSON Schema and Airflow use.
PARAM_TYPES: Mapping[str, tuple[type, ...]] = {
    "string": (str,),
    "integer": (int,),
    "number": (int, float),
    "boolean": (bool,),
    "array": (list,),
    "object": (dict,),
}
_NUMERIC_TYPES = ("integer", "number")

# What each Pydantic type error expected to find.
_EXPECTED_TYPES = {
    "string_type": "string",
    "int_type": "integer",
    "float_type": "number",
    "bool_type": "boolean",
    "list_type": "list",
    "dict_type": "mapping",
    "model_type": "mapping",
    "date_type": "date",
    "duration_type": "duration",
}


def invalid_value(
    message: str, suggestion: str | None = None, *, hidden: str | None = None
) -> PydanticCustomError:
    """Build the error that a validator raises to give its own message.

    A message that shows a value of a param needs a second one, for a param that is sensitive.
    """
    # The message is an argument and not the template, so braces in it are safe.
    return PydanticCustomError(
        "invalid_value",
        "{message}",
        {"message": message, "suggestion": suggestion, "hidden": hidden},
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


def _matching(pattern: str) -> WithJsonSchema:
    # In JSON Schema, \w has only the ASCII letters too.
    return WithJsonSchema({"type": "string", "pattern": f"^{pattern}$"})


@dataclass(frozen=True)
class _NotNull:
    """Refuse null for an optional field, whose default is None."""

    expected: str

    def _check(self, value: object) -> object:
        if value is None:
            raise PydanticCustomError(f"{self.expected}_type", "null")
        return value

    def __get_pydantic_core_schema__(
        self, source: Any, handler: GetCoreSchemaHandler
    ) -> CoreSchema:
        return core_schema.no_info_before_validator_function(self._check, handler(source))

    def __get_pydantic_json_schema__(
        self, schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        return _without_null(handler(schema))


class _Instance:
    """Accept only an object of the class, which a check before it made.

    Pydantic cannot describe the fields of a value that can contain itself.
    """

    def __get_pydantic_core_schema__(
        self, source: Any, handler: GetCoreSchemaHandler
    ) -> CoreSchema:
        return core_schema.is_instance_schema(source)


def _without_null(schema: JsonSchemaValue) -> JsonSchemaValue:
    """Remove null from what the JSON Schema of a field accepts."""
    if "anyOf" not in schema:
        return schema
    others = [option for option in schema["anyOf"] if option != {"type": "null"}]
    rest = {key: value for key, value in schema.items() if key != "anyOf"}
    return {**rest, **others[0]} if len(others) == 1 else {**rest, "anyOf": others}


def _check_schedule(value: object) -> object:
    if value is None:
        return None
    if isinstance(value, str):
        if problem := schedule_problem(value):
            raise invalid_value(*problem)
        return value
    if isinstance(value, dict):
        if is_asset_schedule(value):
            problems = AssetProblems()
            schedule = read_asset_schedule(value, problems)
            _raise_at_their_places(problems)
            return schedule
        if problem := timetable_schedule_problem(value):
            raise invalid_value(*problem)
        return ScheduleSettings(uses=value["uses"], parameters=timetable_parameters(value))
    raise PydanticCustomError("string_type", "Expected a string")


def _check_assets(value: object) -> list[AssetSpec]:
    problems = AssetProblems()
    assets = read_assets(value, problems)
    _raise_at_their_places(problems)
    return assets


def _raise_at_their_places(problems: AssetProblems) -> None:
    """Raise all problems as one error. Pydantic puts the path of the field before their own."""
    if problems.found:
        raise ValidationError.from_exception_data(
            "assets",
            [
                InitErrorDetails(type=invalid_value(message, suggestion), loc=path, input=value)
                for path, value, message, suggestion in problems.found
            ],
        )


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


def _read_duration(value: object) -> object:
    how = 'Write it like "5m", "1h30m" or "PT1H".'
    if value is None:
        raise PydanticCustomError("duration_type", "null")
    if not isinstance(value, str):
        # Other tools count seconds here.
        if type(value) is int and value >= 0:
            how = f'Write "{value}s" for seconds.'
        found = with_article(type_name(value))
        raise invalid_value(f"Expected a duration, found {found}.", how)
    try:
        duration = parse_duration(value)
    except OverflowError:
        duration = timedelta.max
    if duration is None:
        raise invalid_value(f'"{value}" is not a duration.', how)
    if duration > MAX_DURATION:
        raise invalid_value(f'"{value}" is too long.', f"Use up to {MAX_DURATION.days}d.")
    return duration


def _check_timeout(value: timedelta) -> timedelta:
    if not value:
        # Airflow reads a timeout of zero as no timeout.
        raise invalid_value("A timeout must be longer than zero.", "Use at least 1s.")
    return value


def _read_multiplier(value: object) -> object:
    if isinstance(value, bool):
        # Older Airflow releases took a boolean here, and true meant 2.
        raise invalid_value(
            "Expected a number, found a boolean.",
            "Write 2 to double the delay after each retry, or 0 to keep it the same.",
        )
    return value


def _check_trigger_rule(value: str) -> str:
    if value not in TRIGGER_RULES:
        quoted = [f'"{rule}"' for rule in TRIGGER_RULES]
        raise invalid_value(
            f'Unknown trigger rule "{value}".',
            did_you_mean(closest(value, TRIGGER_RULES)) or f"Use {one_of(quoted)}.",
        )
    return value


def _check_name(value: str) -> str:
    if not value.strip():
        raise invalid_value("The name is empty.", "Write a name, or remove the field.")
    if len(value) > _MAX_NAME:
        raise invalid_value(f"The name is longer than {_MAX_NAME} characters.", "Shorten it.")
    return value


def _check_end_date(value: date, info: ValidationInfo) -> date:
    start_date = info.data.get("start_date")
    if start_date is not None and value < start_date:
        raise invalid_value(
            f"The end date {value} is before the start date {start_date}.", "Use a later date."
        )
    return value


def _check_active_runs(value: int, info: ValidationInfo) -> int:
    if info.data.get("schedule") == "@continuous" and value != 1:
        raise invalid_value(
            f'The schedule "@continuous" allows one active run, found {value}.',
            "Write 1, or remove the field.",
        )
    return value


def _check_param_type(value: str) -> str:
    if value not in PARAM_TYPES:
        quoted = [f'"{name}"' for name in PARAM_TYPES]
        raise invalid_value(
            f'Unknown param type "{value}".',
            did_you_mean(closest(value, PARAM_TYPES)) or f"Use {one_of(quoted)}.",
        )
    return value


def _check_param_value(value: object, type_: str) -> None:
    """Refuse a value that a param of a type cannot have."""
    is_type = isinstance(value, PARAM_TYPES[type_])
    if not is_type or (isinstance(value, bool) and type_ != "boolean"):
        raise invalid_value(
            f"Expected {with_article(type_)}, found {with_article(type_name(value))}.",
            _type_suggestion(type_, value),
        )
    for problem in json_problems(value):
        where = "".join(f"[{part!r}]" for part in problem.path)
        raise invalid_value(
            f"Expected {with_article(str(problem.expected))}, "
            f"found {with_article(str(problem.found))}{f' at {where}' if where else ''}."
        )


def _check_allowed_values(values: list[Any], info: ValidationInfo) -> list[Any]:
    type_ = info.data.get("type")
    if type_ is None:
        return values
    if type_ not in ("string", *_NUMERIC_TYPES):
        raise invalid_value(
            f'A param of type "{type_}" cannot have a list of allowed values.', "Remove the field."
        )
    if not values:
        raise invalid_value("The list is empty.", "Add a value, or remove the field.")
    for value in values:
        _check_param_value(value, type_)
    return values


def _check_limit(value: object, info: ValidationInfo) -> object:
    if value is None:
        raise PydanticCustomError("float_type", "null")
    type_ = info.data.get("type")
    if type_ is None:
        return value
    if type_ not in _NUMERIC_TYPES:
        raise invalid_value(
            f'A param of type "{type_}" cannot have a {info.field_name}.', "Remove the field."
        )
    _check_param_value(value, type_)
    minimum = info.data.get("minimum")
    if info.field_name == "maximum" and minimum is not None and minimum > value:
        raise invalid_value(
            f"The maximum {value} is below the minimum {minimum}.",
            hidden="The maximum is below the minimum.",
        )
    return value


def _check_default(value: Any, info: ValidationInfo) -> Any:
    type_ = info.data.get("type")
    # A default of null makes the param optional.
    if type_ is None or value is None:
        return value
    _check_param_value(value, type_)
    allowed = info.data.get("enum")
    if allowed is not None and value not in allowed:
        raise invalid_value(
            f'The default {_quoted(value)} is not in "enum".',
            f"Use {one_of(map(_quoted, allowed))}.",
            hidden='The default is not in "enum".',
        )
    minimum, maximum = info.data.get("minimum"), info.data.get("maximum")
    if minimum is not None and value < minimum:
        raise invalid_value(
            f"The default {value} is below the minimum {minimum}.",
            hidden="The default is below the minimum.",
        )
    if maximum is not None and value > maximum:
        raise invalid_value(
            f"The default {value} is above the maximum {maximum}.",
            hidden="The default is above the maximum.",
        )
    return value


def _quoted(value: object) -> str:
    return f'"{value}"' if isinstance(value, str) else str(value)


_DATE_SCHEMA = {"type": "string", "format": "date"}
_TIMETABLE_PARAMETER_SCHEMAS: Mapping[str, JsonSchemaValue] = {
    "delay_minutes": {"type": "integer", "minimum": 0},
    "extra_holidays": {"type": "array", "items": _DATE_SCHEMA},
    "extra_working_days": {"type": "array", "items": _DATE_SCHEMA},
    "include_special_closures": {"type": "boolean"},
}


def _schedule_schema() -> JsonSchemaValue:
    """Describe a schedule to an editor. The numbers in a cron expression are not checked there."""
    timetables = [
        {
            "type": "object",
            "properties": {
                "uses": {"const": uses},
                "with": {
                    "type": "object",
                    "properties": {
                        name: _TIMETABLE_PARAMETER_SCHEMAS[name] for name in sorted(parameters)
                    },
                    "additionalProperties": False,
                },
            },
            "required": ["uses"],
            "additionalProperties": False,
        }
        for uses, parameters in TIMETABLE_PARAMETERS.items()
    ]
    cron = {"type": "string", "pattern": r"^\s*[^@\s]\S*(\s+\S+){4}\s*$"}
    presets = [name for name in PRESETS if name not in ("@once", "@continuous")]
    time = {"anyOf": [{"type": "string", "enum": presets}, cron, *timetables]}
    on_assets = {
        "type": "object",
        "properties": {"assets": _condition_schema(), "or_time": time, "and_time": time},
        "required": ["assets"],
        "not": {"required": ["or_time", "and_time"]},
        "additionalProperties": False,
    }
    return {
        "anyOf": [
            {"type": "string", "enum": list(PRESETS)},
            cron,
            *timetables,
            on_assets,
            {"type": "null"},
        ]
    }


_ASSET_SCHEMA: JsonSchemaValue = {
    "anyOf": [
        {"type": "string", "pattern": r"\S"},
        {
            "type": "object",
            "properties": {
                "name": {"type": "string", "pattern": r"\S"},
                "uri": {"type": "string", "pattern": "^[A-Za-z][A-Za-z0-9+.-]*:"},
            },
            "required": ["name", "uri"],
            "additionalProperties": False,
        },
    ]
}


def _condition_schema(depth: int = 1) -> JsonSchemaValue:
    """Describe a condition on assets. An editor does not look at what is nested deeper."""
    part = _condition_schema(depth - 1) if depth else {}
    parts: JsonSchemaValue = {"type": "array", "items": part, "minItems": 1}
    return {
        "anyOf": [
            *_ASSET_SCHEMA["anyOf"],
            parts,
            *(
                {
                    "type": "object",
                    "properties": {kind: parts},
                    "required": [kind],
                    "additionalProperties": False,
                }
                for kind in ("all", "any")
            ),
        ]
    }


# WithJsonSchema tells an editor what the check beside it accepts. It can say less than the check,
# but never refuse a value that the check accepts.
_Duration = Annotated[
    timedelta,
    BeforeValidator(_read_duration),
    WithJsonSchema({"type": "string", "pattern": DURATION_PATTERN}),
]
_DAG_ID = r"[\w.-]{1,250}"
_KEY = r"[\w-]{1,250}"
_DagId = Annotated[str, _identifier("DAG ID", _DAG_ID, '"_", "-" and "."'), _matching(_DAG_ID)]
_ParamName = Annotated[str, _identifier("param name", _KEY, '"_" and "-"'), _matching(_KEY)]
_TaskId = Annotated[str, _identifier("task ID", _KEY, '"_" and "-"'), _matching(_KEY)]
_Version = Annotated[int, WithJsonSchema({"type": "integer", "const": SCHEMA_VERSION})]
_PositiveInteger = Annotated[int, Field(ge=1, le=_MAX_INTEGER)]
_Name = Annotated[
    str,
    AfterValidator(_check_name),
    WithJsonSchema({"type": "string", "pattern": r"\S", "maxLength": _MAX_NAME}),
]
_Timeout = Annotated[_Duration, AfterValidator(_check_timeout)]
_Assets = Annotated[
    list[Annotated[AssetSpec, _Instance()]],
    BeforeValidator(_check_assets),
    WithJsonSchema({"type": "array", "items": _ASSET_SCHEMA}),
]


class StrictFields(BaseModel):
    """A mapping with known fields only, and no conversion between types."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class ScheduleSettings(StrictFields):
    """A structured schedule referencing a registered timetable."""

    uses: str
    parameters: dict[str, Any] = {}


class ParamSettings(StrictFields):
    """The fields of one param. Each check can use the fields above it."""

    type: Annotated[
        str,
        AfterValidator(_check_param_type),
        WithJsonSchema({"type": "string", "enum": list(PARAM_TYPES)}),
    ]
    enum: Annotated[
        Annotated[list[Any], AfterValidator(_check_allowed_values)] | None, _NotNull("list")
    ] = None
    minimum: Annotated[Any, AfterValidator(_check_limit), WithJsonSchema({"type": "number"})] = None
    maximum: Annotated[Any, AfterValidator(_check_limit), WithJsonSchema({"type": "number"})] = None
    default: Annotated[Any, AfterValidator(_check_default)] = None
    description: Annotated[str | None, _NotNull("string")] = None


class PipelineSettings(StrictFields):
    """The fields under `pipeline`."""

    name: _DagId
    schedule: Annotated[
        str | ScheduleSettings | Annotated[AssetSchedule, _Instance()] | None,
        BeforeValidator(_check_schedule),
        WithJsonSchema(_schedule_schema()),
    ]
    start_date: Annotated[date, BeforeValidator(_read_date)]
    timezone: Annotated[str, AfterValidator(_check_time_zone)] = "UTC"
    catchup: bool = False
    owner: Annotated[str | None, _NotNull("string")] = None
    tags: list[
        Annotated[
            str,
            AfterValidator(_check_tag),
            WithJsonSchema({"type": "string", "maxLength": 100}),
        ]
    ] = []
    description: Annotated[str | None, _NotNull("string")] = None
    doc_md: Annotated[str | None, _NotNull("string")] = None
    end_date: Annotated[
        Annotated[date, BeforeValidator(_read_date), AfterValidator(_check_end_date)] | None,
        _NotNull("date"),
    ] = None
    max_active_runs: Annotated[_PositiveInteger, AfterValidator(_check_active_runs)] = (
        MAX_ACTIVE_RUNS
    )
    max_active_tasks: _PositiveInteger = MAX_ACTIVE_TASKS
    dagrun_timeout: Annotated[_Timeout | None, _NotNull("duration")] = None
    is_paused_upon_creation: bool = IS_PAUSED_UPON_CREATION
    params: dict[_ParamName, ParamSettings] = {}


class TaskDefaults(StrictFields):
    """The task settings that a `defaults` block can hold, and that a task can override.

    A setting that is not written keeps the inherited value. Null removes it, which leaves the
    choice to Airflow.
    """

    retries: Annotated[int, Field(ge=0)] | None = None
    retry_delay: _Duration | None = None
    retry_exponential_backoff: (
        Annotated[
            float,
            BeforeValidator(_read_multiplier),
            Field(ge=0, allow_inf_nan=False),
            WithJsonSchema({"type": "number", "minimum": 0}),
        ]
        | None
    ) = None
    execution_timeout: _Timeout | None = None
    trigger_rule: (
        Annotated[
            str,
            AfterValidator(_check_trigger_rule),
            WithJsonSchema({"type": "string", "enum": list(TRIGGER_RULES)}),
        ]
        | None
    ) = None
    pool: _Name | None = None
    pool_slots: _PositiveInteger | None = None
    queue: _Name | None = None
    priority_weight: Annotated[int, Field(ge=-_MAX_INTEGER - 1, le=_MAX_INTEGER)] | None = None
    depends_on_past: bool | None = None
    max_active_tis_per_dag: _PositiveInteger | None = None
    doc_md: str | None = None


class ProjectDefaults(TaskDefaults):
    """The lowest layer. It inherits nothing, so null could only be a mistake."""

    @field_validator("*", mode="before")
    @classmethod
    def _refuse_null(cls, value: object) -> object:
        if value is None:
            raise invalid_value(
                "There is no inherited value for null to remove.",
                "Give it a value, or remove the field.",
            )
        return value

    @classmethod
    def __get_pydantic_json_schema__(
        cls, schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        result = handler.resolve_ref_schema(handler(schema))
        result["properties"] = {
            name: _without_null(field) for name, field in result["properties"].items()
        }
        return result


class TaskSettings(TaskDefaults):
    """The fields of one task. Operations and their parameters are checked later."""

    uses: str
    parameters: dict[str, Any] = Field(default_factory=dict, alias="with")
    needs: list[str] = []
    bindings: dict[str, str] = {}
    inlets: _Assets = []
    outlets: _Assets = []


# Pydantic puts these behind a task ID in the path of a problem.
_TASK, _GROUP = "$task", "$group"


def _task_or_group(value: object) -> str:
    """An entry under `tasks` is a group if it has tasks of its own."""
    is_group = isinstance(value, GroupSettings) or (isinstance(value, dict) and "tasks" in value)
    return _GROUP if is_group else _TASK


class _ByTasksField:
    """Tells an editor how to choose between a task and a group."""

    def __get_pydantic_json_schema__(
        self, schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        task, group = handler(schema)["oneOf"]
        return {
            # Without this, an editor would not suggest the field that makes a group.
            "properties": {"tasks": {"description": "The tasks of a group. A task has none."}},
            "if": {"required": ["tasks"]},
            "then": group,
            "else": task,
        }


TaskOrGroup: TypeAlias = Annotated[
    Annotated[TaskSettings, Tag(_TASK)] | Annotated["GroupSettings", Tag(_GROUP)],
    Discriminator(_task_or_group),
    _ByTasksField(),
]


class GroupSettings(StrictFields):
    """The fields of a task group. What it needs, its first tasks need."""

    tasks: Annotated[dict[_TaskId, TaskOrGroup], Field(min_length=1)]
    needs: list[str] = []
    defaults: TaskDefaults = TaskDefaults()


class PipelineFile(StrictFields):
    """A whole version 1 pipeline file."""

    version: _Version
    pipeline: PipelineSettings
    defaults: TaskDefaults = TaskDefaults()
    tasks: Annotated[
        dict[_TaskId, TaskOrGroup],
        Field(min_length=1),
    ]


def _check_name_pattern(value: str) -> str:
    if not value.strip():
        raise invalid_value("The name is empty.", "Write a name, or a pattern such as *_dsn.")
    return value


class ProjectFile(StrictFields):
    """A whole version 1 project file. The import paths are checked when they are registered."""

    version: _Version
    callables: dict[str, str] = {}
    # None allows every operator class, and an empty mapping allows none.
    operators: Annotated[dict[str, str] | None, _NotNull("dict")] = None
    catalogs: list[str] = []
    container_runtime: Annotated[dict[str, Any] | None, _NotNull("dict")] = None
    defaults: ProjectDefaults = ProjectDefaults()
    sensitive_names: list[
        Annotated[
            str,
            AfterValidator(_check_name_pattern),
            WithJsonSchema({"type": "string", "pattern": r"\S"}),
        ]
    ] = []


@dataclass(frozen=True)
class UsableTask:
    """What later checks can rely on in a task. A field that has a problem is None."""

    uses: str | None
    parameters: dict[str, object] | None
    needs: list[str] | None
    bindings: dict[str, str] | None = None
    path: LogicalPath = field(default=(), compare=False)


@dataclass(frozen=True)
class UsableGroup:
    """What later checks can rely on in a task group."""

    needs: list[str] | None
    path: LogicalPath = field(default=(), compare=False)


@dataclass(frozen=True)
class CheckedFile:
    """One file after the check of its shape.

    `content` is None if there was any problem. The other fields hold the parts that have none, so
    that one mistake does not hide what is wrong elsewhere in the file. `tasks` has every task ID,
    which starts with the names of the groups around the task, and `groups` has every group.
    """

    source: ParsedFile
    content: PipelineFile | None
    dag_id: str | None
    tasks: Mapping[str, UsableTask]
    groups: Mapping[str, UsableGroup] = field(default_factory=dict)


def check_pipeline_file(
    source: ParsedFile, collector: DiagnosticCollector, redaction: Redaction | None = None
) -> CheckedFile | None:
    """Check one file. Return None if there is nothing in it that later checks could use."""
    if not _has_known_version(source, collector) or not isinstance(source.data, dict):
        return None
    content, problems = _check_shape(
        PipelineFile, _pipeline_model_at, source, collector, redaction or Redaction()
    )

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

    if _check_required_params(source, usable, collector):
        content = None
    tasks: dict[str, UsableTask] = {}
    groups: dict[str, UsableGroup] = {}
    for name, path, is_group in _entries(source.data):
        if _check_length(name, path, is_group, source, collector):
            content = None
        if is_group:
            groups[name] = UsableGroup(usable((*path, "needs"), []), path)
        else:
            tasks[name] = UsableTask(
                uses=usable((*path, "uses")),
                parameters=usable((*path, "with"), {}),
                needs=usable((*path, "needs"), []),
                bindings=usable((*path, "bindings")),
                path=path,
            )
    return CheckedFile(source, content, usable(("pipeline", "name")), tasks, groups)


def walk_tasks(
    content: "PipelineFile | GroupSettings", group: str = ""
) -> Iterator[tuple[str, TaskSettings | GroupSettings]]:
    """Yield the ID and the content of each task and group in a file, a group before its tasks."""
    for name, entry in content.tasks.items():
        full_id = join_id(group, name)
        yield full_id, entry
        if isinstance(entry, GroupSettings):
            yield from walk_tasks(entry, full_id)


def _entries(
    data: Mapping[str, Any], group: str = "", around: LogicalPath = ()
) -> Iterator[tuple[str, LogicalPath, bool]]:
    """Yield the ID and the path of each task and group, and whether it is a group."""
    tasks = data.get("tasks")
    for name, entry in tasks.items() if isinstance(tasks, dict) else ():
        full_id, path = join_id(group, name), (*around, "tasks", name)
        is_group = _task_or_group(entry) == _GROUP
        yield full_id, path, is_group
        if is_group:
            yield from _entries(entry, full_id, path)


def _check_length(
    name: str, path: LogicalPath, is_group: bool, source: ParsedFile, collector: DiagnosticCollector
) -> bool:
    """Report an ID that is too long for Airflow. The names around a task count too."""
    own_name = str(path[-1])
    if is_group and _MAX_GROUP_NAME < len(own_name) <= _MAX_ID:
        message = f"The name of the group is longer than {_MAX_GROUP_NAME} characters."
    elif len(name) > _MAX_ID >= len(own_name):
        message = f'The ID "{name}" is longer than {_MAX_ID} characters.'
    else:
        return False
    collector.add(
        Diagnostic(
            code="DF008",
            location=source.locate(path),
            path=path,
            message=message,
            suggestion="Shorten it, or a group around it." if "." in name else "Shorten it.",
        )
    )
    return True


def _check_required_params(
    source: ParsedFile, usable: Callable[..., Any], collector: DiagnosticCollector
) -> bool:
    """Report each param without a default in a pipeline with a schedule, if there are any.

    Nobody can fill in the param of a scheduled run, and Airflow refuses to load the DAG.
    """
    data: Any = source.data
    pipeline = data.get("pipeline")
    params = pipeline.get("params") if isinstance(pipeline, dict) else None
    # None also stands for a schedule with a problem.
    if not isinstance(params, dict) or usable(("pipeline", "schedule")) is None:
        return False
    found = False
    for name in params:
        path = ("pipeline", "params", name)
        param = usable(path)
        if param is not None and "default" not in param:
            found = True
            collector.add(
                Diagnostic(
                    code="DF008",
                    location=source.locate(path),
                    path=path,
                    message=f'Param "{name}" has no default, and the pipeline has a schedule.',
                    suggestion='Add a "default". It can be null.',
                )
            )
    return found


def check_project_file(source: ParsedFile, collector: DiagnosticCollector) -> ProjectFile | None:
    """Check a project file. Return None if there is any problem."""
    if not _has_known_version(source, collector):
        return None
    return _check_shape(ProjectFile, _project_model_at, source, collector)[0]


def _has_known_version(source: ParsedFile, collector: DiagnosticCollector) -> bool:
    """Say whether version 1 can describe the file. A missing version is reported with the rest."""
    if not isinstance(source.data, dict):
        report_not_a_mapping(source, collector)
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
    if path[:2] == ("pipeline", "params"):
        return ParamSettings
    if path[-1] == "defaults":
        return TaskDefaults
    if path == ("pipeline",):
        return PipelineSettings
    return GroupSettings if path[-1] == _GROUP else TaskSettings


def _without_tags(path: LogicalPath) -> LogicalPath:
    """Remove what Pydantic adds to say whether an entry under `tasks` is a task or a group."""
    result: LogicalPath = ()
    while len(path) > 2 and path[0] == "tasks" and path[2] in (_TASK, _GROUP):
        result, path = (*result, *path[:2]), path[3:]
    return (*result, *path)


def _project_model_at(path: LogicalPath) -> type[BaseModel]:
    return ProjectDefaults if path == ("defaults",) else ProjectFile


Model = TypeVar("Model", bound=BaseModel)


def _check_shape(
    model: type[Model],
    model_at: Callable[[LogicalPath], type[BaseModel]],
    source: ParsedFile,
    collector: DiagnosticCollector,
    redaction: Redaction | None = None,
) -> tuple[Model | None, list[LogicalPath]]:
    """Check a file against a model. Return the content if it is valid, and where it is not.

    `model_at` gives the model of the mapping at a path, to suggest a name for an unknown field.
    Its path still has what Pydantic adds.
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
            model_there = model_at(tuple(parent))
            options = field_names(model_there)
            if model_there is TaskSettings:
                options.append("tasks")  # It would make this a group.
            misspelled[_without_tags(item["loc"])] = closest(str(name), options)
    explained = {(*path[:-1], option) for path, option in misspelled.items() if option}
    # A group with a misspelled "tasks" looks like a task that uses nothing.
    explained |= {(*path[:-1], "uses") for path in explained if path[-1] == "tasks" and path[1:]}

    for item in errors:
        path = _without_tags(item["loc"])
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
            hidden = item.get("ctx", {}).get("hidden")
            # Only the checks of a param give a message to use instead.
            if hidden and redaction is not None and redaction.hides(path[2]):
                message, suggestion = hidden, None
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
    return None, [_without_tags(item["loc"]) for item in errors]


def field_names(model: type[BaseModel]) -> list[str]:
    """List the fields of a model by the names a file uses."""
    return [field.alias or name for name, field in model.model_fields.items()]


def report_not_a_mapping(source: ParsedFile, collector: DiagnosticCollector) -> None:
    """Report a file whose content is not a mapping."""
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
    if error["type"] == "less_than_equal":
        return f"Expected {error['ctx']['le']} or less, found {value}.", None
    if error["type"] == "finite_number":
        return f"Expected a finite number, found {value}.", None
    if error["type"] == "too_short":
        owner = "pipeline" if error["loc"] == ("tasks",) else "group"
        return f"A {owner} needs at least one task.", None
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
