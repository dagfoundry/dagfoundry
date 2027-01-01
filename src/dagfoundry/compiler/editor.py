"""Describe pipeline files and project files in JSON Schema, for editors.

The schemas come from the models and the operations that `validate` uses. An editor can miss a
problem that `validate` finds, because some checks need more than one value or file. It never marks
something that `validate` accepts.
"""

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import BaseModel
from pydantic.json_schema import GenerateJsonSchema, JsonSchemaValue
from pydantic_core import core_schema

from dagfoundry.compiler.project import Project
from dagfoundry.core.duration import DURATION_PATTERN
from dagfoundry.registry.builtin import BUILTIN_OPERATIONS
from dagfoundry.registry.operations import Operation, Parameter, ParameterType, PortSpec
from dagfoundry.validation.schema import (
    GroupSettings,
    ParamSettings,
    PipelineFile,
    PipelineSettings,
    ProjectFile,
    TaskDefaults,
    TaskSettings,
)

PIPELINE_SCHEMA = "pipeline.schema.json"
PROJECT_SCHEMA = "project.schema.json"

# The version that the YAML extension of VS Code and most other editors support in full.
_DRAFT = "http://json-schema.org/draft-07/schema#"
_DEFINITIONS = "#/definitions/"

# What an editor shows for each field. docs/schema.md explains them at more length.
FIELD_DESCRIPTIONS: Mapping[type[BaseModel], Mapping[str, str]] = {
    PipelineFile: {
        "version": "Selects the schema. Only 1 exists.",
        "pipeline": "The settings of the DAG.",
        "defaults": "Settings for every task in the file that does not set them itself.",
        "tasks": "The tasks and the task groups, by name. Their order has no meaning.",
    },
    GroupSettings: {
        "tasks": "The tasks and groups in this group, by name. Their IDs start with the name of "
        "the group, such as load.orders.",
        "needs": "The tasks and groups that come before this group.",
        "defaults": "Settings for every task in the group that does not set them itself.",
    },
    PipelineSettings: {
        "name": "The DAG ID.",
        "schedule": "Five cron fields, a preset such as @daily, a timetable, assets, or null "
        "for no schedule.",
        "start_date": "The first day of the schedule, such as 2026-01-31.",
        "timezone": "The time zone of the schedule and the dates, such as Europe/Paris.",
        "catchup": "Whether Airflow runs the intervals between the start date and now.",
        "owner": "The owner of every task.",
        "tags": "Labels to filter by in Airflow.",
        "description": "A short text that Airflow shows next to the DAG.",
        "doc_md": "Notes on the DAG in Markdown. This is the text, never the path of a file.",
        "end_date": "The last day of the schedule.",
        "max_active_runs": "How many runs of the DAG can be active at a time.",
        "max_active_tasks": "How many tasks of one run can be active at a time.",
        "dagrun_timeout": "The longest that a run can take, such as 2h.",
        "is_paused_upon_creation": "Whether a new DAG starts paused.",
        "params": "Values that a person can set when they trigger a run, by name.",
    },
    ParamSettings: {
        "type": "The type of the value.",
        "enum": "The values that are allowed.",
        "minimum": "The lowest number that is allowed.",
        "maximum": "The highest number that is allowed.",
        "default": "The value if nobody sets one. Null makes the param optional. A pipeline with a "
        "schedule needs a default for every param.",
        "description": "The text that Airflow shows in its trigger form.",
    },
    TaskDefaults: {
        "retries": "How often Airflow tries a failed task again.",
        "retry_delay": "How long to wait before a retry, such as 5m.",
        "retry_exponential_backoff": "What to multiply the delay by after each retry. 0 keeps it "
        "the same.",
        "execution_timeout": "The longest that one try can take, such as 1h30m.",
        "trigger_rule": "Which results of the tasks before it let the task start.",
        "pool": "The Airflow pool that limits how many tasks run at a time.",
        "pool_slots": "How many slots of the pool the task takes.",
        "queue": "The queue of the workers that run the task.",
        "priority_weight": "Which waiting task starts first. A higher number goes first.",
        "depends_on_past": "Whether the task waits for its own success in the previous run.",
        "max_active_tis_per_dag": "How many runs of the DAG can run this task at a time.",
        "doc_md": "Notes on the task in Markdown. This is the text, never the path of a file.",
    },
    TaskSettings: {
        "uses": "The operation and its major version, such as shell.run@1.",
        "parameters": "The parameters of the operation.",
        "needs": "The tasks and groups that come before this task.",
        "inlets": "The assets that the task reads, each as a name, a URI, or both.",
        "outlets": "The assets that the task produces. Its success updates them, which starts the "
        "pipelines that are scheduled on them.",
        "bindings": "The names of the deployed resources that a container operation uses.",
    },
    ProjectFile: {
        "version": "Selects the schema. Only 1 exists.",
        "callables": "The Python callables that tasks such as python.call@1 can use, each as "
        "package.module:function, by name.",
        "operators": "The operator classes that airflow.operator@1 tasks can use, each as "
        "package.module.ClassName, by name. Without this field every class is allowed.",
        "catalogs": "The paths of the catalogs of container operations. They start at the folder "
        "of this file.",
        "container_runtime": "How the deployment runs container operations.",
        "defaults": "Settings for every task of the project that neither the task nor its pipeline "
        "sets.",
        "sensitive_names": "More names whose values no report shows, such as *_dsn.",
    },
}


def editor_schemas(project: Project | None = None) -> dict[str, JsonSchemaValue]:
    """Return the schema of a pipeline file and of a project file, by file name.

    With a project, the schema knows its operations, callables and operator classes, and marks any
    others. Without one it only suggests the built-in operations.
    """
    pipeline = _model_schema(PipelineFile)
    definitions = pipeline["definitions"]
    task = definitions[TaskSettings.__name__]
    operations = (*BUILTIN_OPERATIONS, *(project.operations if project else ()))
    references: JsonSchemaValue = {"enum": [operation.reference for operation in operations]}
    if project is None:
        references = {"anyOf": [references, {"type": "string"}]}
    task["properties"]["uses"].update(references)
    task["allOf"] = [_parameters_of(operation, project, definitions) for operation in operations]
    return {PIPELINE_SCHEMA: pipeline, PROJECT_SCHEMA: _model_schema(ProjectFile)}


def render_schema(schema: JsonSchemaValue) -> str:
    """Write a schema as the text of a file."""
    return json.dumps(schema, indent=2, ensure_ascii=False) + "\n"


class _Generator(GenerateJsonSchema):
    """Writes the schema of a model without what an editor would only repeat."""

    def field_title_should_be_set(self, schema: Any) -> bool:
        return False

    def dict_schema(self, schema: core_schema.DictSchema) -> JsonSchemaValue:
        # Pydantic turns the pattern of the keys into one that lets any other key through.
        result: JsonSchemaValue = {"type": "object"}
        keys = self.generate_inner(schema["keys_schema"])
        if "pattern" in keys:
            result["propertyNames"] = {"pattern": keys["pattern"]}
        values = self.generate_inner(schema["values_schema"])
        if values:
            result["additionalProperties"] = values
        if "min_length" in schema:
            result["minProperties"] = schema["min_length"]
        return result

    def model_schema(self, schema: core_schema.ModelSchema) -> JsonSchemaValue:
        result = super().model_schema(schema)
        # These are for people who read the code.
        result.pop("title", None)
        result.pop("description", None)
        model = schema["cls"]
        for name, field in model.model_fields.items():
            written = result["properties"][field.alias or name]
            # An editor would insert the default, which nobody needs to write.
            if not isinstance(written.get("default"), bool | int | str):
                written.pop("default", None)
            _describe(written, _field_description(model, name))
        return result


def _model_schema(model: type[BaseModel]) -> JsonSchemaValue:
    schema = model.model_json_schema(
        ref_template=_DEFINITIONS + "{model}", schema_generator=_Generator
    )
    definitions = schema.pop("$defs")
    return {"$schema": _DRAFT, **schema, "definitions": definitions}


def _field_description(model: type[BaseModel], field: str) -> str:
    for parent in model.__mro__:
        if field in FIELD_DESCRIPTIONS.get(parent, {}):
            return FIELD_DESCRIPTIONS[parent][field]
    raise KeyError(f"{model.__name__}.{field} has no description for editors.")


def _describe(schema: JsonSchemaValue, description: str) -> None:
    if reference := schema.pop("$ref", None):
        # This version of JSON Schema ignores what is next to a reference.
        schema["allOf"] = [{"$ref": reference}]
    schema["description"] = description


def _parameters_of(
    operation: Operation, project: Project | None, definitions: dict[str, Any]
) -> JsonSchemaValue:
    """Say what a task can have under `with` and `bindings` if it uses an operation."""
    if operation.arguments_schema is None:
        parameters = _object(
            {item.name: _parameter(item, project) for item in operation.parameters},
            [item.name for item in operation.parameters if item.required],
        )
    else:
        parameters = _Arguments(operation, definitions).schema()
    then: JsonSchemaValue = {
        "properties": {
            # The title names the suggestion that fills in every required parameter.
            "with": {"title": operation.reference, **parameters},
            "bindings": _object({name: {"type": "string"} for name in operation.binding_keys}),
        }
    }
    if "required" in parameters:
        then["required"] = ["with"]
    return {
        "if": {"properties": {"uses": {"const": operation.reference}}, "required": ["uses"]},
        "then": then,
    }


def _object(properties: Mapping[str, Any], required: Sequence[str] = ()) -> JsonSchemaValue:
    schema: JsonSchemaValue = {
        "type": "object",
        "properties": dict(properties),
        "additionalProperties": False,
    }
    return {**schema, "required": list(required)} if required else schema


def _parameter(parameter: Parameter, project: Project | None) -> JsonSchemaValue:
    schema: JsonSchemaValue = {"type": "string"}
    if parameter.type is ParameterType.JSON_MAPPING:
        schema = {"type": "object"}
        if parameter.reserved:
            schema["propertyNames"] = {"not": {"enum": list(parameter.reserved)}}
    elif parameter.type is ParameterType.STRING_MAPPING:
        schema = {"type": "object", "additionalProperties": _text(parameter)}
    elif parameter.type is ParameterType.STRING_LIST:
        schema = {"type": "array", "items": _text(parameter)}
    elif parameter.type is ParameterType.OPTION:
        schema = {"type": "string", "enum": list(parameter.options)}
    elif parameter.type in (ParameterType.STRING, ParameterType.MOMENT):
        schema = _text(parameter)
    elif parameter.type is ParameterType.BOOLEAN:
        schema = {"type": "boolean"}
    elif parameter.type is ParameterType.DURATION:
        schema = {"type": "string", "pattern": DURATION_PATTERN}
    elif parameter.type is ParameterType.TASK_NAMES:
        schema = {"type": "array", "items": {"type": "string"}, "minItems": 1}
    elif project is not None:
        known: Sequence[str] = ()
        if parameter.type is ParameterType.CALLABLE_NAME and project.callables is not None:
            known = project.callables.names()
        elif parameter.type is ParameterType.OPERATOR_CLASS:
            known = project.classes.known_names()
        # An empty list is not valid here, so `validate` reports the name.
        if known:
            schema["enum"] = list(known)
    if parameter.description:
        schema["description"] = parameter.description
    return schema


def _text(parameter: Parameter) -> JsonSchemaValue:
    """Describe a text, which an output of another task can replace if the parameter takes one."""
    text = {"type": "string"}
    if not parameter.accepts_outputs:
        return text
    return {"anyOf": [text, _object({"from": text, "output": text}, ["from"])]}


def _port(port: PortSpec) -> JsonSchemaValue:
    """Describe the reference to an output of another task."""
    text = {"type": "string"}
    reference = _object({"from": text, "output": text}, ["from", "output"])
    if port.is_list:
        reference = {"type": "array", "items": reference, "minItems": 1}
    return {**reference, "description": f'An output of type "{port.port_type}" of another task.'}


class _Arguments:
    """Copies the arguments schema of a container operation into the schema of a pipeline file.

    It keeps only what `validate_arguments_against_schema` checks, and in the same order. A pattern,
    for example, would mark a template such as "{{ ds }}", which gets its value in the run.
    """

    def __init__(self, operation: Operation, definitions: dict[str, Any]) -> None:
        self._operation = operation
        self._source: Mapping[str, Any] = operation.arguments_schema or {}
        self._prefix = f"{operation.id}.{operation.version}."
        self._definitions = definitions

    def schema(self) -> JsonSchemaValue:
        result = self._mapping(self._source)
        ports = {port.name: _port(port) for port in self._operation.input_ports}
        result["properties"] = {**ports, **result["properties"], **ports}
        required = [port.name for port in self._operation.input_ports if port.required]
        required += [name for name in result.pop("required", []) if name not in required]
        return {**result, "required": required} if required else result

    def _mapping(self, source: Mapping[str, Any]) -> JsonSchemaValue:
        properties = source.get("properties")
        result: JsonSchemaValue = {
            "type": "object",
            "properties": {
                name: self._value(item)
                for name, item in (properties if isinstance(properties, Mapping) else {}).items()
            },
        }
        others = source.get("additionalProperties")
        if others is False:
            result["additionalProperties"] = False
        elif isinstance(others, Mapping):
            result["additionalProperties"] = self._value(others)
        if isinstance(source.get("required"), list) and source["required"]:
            result["required"] = list(source["required"])
        return result

    def _value(self, source: object) -> JsonSchemaValue:
        if not isinstance(source, Mapping):
            return {}
        result = self._shape(source)
        if isinstance(source.get("description"), str):
            result["description"] = source["description"]
        return result

    def _shape(self, source: Mapping[str, Any]) -> JsonSchemaValue:
        reference = str(source.get("$ref", ""))
        name = reference.removeprefix("#/$defs/")
        if name != reference and isinstance(self._source.get("$defs", {}).get(name), Mapping):
            return {"allOf": [{"$ref": _DEFINITIONS + self._define(name)}]}
        if isinstance(source.get("anyOf"), list):
            options = [item for item in source["anyOf"] if isinstance(item, Mapping)]
            return {"anyOf": [self._value(item) for item in options]} if options else {}
        if "const" in source:
            return {"const": source["const"]}
        if isinstance(source.get("enum"), list):
            return {"enum": source["enum"]} if source["enum"] else {}
        kind = source.get("type")
        if kind == "object":
            return self._mapping(source)
        if kind == "array" and isinstance(source.get("items"), Mapping):
            return {"type": "array", "items": self._value(source["items"])}
        known = ("null", "boolean", "integer", "number", "string", "array")
        return {"type": kind} if kind in known else {}

    def _define(self, name: str) -> str:
        """Add a definition of the operation under a name of its own, and return that name."""
        # Only characters that a reference can hold as they are.
        key = re.sub(
            r"[^\w.-]", lambda char: f"_{ord(char[0]):x}_", self._prefix + name, flags=re.ASCII
        )
        if key not in self._definitions:
            self._definitions[key] = {}  # A definition can refer to itself.
            self._definitions[key] = self._value(self._source["$defs"][name])
        return key
