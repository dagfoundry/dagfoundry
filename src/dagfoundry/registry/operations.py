"""The catalog format, and the offline checks of a task's `uses` and `with` values."""

import math
import re
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass
from enum import Enum
from typing import Any, Literal

from dagfoundry.core.wording import type_name

# The ID is loose on purpose, so that "Shell.run@1" is an unknown operation and not a malformed one.
_REFERENCE = re.compile(r"[^@\s]+@[1-9][0-9]*")


class ParameterType(Enum):
    """What a parameter accepts. The value is the name to show in a message."""

    STRING = "string"
    CALLABLE_NAME = "callable name"
    JSON_MAPPING = "mapping"


@dataclass(frozen=True)
class Parameter:
    """One value that an operation reads from `with`."""

    name: str
    type: ParameterType
    required: bool = True


@dataclass(frozen=True)
class PortSpec:
    """A typed input or output port declared by an operation."""

    name: str
    port_type: str
    required: bool = True
    is_list: bool = False


@dataclass(frozen=True)
class Operation:
    """The public contract of one major version of an operation."""

    id: str
    version: int
    parameters: tuple[Parameter, ...] = ()
    kind: Literal["builtin", "container"] = "builtin"
    input_ports: tuple[PortSpec, ...] = ()
    output_ports: tuple[PortSpec, ...] = ()
    binding_keys: tuple[str, ...] = ()
    arguments_schema: Mapping[str, Any] | None = None

    @property
    def reference(self) -> str:
        """The value a task writes in `uses`."""
        return f"{self.id}@{self.version}"

    def input_port(self, name: str) -> PortSpec | None:
        """Return the declared input port with this name, or None."""
        for port in self.input_ports:
            if port.name == name:
                return port
        return None

    def output_port(self, name: str) -> PortSpec | None:
        """Return the declared output port with this name, or None."""
        for port in self.output_ports:
            if port.name == name:
                return port
        return None


class ReferenceProblemKind(Enum):
    """Why a `uses` value names no operation."""

    MALFORMED = "malformed reference"
    UNKNOWN_OPERATION = "unknown operation"
    UNKNOWN_VERSION = "unknown version"


@dataclass(frozen=True)
class ReferenceProblem:
    """A `uses` value that names no operation, with the references that could replace it."""

    kind: ReferenceProblemKind
    uses: str
    known_references: tuple[str, ...]


def find_operation(uses: str, catalog: Collection[Operation]) -> Operation | ReferenceProblem:
    """Find the operation that a `uses` value names, or say why there is none."""
    for operation in catalog:
        if operation.reference == uses:
            return operation
    everything = tuple(operation.reference for operation in catalog)
    if not _REFERENCE.fullmatch(uses):
        return ReferenceProblem(ReferenceProblemKind.MALFORMED, uses, everything)
    operation_id = uses.partition("@")[0]
    versions = tuple(operation.reference for operation in catalog if operation.id == operation_id)
    if versions:
        return ReferenceProblem(ReferenceProblemKind.UNKNOWN_VERSION, uses, versions)
    return ReferenceProblem(ReferenceProblemKind.UNKNOWN_OPERATION, uses, everything)


class CallableRegistry:
    """The Python callables a project lets its tasks call. Nothing here imports them."""

    def __init__(self) -> None:
        self._import_paths: dict[str, str] = {}

    def register(self, name: str, import_path: str) -> None:
        """Allow tasks to call `import_path`, such as "package.module:function", by name."""
        if name in self._import_paths:
            raise ValueError(f'Callable "{name}" is already registered.')
        module, _, attribute = import_path.partition(":")
        if not all(part.isidentifier() for part in [*module.split("."), *attribute.split(".")]):
            raise ValueError(
                f'Import path "{import_path}" of callable "{name}" must look like '
                '"package.module:function".'
            )
        self._import_paths[name] = import_path

    def names(self) -> tuple[str, ...]:
        """List the registered names in alphabetical order."""
        return tuple(sorted(self._import_paths))

    def import_path(self, name: str) -> str:
        """Return the import path registered under a name."""
        return self._import_paths[name]


class ParameterProblemKind(Enum):
    """What is wrong with a `with` value."""

    UNKNOWN_PARAMETER = "unknown parameter"
    MISSING_PARAMETER = "missing required parameter"
    WRONG_TYPE = "wrong type"
    UNREGISTERED_CALLABLE = "unregistered callable"


@dataclass(frozen=True)
class ParameterProblem:
    """One thing wrong with a task's `with` values.

    `path` starts below `with` and names a missing parameter too. A key that is not a string has
    no path, so `path` then names the mapping that holds the key and `found` describes the key.
    """

    kind: ParameterProblemKind
    path: tuple[str | int, ...]
    # Set for a wrong type.
    expected: str | None = None
    # The type found for a wrong type, or the name used for an unregistered callable.
    found: str | None = None
    # The names that do exist, for an unknown parameter or an unregistered callable.
    known_names: tuple[str, ...] = ()


def check_parameters(
    operation: Operation, values: Mapping[Any, object], callables: CallableRegistry
) -> tuple[ParameterProblem, ...]:
    """Return every problem in a task's `with` values: in file order, then what is missing."""
    return tuple(_parameter_problems(operation, values, callables))


def _parameter_problems(
    operation: Operation, values: Mapping[Any, object], callables: CallableRegistry
) -> Iterator[ParameterProblem]:
    parameters = {parameter.name: parameter for parameter in operation.parameters}
    for name, value in values.items():
        if not isinstance(name, str):
            yield _wrong_key((), name)
        elif name not in parameters:
            yield ParameterProblem(
                ParameterProblemKind.UNKNOWN_PARAMETER, (name,), known_names=tuple(parameters)
            )
        else:
            yield from _value_problems(parameters[name], value, callables)
    for parameter in operation.parameters:
        if parameter.required and parameter.name not in values:
            yield ParameterProblem(ParameterProblemKind.MISSING_PARAMETER, (parameter.name,))


def _value_problems(
    parameter: Parameter, value: object, callables: CallableRegistry
) -> Iterator[ParameterProblem]:
    path = (parameter.name,)
    if parameter.type is ParameterType.JSON_MAPPING:
        if isinstance(value, dict):
            yield from _json_problems(value, path)
        else:
            yield _wrong_type(path, parameter.type.value, type_name(value))
    elif not isinstance(value, str):
        yield _wrong_type(path, parameter.type.value, type_name(value))
    elif parameter.type is ParameterType.CALLABLE_NAME and value not in callables.names():
        yield ParameterProblem(
            ParameterProblemKind.UNREGISTERED_CALLABLE,
            path,
            found=value,
            known_names=callables.names(),
        )


def _json_problems(
    value: object, path: tuple[str | int, ...], parents: tuple[int, ...] = ()
) -> Iterator[ParameterProblem]:
    if isinstance(value, (dict, list)):
        # A YAML alias can put a mapping or list inside itself.
        if id(value) in parents:
            yield _wrong_type(path, "JSON value", f"{type_name(value)} that contains itself")
            return
        parents = (*parents, id(value))
    if isinstance(value, dict):
        for key, item in value.items():
            if isinstance(key, str):
                yield from _json_problems(item, (*path, key), parents)
            else:
                yield _wrong_key(path, key)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _json_problems(item, (*path, index), parents)
    elif isinstance(value, float):
        if not math.isfinite(value):
            yield _wrong_type(path, "JSON value", "number that is not finite")
    elif value is not None and not isinstance(value, str | int):
        yield _wrong_type(path, "JSON value", type_name(value))


def _wrong_type(path: tuple[str | int, ...], expected: str, found: str) -> ParameterProblem:
    return ParameterProblem(ParameterProblemKind.WRONG_TYPE, path, expected=expected, found=found)


def _wrong_key(path: tuple[str | int, ...], key: object) -> ParameterProblem:
    return _wrong_type(path, "string key", f"{type_name(key)} key {key}")
