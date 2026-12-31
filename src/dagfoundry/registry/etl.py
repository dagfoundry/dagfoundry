"""Load container ETL operation catalogs produced by `dagfoundry-container catalog` offline."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from dagfoundry.core.wording import type_name
from dagfoundry.registry.operations import (
    Operation,
    Parameter,
    ParameterProblem,
    ParameterProblemKind,
    ParameterType,
    PortSpec,
)

SUPPORTED_PROTOCOL = 1
_OPERATION_REF = re.compile(r"^([^@\s]+)@([1-9][0-9]*)$")


class CatalogLoadError(ValueError):
    """Raised when a container catalog file cannot be parsed or violates Protocol v1."""


def load_etl_catalog(path: Path) -> tuple[Operation, ...]:
    """Read a JSON catalog file exported by `dagfoundry-container catalog`."""
    try:
        raw = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise CatalogLoadError(f'Cannot read catalog file "{path}": {exc}') from exc
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise CatalogLoadError(f'Catalog file "{path}" is not valid JSON: {exc}') from exc
    if not isinstance(data, Mapping):
        raise CatalogLoadError(f'Catalog file "{path}" must contain a JSON object.')
    return parse_etl_catalog(data)


def parse_etl_catalog(data: Mapping[str, Any]) -> tuple[Operation, ...]:
    """Convert a parsed `dagfoundry-container catalog` JSON document into Operations."""
    protocol = data.get("protocol")
    if type(protocol) is not int or protocol != SUPPORTED_PROTOCOL:
        raise CatalogLoadError(
            f"Unsupported container catalog protocol {protocol!r}. Expected {SUPPORTED_PROTOCOL}."
        )
    raw_operations = data.get("operations")
    if not isinstance(raw_operations, Mapping) or not raw_operations:
        raise CatalogLoadError('Catalog must contain a non-empty "operations" mapping.')

    operations: list[Operation] = []
    for ref, entry in sorted(raw_operations.items()):
        if not isinstance(ref, str):
            raise CatalogLoadError("Catalog operation keys must be strings.")
        match = _OPERATION_REF.fullmatch(ref)
        if match is None:
            raise CatalogLoadError(f'Invalid catalog operation reference "{ref}".')
        op_id, version_str = match.group(1), match.group(2)
        if not isinstance(entry, Mapping):
            raise CatalogLoadError(f'Catalog entry for "{ref}" must be a mapping.')
        request_schema = entry.get("request")
        outputs_schema = entry.get("outputs")
        if not isinstance(request_schema, Mapping) or not isinstance(outputs_schema, Mapping):
            raise CatalogLoadError(
                f'Catalog entry for "{ref}" must define "request" and "outputs" schemas.'
            )

        request_defs = _defs_of(request_schema)
        request_props = request_schema.get("properties")
        if not isinstance(request_props, Mapping):
            raise CatalogLoadError(f'Catalog request schema for "{ref}" has no "properties".')

        input_ports = _extract_ports(request_props.get("inputs", {}), request_defs)
        output_ports = _extract_ports(outputs_schema, _defs_of(outputs_schema))
        binding_keys = _extract_binding_keys(request_props.get("bindings", {}), request_defs)
        arguments_schema = _extract_arguments_schema(
            request_props.get("arguments", {}), request_defs
        )
        parameters = _extract_parameters(arguments_schema)

        operations.append(
            Operation(
                id=op_id,
                version=int(version_str),
                parameters=parameters,
                kind="container",
                input_ports=input_ports,
                output_ports=output_ports,
                binding_keys=binding_keys,
                arguments_schema=arguments_schema,
            )
        )
    return tuple(operations)


def _defs_of(schema: Mapping[str, Any]) -> Mapping[str, Any]:
    defs = schema.get("$defs")
    return defs if isinstance(defs, Mapping) else {}


def _resolve_ref(schema: Mapping[str, Any], defs: Mapping[str, Any]) -> Mapping[str, Any]:
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/$defs/"):
        target = defs.get(ref.removeprefix("#/$defs/"))
        if isinstance(target, Mapping):
            return target
    return schema


def _extract_ports(schema: Mapping[str, Any], defs: Mapping[str, Any]) -> tuple[PortSpec, ...]:
    resolved = _resolve_ref(schema, defs)
    if "anyOf" in resolved and isinstance(resolved["anyOf"], list):
        variants = [
            _resolve_ref(item, defs) for item in resolved["anyOf"] if isinstance(item, Mapping)
        ]
        has_empty = any(not _mapping_properties(variant) for variant in variants)
        ports: dict[str, PortSpec] = {}
        for variant in variants:
            for port in _ports_from_object(variant, defs, force_optional=has_empty):
                ports.setdefault(port.name, port)
        return tuple(ports.values())
    return _ports_from_object(resolved, defs, force_optional=False)


def _ports_from_object(
    schema: Mapping[str, Any], defs: Mapping[str, Any], *, force_optional: bool
) -> tuple[PortSpec, ...]:
    props = _mapping_properties(schema)
    required_set = (
        set(schema.get("required", ())) if isinstance(schema.get("required"), list) else set()
    )
    ports: list[PortSpec] = []
    for name, prop_schema in props.items():
        if not isinstance(prop_schema, Mapping):
            continue
        is_list = prop_schema.get("type") == "array"
        item_schema = prop_schema.get("items", {}) if is_list else prop_schema
        port_type = _port_type_name(item_schema if isinstance(item_schema, Mapping) else {}, defs)
        required = (name in required_set) and not force_optional
        ports.append(PortSpec(name=name, port_type=port_type, required=required, is_list=is_list))
    return tuple(ports)


def _port_type_name(schema: Mapping[str, Any], defs: Mapping[str, Any]) -> str:
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/$defs/"):
        return ref.removeprefix("#/$defs/")
    resolved = _resolve_ref(schema, defs)
    title = resolved.get("title")
    return str(title) if isinstance(title, str) and title else "Object"


def _mapping_properties(schema: Mapping[str, Any]) -> Mapping[str, Any]:
    props = schema.get("properties")
    return props if isinstance(props, Mapping) else {}


def _extract_binding_keys(schema: Mapping[str, Any], defs: Mapping[str, Any]) -> tuple[str, ...]:
    resolved = _resolve_ref(schema, defs)
    return tuple(_mapping_properties(resolved).keys())


def _extract_arguments_schema(schema: Mapping[str, Any], defs: Mapping[str, Any]) -> dict[str, Any]:
    resolved = dict(_resolve_ref(schema, defs))
    if defs:
        resolved["$defs"] = dict(defs)
    return resolved


def _extract_parameters(arguments_schema: Mapping[str, Any]) -> tuple[Parameter, ...]:
    props = _mapping_properties(arguments_schema)
    required_set = (
        set(arguments_schema.get("required", ()))
        if isinstance(arguments_schema.get("required"), list)
        else set()
    )
    return tuple(
        Parameter(name=name, type=ParameterType.JSON_MAPPING, required=name in required_set)
        for name in props
    )


def validate_arguments_against_schema(
    values: Mapping[Any, object], schema: Mapping[str, Any]
) -> tuple[ParameterProblem, ...]:
    """Validate task `with` argument values against a container operation's arguments JSON Schema."""
    defs = _defs_of(schema)
    return tuple(_check_object(values, schema, defs, ()))


def sensitive_arguments(
    value: object, schema: Mapping[str, Any]
) -> Iterator[tuple[str | int, ...]]:
    """Yield the path of each argument that the schema of an operation marks as sensitive.

    The mark is `writeOnly: true` or `format: password`. Pydantic writes both for a SecretStr.
    """
    yield from _sensitive_parts(value, schema, _defs_of(schema), ())


def _sensitive_parts(
    value: object,
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    path: tuple[str | int, ...],
) -> Iterator[tuple[str | int, ...]]:
    resolved = _resolve_ref(schema, defs)
    # The mark can be next to a reference too.
    if any(
        item.get("writeOnly") is True or item.get("format") == "password"
        for item in (schema, resolved)
    ):
        yield path
        return
    for keyword in ("anyOf", "oneOf", "allOf"):
        variants = resolved.get(keyword)
        for variant in variants if isinstance(variants, list) else ():
            if isinstance(variant, Mapping):
                yield from _sensitive_parts(value, variant, defs, path)
    if isinstance(value, Mapping):
        props = _mapping_properties(resolved)
        for name, item in value.items():
            part = props.get(name, resolved.get("additionalProperties"))
            if isinstance(part, Mapping):
                yield from _sensitive_parts(item, part, defs, (*path, name))
    elif isinstance(value, list):
        part = resolved.get("items")
        if isinstance(part, Mapping):
            for index, item in enumerate(value):
                yield from _sensitive_parts(item, part, defs, (*path, index))


def _check_object(
    values: Mapping[Any, object],
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    path: tuple[str | int, ...],
) -> Iterator[ParameterProblem]:
    resolved = _resolve_ref(schema, defs)
    props = _mapping_properties(resolved)
    additional = resolved.get("additionalProperties", True)
    required_list = resolved.get("required", ())
    required = set(required_list) if isinstance(required_list, list) else set()

    for key, value in values.items():
        if not isinstance(key, str):
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE,
                path,
                expected="string key",
                found=f"{type_name(key)} key {key}",
            )
            continue
        if key in props:
            prop_schema = props[key]
            if isinstance(prop_schema, Mapping):
                yield from _check_value(value, prop_schema, defs, (*path, key))
        elif additional is False:
            if not path:
                yield ParameterProblem(
                    ParameterProblemKind.UNKNOWN_PARAMETER,
                    (key,),
                    known_names=tuple(props),
                )
            else:
                yield ParameterProblem(
                    ParameterProblemKind.WRONG_TYPE,
                    (*path, key),
                    expected="known field",
                    found=f'unknown field "{key}"',
                )
        elif isinstance(additional, Mapping):
            yield from _check_value(value, additional, defs, (*path, key))

    for req_name in required:
        if req_name not in values:
            if not path:
                yield ParameterProblem(ParameterProblemKind.MISSING_PARAMETER, (req_name,))
            else:
                yield ParameterProblem(
                    ParameterProblemKind.WRONG_TYPE,
                    path,
                    expected=f'mapping with required field "{req_name}"',
                    found="mapping",
                )


def _check_value(
    value: object,
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    path: tuple[str | int, ...],
) -> Iterator[ParameterProblem]:
    resolved = _resolve_ref(schema, defs)

    if "anyOf" in resolved and isinstance(resolved["anyOf"], list):
        variants = [item for item in resolved["anyOf"] if isinstance(item, Mapping)]
        if any(not list(_check_value(value, variant, defs, path)) for variant in variants):
            return
        expected = " or ".join(_describe_expected(variant, defs) for variant in variants)
        yield ParameterProblem(
            ParameterProblemKind.WRONG_TYPE,
            path,
            expected=expected or "valid value",
            found=type_name(value),
        )
        return

    if "const" in resolved:
        if value != resolved["const"]:
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE,
                path,
                expected=f'"{resolved["const"]}"',
                found=type_name(value),
            )
        return

    if "enum" in resolved and isinstance(resolved["enum"], list):
        if value not in resolved["enum"]:
            choices = ", ".join(repr(item) for item in resolved["enum"])
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE,
                path,
                expected=f"one of {choices}",
                found=repr(value),
                hidden_found=type_name(value),
            )
        return

    expected_type = resolved.get("type")
    if expected_type == "null":
        if value is not None:
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE, path, expected="null", found=type_name(value)
            )
    elif expected_type == "boolean":
        if not isinstance(value, bool):
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE, path, expected="boolean", found=type_name(value)
            )
    elif expected_type == "integer":
        if type(value) is not int:
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE, path, expected="integer", found=type_name(value)
            )
    elif expected_type == "number":
        if type(value) not in (int, float) or (
            isinstance(value, float) and not math.isfinite(value)
        ):
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE, path, expected="number", found=type_name(value)
            )
    elif expected_type == "string":
        if not isinstance(value, str):
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE, path, expected="string", found=type_name(value)
            )
    elif expected_type == "array":
        if not isinstance(value, list):
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE, path, expected="list", found=type_name(value)
            )
            return
        item_schema = resolved.get("items")
        if isinstance(item_schema, Mapping):
            for index, item in enumerate(value):
                yield from _check_value(item, item_schema, defs, (*path, index))
    elif expected_type == "object":
        if not isinstance(value, Mapping):
            yield ParameterProblem(
                ParameterProblemKind.WRONG_TYPE, path, expected="mapping", found=type_name(value)
            )
            return
        yield from _check_object(value, resolved, defs, path)


def _describe_expected(schema: Mapping[str, Any], defs: Mapping[str, Any]) -> str:
    resolved = _resolve_ref(schema, defs)
    if "const" in resolved:
        return repr(resolved["const"])
    schema_type = resolved.get("type")
    if schema_type == "object":
        return "mapping"
    if schema_type == "array":
        return "list"
    if isinstance(schema_type, str):
        return schema_type
    return "value"
