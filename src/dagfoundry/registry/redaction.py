"""Decide which values a report must not show, and take them out of it."""

import re
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from typing import Any

from dagfoundry.core.diagnostics import LogicalPath
from dagfoundry.registry.etl import sensitive_arguments

# Shown in place of a value that can be a password.
HIDDEN = "(hidden)"
HIDDEN_CHANGED = "(hidden, changed)"

# Airflow 3.4.1 hides the values of the names that contain one of these in its own UI and logs.
SENSITIVE_NAMES = (
    "access_key",
    "api_key",
    "apikey",
    "auth_header",
    "authorization",
    "bearer",
    "connection_string",
    "dsn",
    "keyfile_dict",
    "passphrase",
    "passwd",
    "password",
    "private_key",
    "proxies",
    "proxy",
    "secret",
    "service_account",
    "service_key",
    "token",
    "webhook_url",
)
# It hides the values of these too, but not of a longer name such as kube_config_path.
SENSITIVE_WHOLE_NAMES = frozenset(
    {
        "app_key",
        "certificate",
        "credential",
        "keytab",
        "kube_config",
        "oauth",
        "routing_key",
        "thumbprint",
        "write_key",
    }
)
_NOT_IN_WORD = re.compile(r"\W")
_WORD_START = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")


@dataclass(frozen=True)
class Redaction:
    """What a project hides: values by name, and the arguments that a catalog marks.

    `patterns` come on top of the names that Airflow hides. `schemas` holds the arguments schema of each
    container operation by its reference.
    """

    patterns: tuple[str, ...] = ()
    schemas: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)

    def hides(self, name: object) -> bool:
        """Say whether the value of a name must not be shown."""
        forms = _forms(str(name))
        return any(
            form in SENSITIVE_WHOLE_NAMES
            or any(part in form for part in SENSITIVE_NAMES)
            or any(
                fnmatchcase(form, pattern.lower().replace("-", "_")) for pattern in self.patterns
            )
            for form in forms
        )

    def find_named(self, value: object) -> Iterator[LogicalPath]:
        """Yield the path of each value inside a JSON value that its name says to hide."""
        if isinstance(value, dict):
            # Kubernetes writes an environment variable as {name: DB_PASSWORD, value: ...}.
            is_labelled = isinstance(value.get("name"), str) and self.hides(value["name"])
            for name, item in value.items():
                if self.hides(name) or (is_labelled and name == "value"):
                    yield (name,)
                else:
                    yield from ((name, *path) for path in self.find_named(item))
        elif isinstance(value, list):
            for index, item in enumerate(value):
                yield from ((index, *path) for path in self.find_named(item))

    def find_marked(self, uses: str, arguments: object) -> Iterator[LogicalPath]:
        """Yield the path of each argument that the catalog entry of an operation marks."""
        if uses in self.schemas:
            yield from sensitive_arguments(arguments, self.schemas[uses])


def _forms(name: str) -> tuple[str, ...]:
    """Write a name in the ways to look for: X-Api-Key and privateKey as x_api_key, private_key."""
    lower = name.lower()
    return (
        lower,
        _NOT_IN_WORD.sub("_", lower),
        _NOT_IN_WORD.sub("_", _WORD_START.sub("_", name).lower()),
    )


def redact(before: Any, after: Any, hidden: Collection[LogicalPath]) -> tuple[Any, Any]:
    """Copy the two sides of a change without the values at some paths.

    The second side still says which of them changed.
    """
    if () in hidden:
        if before is None or after is None or strict_equal(before, after):
            return None if before is None else HIDDEN, None if after is None else HIDDEN
        return HIDDEN, HIDDEN_CHANGED
    inner: dict[str | int, set[LogicalPath]] = {}
    for first, *rest in hidden:
        inner.setdefault(first, set()).add(tuple(rest))
    if not inner:
        return before, after
    sides = tuple(
        side.copy() if isinstance(side, dict | list) else side for side in (before, after)
    )
    name: Any  # A key of a mapping or an index of a list.
    for name, paths in inner.items():
        shown = redact(_part(before, name), _part(after, name), paths)
        for side, value in zip(sides, shown, strict=True):
            if _has(side, name):
                side[name] = value
    return sides[0], sides[1]


def _has(value: object, name: object) -> bool:
    if isinstance(value, dict):
        return name in value
    return isinstance(value, list) and isinstance(name, int) and name < len(value)


def _part(value: Any, name: Any) -> Any:
    return value[name] if _has(value, name) else None


def strict_equal(left: Any, right: Any) -> bool:
    """Compare JSON values strictly so `1`, `1.0`, and `True` are not treated as equal."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(strict_equal(left[k], right[k]) for k in left)
    if isinstance(left, list):
        return len(left) == len(right) and all(
            strict_equal(a, b) for a, b in zip(left, right, strict=True)
        )
    return bool(left == right)
