"""Words and phrases that the messages of different checks share."""

import difflib
from collections.abc import Iterable
from datetime import date, datetime
from functools import lru_cache

# The first match wins: bool is a subclass of int, and datetime of date.
_TYPE_NAMES: tuple[tuple[type, str], ...] = (
    (type(None), "null"),
    (bool, "boolean"),
    (int, "integer"),
    (float, "number"),
    (str, "string"),
    (dict, "mapping"),
    (list, "list"),
    (datetime, "date and time"),
    (date, "date"),
)


def type_name(value: object) -> str:
    """Name the type of a value the way a YAML author would."""
    for python_type, name in _TYPE_NAMES:
        if isinstance(value, python_type):
            return name
    return type(value).__name__


def with_article(noun: str) -> str:
    """Put "a" or "an" before a type name. Null needs neither."""
    if noun == "null":
        return noun
    return f"an {noun}" if noun[0] in "aeiou" else f"a {noun}"


def one_of(names: Iterable[str]) -> str:
    """List some alternatives, as in "a, b or c"."""
    *others, last = names
    return f"{', '.join(others)} or {last}" if others else last


def closest(name: str, options: Iterable[str]) -> str | None:
    """Return the option that a misspelled name most likely meant, if any is close."""
    return _closest(name, tuple(options))


# One wrong name can appear many times in a file, and comparing it with every option is slow.
@lru_cache
def _closest(name: str, options: tuple[str, ...]) -> str | None:
    for option in options:
        if _without_style(option) == _without_style(name):
            return option
    return next(iter(difflib.get_close_matches(name, options, n=1)), None)


def _without_style(name: str) -> str:
    return name.casefold().replace("-", "_")


def did_you_mean(option: str | None) -> str | None:
    """Turn the result of `closest` into a suggestion."""
    return None if option is None else f'Did you mean "{option}"?'
