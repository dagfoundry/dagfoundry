"""Name the kind of each change in a plan, so that a check can refuse the risky ones."""

from collections.abc import Callable, Iterator, Mapping
from datetime import datetime
from enum import StrEnum
from typing import Any, TypeVar

_T = TypeVar("_T")


class ChangeClass(StrEnum):
    """What kind of change this is. The names are stable, because CI jobs refer to them."""

    REMOVED_DAG = "removed-dag"
    RENAMED_DAG = "renamed-dag"
    RENAMED_TASK = "renamed-task"
    CHANGED_SCHEDULE = "changed-schedule"
    CATCHUP_ENABLED = "catchup-enabled"
    EARLIER_START_DATE = "earlier-start-date"
    CHANGED_OPERATOR = "changed-operator"
    FEWER_RETRIES = "fewer-retries"
    REMOVED_TIMEOUT = "removed-timeout"
    # The rest is reported, but is not a risk by itself.
    REMOVED_TASK = "removed-task"
    ADDED_DAG = "added-dag"
    ADDED_TASK = "added-task"
    OTHER = "other"

    @property
    def is_risk(self) -> bool:
        return self not in _NO_RISK


_NO_RISK = frozenset(
    {
        ChangeClass.REMOVED_TASK,
        ChangeClass.ADDED_DAG,
        ChangeClass.ADDED_TASK,
        ChangeClass.OTHER,
    }
)


def classify_setting(name: str, before: Any, after: Any) -> ChangeClass:
    """Classify a change of a DAG or task setting. None means that the setting is not set."""
    match name:
        case "schedule" | "timetable" | "timezone":
            return ChangeClass.CHANGED_SCHEDULE
        case "catchup" if after is True and before is not True:
            return ChangeClass.CATCHUP_ENABLED
        case "start_date" if _is_earlier(after, before):
            return ChangeClass.EARLIER_START_DATE
        case "retries" if _is_fewer(after, before):
            return ChangeClass.FEWER_RETRIES
        case "execution_timeout" | "dagrun_timeout" if before is not None and after is None:
            return ChangeClass.REMOVED_TIMEOUT
    return ChangeClass.OTHER


def _is_fewer(after: Any, before: Any) -> bool:
    # Without a number Airflow uses the default of the installation, which is 0 unless changed.
    return type(before) is int and type(after) in (int, type(None)) and (after or 0) < before


def _is_earlier(after: Any, before: Any) -> bool:
    new, old = _moment(after), _moment(before)
    # Two dates of which only one has a time zone cannot be compared.
    if new is None or old is None or (new.tzinfo is None) != (old.tzinfo is None):
        return False
    return new < old


def _moment(value: Any) -> datetime | None:
    """Read a date as a plan writes it. Return None for anything else, such as `2 days ago`."""
    if isinstance(value, Mapping):
        value = value.get("$date")
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def find_renames(base: Mapping[str, str], proposed: Mapping[str, str]) -> dict[str, str]:
    """Return the new ID of each entry that only changed its ID.

    Each mapping gives the content by ID, without the ID. An ID in both was not renamed. If two
    entries have the same content, nothing says which one became which, so neither is a rename.
    """
    old = _only_one_with(base, proposed)
    new = _only_one_with(proposed, base)
    return {name: new[content] for content, name in sorted(old.items()) if content in new}


def _only_one_with(side: Mapping[str, str], other: Mapping[str, str]) -> dict[str, str]:
    names: dict[str, list[str]] = {}
    for name, content in side.items():
        if name not in other:
            names.setdefault(content, []).append(name)
    return {content: found[0] for content, found in names.items() if len(found) == 1}


def find_task_renames(
    base: Mapping[str, _T],
    proposed: Mapping[str, _T],
    describe: Callable[[_T, Mapping[str, str]], str],
) -> dict[str, str]:
    """Return the new ID of each task that only changed its ID, also if tasks it needs did too.

    `describe` returns the content of a task, with the given renames applied to what it needs.
    """
    new = {name: describe(task, {}) for name, task in proposed.items() if name not in base}
    gone = [name for name in base if name not in proposed]
    renames: dict[str, str] = {}
    # Each round can find the tasks that need one from the round before.
    for _ in gone if new else ():
        found = find_renames({name: describe(base[name], renames) for name in gone}, new)
        if found == renames:
            break
        renames = found
    return renames


def count_classes(classes: Iterator[ChangeClass]) -> dict[ChangeClass, int]:
    """Count the changes of each class, in the order in which the classes are defined."""
    found = list(classes)
    return {item: found.count(item) for item in ChangeClass if item in found}
