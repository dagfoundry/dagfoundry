"""Check a schedule without Airflow or a cron library."""

import re
from collections.abc import Mapping
from datetime import date
from typing import Any

from dagfoundry.core.wording import closest, did_you_mean, one_of

PRESETS = (
    "@once",
    "@continuous",
    "@hourly",
    "@daily",
    "@weekly",
    "@monthly",
    "@quarterly",
    "@yearly",
)

TIMETABLE_PARAMETERS: Mapping[str, frozenset[str]] = {
    "exchange.nyse@1": frozenset(
        {"delay_minutes", "extra_holidays", "extra_working_days", "include_special_closures"}
    ),
    "exchange.nse@1": frozenset({"delay_minutes", "extra_holidays", "extra_working_days"}),
}

_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}", re.ASCII)

# The name and the allowed numbers of each cron field. Sunday is both 0 and 7.
_CRON_FIELDS = (
    ("minute", 0, 59),
    ("hour", 0, 23),
    ("day of month", 1, 31),
    ("month", 1, 12),
    ("day of week", 0, 7),
)
# A number, a range or a star, each with an optional step.
_NUMERIC_PART = re.compile(r"(?:\*|(\d+)(?:-(\d+))?)(?:/(\d+))?", re.ASCII)
# Names such as MON, and extensions such as "L" and "fri#2". Airflow checks these.
_OTHER_PART = re.compile(r"[A-Za-z0-9*?#/-]*[A-Za-z?#][A-Za-z0-9*?#/-]*", re.ASCII)


def schedule_problem(schedule: str) -> tuple[str, str | None] | None:
    """Return the message and suggestion for a schedule that cannot work, or None."""
    if schedule in PRESETS:
        return None
    if schedule.startswith("@"):
        suggestion = did_you_mean(closest(schedule, PRESETS))
        return f'Unknown schedule preset "{schedule}".', suggestion or f"Use {one_of(PRESETS)}."
    fields = schedule.split()
    if len(fields) != len(_CRON_FIELDS):
        return (
            f'"{schedule}" is not a schedule.',
            'Use five cron fields, such as "0 2 * * *", or a preset, such as "@daily".',
        )
    for text, (name, lowest, highest) in zip(fields, _CRON_FIELDS, strict=True):
        if not all(_is_valid_part(part, lowest, highest) for part in text.split(",")):
            return (
                f'"{text}" is not a valid {name} in the schedule "{schedule}".',
                f"Use numbers from {lowest} to {highest}, or *.",
            )
    return None


def _is_valid_part(part: str, lowest: int, highest: int) -> bool:
    numeric = _NUMERIC_PART.fullmatch(part)
    if numeric is None:
        return _OTHER_PART.fullmatch(part) is not None
    first, last, step = numeric.groups()
    in_range = all(lowest <= int(number) <= highest for number in (first, last) if number)
    return in_range and (step is None or int(step) > 0)


def timetable_schedule_problem(
    value: Mapping[Any, object],
) -> tuple[str, str | None] | None:
    """Validate a structured timetable schedule mapping `{uses: ..., with: ...}`."""
    for key in value:
        if key not in ("uses", "with"):
            suggestion = did_you_mean(closest(str(key), ("uses", "with")))
            return f'Unknown schedule field "{key}".', suggestion or 'Use "uses" and "with".'

    uses = value.get("uses")
    if uses is None:
        return 'Missing field "uses" in schedule.', 'Add "uses", such as "exchange.nyse@1".'
    if not isinstance(uses, str):
        return 'Schedule "uses" must be a string.', 'Write e.g. "exchange.nyse@1".'
    if uses not in TIMETABLE_PARAMETERS:
        known = tuple(sorted(TIMETABLE_PARAMETERS))
        suggestion = did_you_mean(closest(uses, known)) or f"Use {one_of(known)}."
        return f'Unknown schedule timetable "{uses}".', suggestion

    params = value.get("with", {})
    if not isinstance(params, Mapping):
        return 'Schedule "with" must be a mapping.', None
    allowed = TIMETABLE_PARAMETERS[uses]
    for name, item in params.items():
        if not isinstance(name, str) or name not in allowed:
            suggestion = (
                did_you_mean(closest(str(name), allowed)) or f"Use {one_of(sorted(allowed))}."
            )
            return f'Unknown schedule parameter "{name}".', suggestion
        if name == "delay_minutes":
            if type(item) is not int or item < 0:
                return 'Schedule parameter "delay_minutes" must be a non-negative integer.', None
        elif name in ("extra_holidays", "extra_working_days"):
            if not isinstance(item, list):
                return f'Schedule parameter "{name}" must be a list of ISO dates.', None
            for entry in item:
                if not _is_iso_date(entry):
                    return (
                        f'Invalid date "{entry}" in schedule parameter "{name}".',
                        'Write dates like "2026-07-06".',
                    )
        elif name == "include_special_closures" and not isinstance(item, bool):
            return 'Schedule parameter "include_special_closures" must be a boolean.', None
    return None


def _is_iso_date(value: object) -> bool:
    if isinstance(value, date):
        return True
    if not isinstance(value, str) or not _ISO_DATE.fullmatch(value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True
