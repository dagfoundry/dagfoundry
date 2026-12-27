"""Check a schedule without Airflow or a cron library."""

import re

from dagfoundry.core.wording import closest, did_you_mean

PRESETS = ("@once", "@hourly", "@daily", "@weekly", "@monthly", "@quarterly", "@yearly")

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
        return f'Unknown schedule preset "{schedule}".', suggestion or f"Use {_listed(PRESETS)}."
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


def _listed(names: tuple[str, ...]) -> str:
    return f"{', '.join(names[:-1])} or {names[-1]}"
