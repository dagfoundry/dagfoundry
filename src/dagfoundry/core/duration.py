"""Read and write durations in the two forms that Airflow's own YAML format accepts."""

import re
from datetime import timedelta

# Airflow adds a delay to the current time, which fails past the year 9999.
MAX_DURATION = timedelta(days=36500)

_SHORT = re.compile(
    r"(?=\d)(?:(?P<weeks>\d+)w)?(?:(?P<days>\d+)d)?(?:(?P<hours>\d+)h)?"
    r"(?:(?P<minutes>\d+)m)?(?:(?P<seconds>\d+)s)?",
    re.ASCII,
)
# ISO 8601 without years and months, whose length depends on the date.
_ISO = re.compile(
    r"P(?=[\dT])(?:(?P<weeks>\d+)W)?(?:(?P<days>\d+)D)?"
    r"(?:T(?=\d)(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?(?:(?P<seconds>\d+)S)?)?",
    re.ASCII,
)

# The same two forms for JSON Schema, whose patterns have no named groups.
DURATION_PATTERN = (
    "^(?:" + "|".join(re.sub(r"\?P<\w+>", "?:", form.pattern) for form in (_SHORT, _ISO)) + ")$"
)


def parse_duration(text: str) -> timedelta | None:
    """Read a duration such as "1h30m" or "PT1H30M". Return None if the text is not one.

    Raise OverflowError if it is longer than Python can hold.
    """
    match = _SHORT.fullmatch(text) or _ISO.fullmatch(text)
    if match is None:
        return None
    if any(len(number or "") > 18 for number in match.groups()):
        raise OverflowError("The duration is too long.")
    return timedelta(**{unit: int(number or 0) for unit, number in match.groupdict().items()})


def duration_parts(duration: timedelta) -> dict[str, int]:
    """Split a duration into days, hours, minutes and seconds, without the ones that are zero."""
    minutes, seconds = divmod(duration.seconds, 60)
    hours, minutes = divmod(minutes, 60)
    parts = {"days": duration.days, "hours": hours, "minutes": minutes, "seconds": seconds}
    return {unit: number for unit, number in parts.items() if number}


def format_duration(duration: timedelta) -> str:
    """Write a duration in its one canonical form, such as "1h30m"."""
    parts = duration_parts(duration)
    return "".join(f"{number}{unit[0]}" for unit, number in parts.items()) or "0s"
