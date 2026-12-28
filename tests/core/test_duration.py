"""Checks on reading and writing durations."""

from datetime import timedelta

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dagfoundry.core.duration import format_duration, parse_duration


@pytest.mark.parametrize(
    ("texts", "duration", "canonical"),
    [
        (["5m", "300s", "PT5M", "PT300S", "0h5m"], timedelta(minutes=5), "5m"),
        (["1h30m", "90m", "PT1H30M", "PT90M"], timedelta(hours=1, minutes=30), "1h30m"),
        (["1w1d", "8d", "P1W1D", "P8D", "P7DT24H"], timedelta(days=8), "8d"),
        (["1w2d3h4m5s", "P1W2DT3H4M5S"], timedelta(9, 5, 0, 0, 4, 3), "9d3h4m5s"),
        (["0s", "0m", "PT0S"], timedelta(0), "0s"),
    ],
)
def test_the_same_duration_has_one_canonical_form(
    texts: list[str], duration: timedelta, canonical: str
) -> None:
    assert [parse_duration(text) for text in texts] == [duration] * len(texts)
    assert format_duration(duration) == canonical


@pytest.mark.parametrize(
    "text",
    ["", "5", "5 m", "5M", "m", "30m1h", "1.5h", "-5m", "5m\n", "\u0665m", "1:30"]
    + ["P", "PT", "P1DT", "PT5", "P1M", "P1Y", "pt5m", "PT1H 5m", "P1H"],
)
def test_other_texts_are_no_duration(text: str) -> None:
    assert parse_duration(text) is None


@pytest.mark.parametrize("text", ["9999999999d", "1" * 5000 + "s"])
def test_a_duration_that_python_cannot_hold_is_an_overflow(text: str) -> None:
    with pytest.raises(OverflowError):
        parse_duration(text)


@given(st.integers(min_value=0, max_value=36500 * 86400))
def test_what_is_written_can_be_read_back(seconds: int) -> None:
    duration = timedelta(seconds=seconds)
    assert parse_duration(format_duration(duration)) == duration
