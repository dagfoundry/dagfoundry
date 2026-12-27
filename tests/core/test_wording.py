"""Checks on the wording that messages share."""

import pytest

from dagfoundry.core.wording import closest, one_of


@pytest.mark.parametrize(
    ("name", "options", "expected"),
    [
        ("extractt", ["load", "extract"], "extract"),
        ("xyz", ["load", "extract"], None),
        ("extract", [], None),
        # A difference in style alone wins over a name that has as many letters in common.
        ("load-a", ["load-b", "load_a"], "load_a"),
        ("LOAD", ["loads", "load"], "load"),
    ],
)
def test_the_closest_name(name: str, options: list[str], expected: str | None) -> None:
    assert closest(name, iter(options)) == expected


@pytest.mark.parametrize(
    ("names", "text"), [(["a"], "a"), (["a", "b"], "a or b"), (["a", "b", "c"], "a, b or c")]
)
def test_alternatives_are_listed(names: list[str], text: str) -> None:
    assert one_of(names) == text
