"""Checks on immutable values."""

from dataclasses import FrozenInstanceError
from datetime import date

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dagfoundry.core.models import ObjectValue, freeze_value, thaw_value

JSON_VALUES = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False) | st.text(),
    lambda inner: st.lists(inner) | st.dictionaries(st.text(), inner),
    max_leaves=20,
)


@given(JSON_VALUES)
def test_a_frozen_value_is_hashable_and_keeps_its_content(value: object) -> None:
    frozen = freeze_value(value)
    hash(frozen)
    assert thaw_value(frozen) == value


def test_the_order_of_names_does_not_matter_and_the_order_of_a_list_does() -> None:
    assert freeze_value({"b": 1, "a": {"d": 2, "c": 3}}) == freeze_value(
        {"a": {"c": 3, "d": 2}, "b": 1}
    )
    assert freeze_value([1, 2]) != freeze_value([2, 1])


def test_an_empty_list_is_not_an_empty_mapping() -> None:
    assert freeze_value([]) != freeze_value({})


def test_a_frozen_value_does_not_follow_changes_to_the_original() -> None:
    original = {"columns": ["id"]}
    frozen = freeze_value(original)
    original["columns"].append("amount")
    assert frozen == ObjectValue((("columns", ("id",)),))


def test_thawing_gives_a_new_copy_each_time() -> None:
    frozen = freeze_value({"columns": ["id"]})
    first = thaw_value(frozen)
    assert isinstance(first, dict)
    first["columns"].append("amount")
    assert thaw_value(frozen) == {"columns": ["id"]}


def test_other_types_are_refused() -> None:
    with pytest.raises(TypeError, match="type date"):
        freeze_value({"since": date(2026, 1, 1)})


def test_an_object_value_cannot_be_changed() -> None:
    with pytest.raises(FrozenInstanceError):
        ObjectValue(()).fields = ()  # type: ignore[misc]
