"""Checks on assets, conditions on them and schedules that use them."""

import pytest

from dagfoundry.core.models import AssetCondition, AssetSchedule, AssetSpec, ScheduleSpec
from dagfoundry.core.models import freeze_mapping as freeze
from dagfoundry.validation.assets import AssetProblems, normalized_uri, read_asset, read_condition
from dagfoundry.validation.schedule import is_asset_schedule, read_asset_schedule

A, B, C = (AssetSpec(name, name) for name in "abc")


def problems_of(value: object) -> list[str]:
    problems = AssetProblems()
    assert (read_asset(value, (), problems) is None) == bool(problems.found)
    return [message for _, _, message, _ in problems.found]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("a", A),
        (["b", "a"], AssetCondition("all", (A, B))),
        ({"all": ["b", "a", "b"]}, AssetCondition("all", (A, B))),
        ({"any": ["a"]}, A),
        ({"any": [["c", "b"], "a"]}, AssetCondition("any", (A, AssetCondition("all", (B, C))))),
        ({"name": "a", "uri": "s3://b/k"}, AssetSpec("a", "s3://b/k")),
    ],
)
def test_the_order_and_the_way_to_write_a_condition_have_no_meaning(
    value: object, expected: object
) -> None:
    problems = AssetProblems()
    assert read_condition(value, (), problems) == expected
    assert problems.found == []


@pytest.mark.parametrize(
    "value", [{}, {"any": []}, {"any": "a"}, {"any": ["a"], "all": ["b"]}, {"ayn": ["a"]}, [], None]
)
def test_a_condition_that_means_nothing_is_a_problem(value: object) -> None:
    problems = AssetProblems()
    assert read_condition(value, (), problems) is None
    assert len(problems.found) == 1


@pytest.mark.parametrize(
    "text",
    ["orders", "Orders of the day", "a/b", "foo:bar", "s3://b", "file:///a", "gs://b/k", "x-a://b"]
    + [
        "ftp://h",
        "postgres://h/d//t",
        "mysql://h:1/d/t",
        "snowflake://a/d/s/t/",
        "bigquery://p/d/t",
    ],
)
def test_a_name_or_a_whole_uri_is_an_asset(text: str) -> None:
    assert problems_of(text) == []


@pytest.mark.parametrize(
    "text",
    ["", "  ", "x" * 1501, "context", "{{ ds }}", "s3://", "s3:orders", "s3://a b", "http://[::1"]
    + ["http://h:port/a", "airflow://a", "file://", "ftp:///a", "postgres://h/d/t", "mysql://h/d"]
    + ["mysql://h//t", "snowflake://a/d/t", "bigquery://p/d", "1s://a", "s3://:1/k"],
)
def test_a_malformed_asset_is_a_problem(text: str) -> None:
    assert len(problems_of(text)) == 1


def test_a_password_is_a_problem_and_is_not_repeated() -> None:
    (message,) = problems_of({"name": "a", "uri": "mysql://me:hunter2@h/d/t"})
    assert "password" in message
    assert "hunter2" not in message


@pytest.mark.parametrize(
    ("one", "other"),
    [
        ("S3://b/k/", "s3://b/k"),
        ("postgresql://h/d//t", "postgres://h:5432/d/default/t"),
        ("mariadb://h/d/t", "mysql://h:3306/d/t"),
        ("gs://b/k?b=1&a=2#top", "gs://b/k?a=2&b=1"),
    ],
)
def test_two_ways_to_write_a_uri_are_equal(one: str, other: str) -> None:
    assert normalized_uri(one) == normalized_uri(other) == other


def test_a_schedule_on_assets_can_have_a_time() -> None:
    problems = AssetProblems()
    timetable = {"uses": "exchange.nyse@1", "with": {"delay_minutes": 5}}
    assert read_asset_schedule({"assets": "a"}, problems) == AssetSchedule(A)
    assert read_asset_schedule({"assets": "a", "or_time": "@daily"}, problems) == AssetSchedule(
        A, "@daily", "or"
    )
    assert read_asset_schedule({"assets": "a", "and_time": timetable}, problems) == AssetSchedule(
        A, ScheduleSpec("exchange.nyse@1", freeze({"delay_minutes": 5})), "and"
    )
    assert problems.found == []


@pytest.mark.parametrize(
    "value",
    [
        {"or_time": "@daily"},
        {"asets": "a"},
        {"assets": "a", "or_time": "@continuous"},
        {"assets": "a", "or_time": "0 25 * * *"},
        {"assets": "a", "and_time": None},
        {"assets": "a", "and_time": {"uses": "exchange.lse@1"}},
        {"assets": "a", "or_time": "@daily", "and_time": "@daily"},
    ],
)
def test_a_wrong_schedule_on_assets_has_one_problem(value: dict[str, object]) -> None:
    problems = AssetProblems()
    assert is_asset_schedule(value)
    assert read_asset_schedule(value, problems) is None
    assert len(problems.found) == 1
