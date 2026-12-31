"""Checks on what is sensitive, and on taking it out of the two sides of a change."""

from typing import Any

import pytest

from dagfoundry.registry.redaction import Redaction, redact

# What Pydantic writes for a model with SecretStr fields.
SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "user": {"type": "string"},
        "pin": {"type": "string", "format": "password", "writeOnly": True},
        "backup_pin": {
            "anyOf": [
                {"type": "string", "format": "password", "writeOnly": True},
                {"type": "null"},
            ]
        },
        "login": {"$ref": "#/$defs/Login"},
        "logins": {"type": "array", "items": {"$ref": "#/$defs/Login"}},
        "whole": {"$ref": "#/$defs/Plain", "writeOnly": True},
        "extra": {"type": "object", "additionalProperties": {"format": "password"}},
    },
    "$defs": {
        "Login": {"type": "object", "properties": {"pin": {"writeOnly": True}, "id": {}}},
        "Plain": {"type": "object", "properties": {"a": {}}},
    },
}


@pytest.mark.parametrize(
    "name",
    ["password", "DB_PASSWORD", "X-Api-Key", "apiKey", "privateKey", "APIToken", "dsn", "oauth"],
)
def test_the_names_that_airflow_hides_are_sensitive(name: str) -> None:
    assert Redaction().hides(name)


@pytest.mark.parametrize("name", ["table", "command", "key", "kube_config_path", "partition", 1])
def test_other_names_are_not_sensitive(name: object) -> None:
    assert not Redaction().hides(name)


def test_a_project_adds_names_and_patterns() -> None:
    rules = Redaction(("customer_id", "*_DB", "home-phone"))
    assert rules.hides("Customer-ID") and rules.hides("orders_db") and rules.hides("password")
    assert rules.hides("home_phone") and rules.hides("home-phone")
    # A name without a star is the whole name.
    assert not rules.hides("customer_ids")


def test_sensitive_names_are_found_at_any_depth() -> None:
    value = {
        "auth": {"password": "x", "user": "u"},
        "steps": [{"id": 1}, {"token": {"a": 1}}],
        "env_vars": [{"name": "DB_PASSWORD", "value": "x"}, {"name": "MODE", "value": "y"}],
    }
    assert set(Redaction().find_named(value)) == {
        ("auth", "password"),
        ("steps", 1, "token"),
        ("env_vars", 0, "value"),
    }


def test_the_arguments_that_a_catalog_marks_are_found() -> None:
    rules = Redaction(schemas={"acme.login@1": SCHEMA})
    arguments = {
        "user": "u",
        "pin": "1",
        "backup_pin": "2",
        "login": {"pin": "3", "id": 1},
        "logins": [{"id": 2}, {"pin": "4"}],
        "whole": {"a": 5},
        "extra": {"any": "6"},
        "unknown": 7,
    }
    assert set(rules.find_marked("acme.login@1", arguments)) == {
        ("pin",),
        ("backup_pin",),
        ("login", "pin"),
        ("logins", 1, "pin"),
        ("whole",),
        ("extra", "any"),
    }
    assert not list(rules.find_marked("acme.other@1", arguments))


def test_a_change_shows_which_hidden_values_differ_and_leaves_the_input_alone() -> None:
    before = {"a": 1, "same": "s", "new": "s", "gone": "s", "in": [{"p": "s"}]}
    after = {"a": 2, "same": "s", "new": "t", "added": "t", "in": [{"p": "t"}, {"p": "t"}]}
    paths = {("same",), ("new",), ("gone",), ("added",), ("in", 0, "p"), ("in", 1, "p")}
    assert redact(before, after, paths) == (
        {"a": 1, "same": "(hidden)", "new": "(hidden)", "gone": "(hidden)",
         "in": [{"p": "(hidden)"}]},
        {"a": 2, "same": "(hidden)", "new": "(hidden, changed)", "added": "(hidden)",
         "in": [{"p": "(hidden, changed)"}, {"p": "(hidden)"}]},
    )  # fmt: skip
    assert before["in"] == [{"p": "s"}]


def test_null_is_shown_because_it_holds_nothing() -> None:
    assert redact({"p": None}, {"p": "s"}, {("p",)}) == ({"p": None}, {"p": "(hidden)"})
    assert redact("s", None, {()}) == ("(hidden)", None)
