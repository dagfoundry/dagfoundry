"""Read assets and conditions on them, and check their names and URIs without Airflow."""

import re
import urllib.parse
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from dagfoundry.core.diagnostics import LogicalPath
from dagfoundry.core.models import AssetCondition, AssetSpec, asset_order
from dagfoundry.core.wording import closest, did_you_mean, type_name, with_article

HOW_TO_WRITE = "Write a name, a URI, or {name: orders, uri: s3://lake/orders}."

_MAX_LENGTH = 1500
_FIELDS = ("name", "uri")
_CONDITIONS = ("all", "any")
_URI = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:.*", re.ASCII | re.DOTALL)


@dataclass(frozen=True)
class _UriRule:
    """What the Airflow provider for a scheme asks of a URI."""

    example: str
    # How many names the path has. None is any number of them.
    names: int | None = None
    needs_host: bool = True
    port: int | None = None
    # The scheme that Airflow writes in its place.
    scheme: str | None = None


# From the `asset-uris` of the providers. tests/integration/test_assets_in_airflow.py compares the
# results with those of Airflow.
_URI_RULES = {
    "bigquery": _UriRule("bigquery://project/dataset/table", names=2),
    "file": _UriRule("file:///data/orders.csv", needs_host=False),
    "ftp": _UriRule("ftp://host/orders.csv", port=21),
    "mariadb": _UriRule("mariadb://host/database/table", names=2, port=3306, scheme="mysql"),
    "mysql": _UriRule("mysql://host/database/table", names=2, port=3306),
    "postgres": _UriRule("postgres://host/database/schema/table", names=3, port=5432),
    "postgresql": _UriRule(
        "postgresql://host/database/schema/table", names=3, port=5432, scheme="postgres"
    ),
    "s3": _UriRule("s3://bucket/orders"),
    "sftp": _UriRule("sftp://host/orders.csv", port=22),
    "snowflake": _UriRule("snowflake://account/database/schema/table", names=3),
}


@dataclass
class AssetProblems:
    """Collects each problem with its place, its message and a suggestion."""

    found: list[tuple[LogicalPath, object, str, str | None]] = field(default_factory=list)

    def add(self, path: LogicalPath, value: object, message: str, suggestion: str | None) -> None:
        self.found.append((path, value, message, suggestion))


def read_asset(value: object, path: LogicalPath, problems: AssetProblems) -> AssetSpec | None:
    """Read an asset, which is a text or a mapping with a name and a URI."""
    if isinstance(value, str):
        # Airflow uses a single text as the name and as the URI.
        problem = _name_problem(value) or (_uri_problem(value) if _looks_like_uri(value) else None)
        if problem:
            problems.add(path, value, *problem)
            return None
        return AssetSpec(value, value)
    if not isinstance(value, dict):
        found = with_article(type_name(value))
        problems.add(path, value, f"Expected an asset, found {found}.", HOW_TO_WRITE)
        return None
    count = len(problems.found)
    for key in value:
        if key not in _FIELDS:
            suggestion = did_you_mean(closest(str(key), _FIELDS)) or 'Use "name" and "uri".'
            problems.add((*path, key), value, f'Unknown field "{key}" in an asset.', suggestion)
    texts: dict[str, str] = {}
    checks: Mapping[str, Callable[[str], tuple[str, str | None] | None]] = {
        "name": _name_problem,
        "uri": _uri_problem,
    }
    for key, check in checks.items():
        if key not in value:
            # The unknown field above can be a misspelling of this one.
            if not any(closest(str(other), _FIELDS) == key for other in value.keys() - {*_FIELDS}):
                problems.add(path, value, f'The asset has no "{key}".', HOW_TO_WRITE)
            continue
        text = value[key]
        if not isinstance(text, str):
            found = with_article(type_name(text))
            problems.add((*path, key), text, f"Expected a string, found {found}.", None)
        elif problem := check(text):
            problems.add((*path, key), text, *problem)
        else:
            texts[key] = text
    return AssetSpec(**texts) if len(problems.found) == count else None


def read_condition(
    value: object, path: LogicalPath, problems: AssetProblems
) -> AssetSpec | AssetCondition | None:
    """Read an asset, a list that needs all of its assets, or a mapping with `all` or `any`."""
    kind, items, place = "all", value, path
    if isinstance(value, dict) and not value.keys() & {*_FIELDS}:
        options = [key for key in value if key in _CONDITIONS]
        if len(value) != 1 or not options:
            unknown = next((key for key in value if key not in _CONDITIONS), None)
            hint = did_you_mean(closest(str(unknown), _CONDITIONS)) if unknown else None
            how = "Write {any: [orders, stock]} or {all: [orders, stock]}."
            problems.add(path, value, "This is not a condition on assets.", hint or how)
            return None
        kind = options[0]
        items, place = value[kind], (*path, kind)
        if not isinstance(items, list):
            found = with_article(type_name(items))
            problems.add(place, items, f"Expected a list of assets, found {found}.", None)
            return None
    if not isinstance(items, list):
        return read_asset(value, path, problems)
    if not items:
        problems.add(place, items, "The list of assets is empty.", "Add an asset.")
        return None
    parts = [read_condition(item, (*place, index), problems) for index, item in enumerate(items)]
    valid = {part for part in parts if part is not None}
    if len(valid) == 1:
        return valid.pop()
    return AssetCondition(kind, tuple(sorted(valid, key=asset_order)))


def read_assets(value: object, problems: AssetProblems) -> list[AssetSpec]:
    """Read the list of assets that a task reads or produces."""
    if not isinstance(value, list):
        hint = f"Write [{value}]." if isinstance(value, str) else None
        found = with_article(type_name(value))
        problems.add((), value, f"Expected a list of assets, found {found}.", hint)
        return []
    assets = [read_asset(item, (index,), problems) for index, item in enumerate(value)]
    return [asset for asset in assets if asset is not None]


def normalized_uri(text: str) -> str:
    """Return a checked URI as Airflow stores it, so that two ways to write it are equal."""
    parts = urllib.parse.urlsplit(text)
    scheme = parts.scheme.lower()
    if not scheme or scheme.startswith("x-"):
        return text
    rule = _URI_RULES.get(scheme)
    netloc, path = parts.netloc, parts.path.rstrip("/") or "/"
    if rule is not None:
        if rule.port is not None and parts.port is None:
            netloc = f"{netloc.rstrip(':')}:{rule.port}"
        if (rule.scheme or scheme) == "postgres":
            _, database, schema, table = path.split("/")
            path = f"/{database}/{schema or 'default'}/{table}"
        scheme = rule.scheme or scheme
    query = urllib.parse.urlencode(sorted(urllib.parse.parse_qsl(parts.query)))
    return urllib.parse.urlunsplit((scheme, netloc, path, query, ""))


def _looks_like_uri(text: str) -> bool:
    """Say whether a text that can also be a name is meant as a URI."""
    return (
        "://" in text or text.partition(":")[0].lower() in {*_URI_RULES, "airflow"} and ":" in text
    )


def _name_problem(text: str) -> tuple[str, str | None] | None:
    if not text.strip():
        return "The name of the asset is empty.", "Write a name."
    if len(text) > _MAX_LENGTH:
        return f"The asset is longer than {_MAX_LENGTH} characters.", "Shorten it."
    if "{{" in text or "{%" in text:
        return "Airflow does not fill in a template in an asset.", "Write the text itself."
    if text in ("self", "context"):
        return f'Airflow does not accept "{text}" as the name of an asset.', "Use another name."
    return None


def _uri_problem(text: str) -> tuple[str, str | None] | None:
    if len(text) > _MAX_LENGTH or "{{" in text or "{%" in text:
        return _name_problem(text)
    how = 'Write it like "s3://bucket/orders".'
    if not _URI.fullmatch(text) or re.search(r"\s", text):
        return f'"{text}" is not a URI.', how
    try:
        parts = urllib.parse.urlsplit(text)
        has_password, port = parts.password is not None, parts.port
    except ValueError:
        return f'"{text}" is not a URI.', how
    if has_password:
        # The message does not repeat the URI, because a report must not show the password.
        return "The URI of the asset has a password in it.", "Keep it in an Airflow connection."
    scheme = parts.scheme.lower()
    if scheme == "airflow":
        return 'Airflow keeps the scheme "airflow" for itself.', "Use another scheme."
    rule = _URI_RULES.get(scheme)
    if rule is None:
        return None if port is None or parts.hostname else (f'"{text}" is not a URI.', how)
    names = (parts.path.rstrip("/") or "/").split("/")[1:]
    has_host = bool(parts.hostname) or not rule.needs_host
    # A schema of Postgres can be empty, which stands for the default one.
    may_be_empty = 1 if rule.port == 5432 else None
    has_names = rule.names is None or (
        len(names) == rule.names
        and all(name or index == may_be_empty for index, name in enumerate(names))
    )
    has_path = rule.needs_host or parts.path.strip("/") != ""
    if has_host and has_names and has_path and "//" in text:
        return None
    return f'"{text}" is not a complete {scheme} URI.', f'Write it like "{rule.example}".'
