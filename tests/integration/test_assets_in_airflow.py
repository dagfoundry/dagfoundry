"""Checks on the assets and the schedules that Airflow gets. They need Airflow."""

import json
import runpy
import shutil
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.sdk import Asset
from airflow.sdk.providers_manager_runtime import ProvidersManagerTaskRuntime
from airflow.serialization.serialized_objects import DagSerialization

from dagfoundry import DAGFactory
from dagfoundry.exporters.python import export_pipelines
from dagfoundry.validation.assets import AssetProblems, normalized_uri, read_asset

GOLDEN = Path(__file__).parents[1] / "golden/assets"
DAG_IDS = ("orders", "report", "report_daily", "report_market")
# The rules for these come from providers. Airflow takes any URI with such a scheme without them.
PROVIDER_SCHEMES = frozenset(
    ["bigquery", "ftp", "mariadb", "mysql", "postgres", "postgresql", "s3", "sftp", "snowflake"]
)


def skip_without_provider(uri: str) -> None:
    """Skip a URI whose provider is not installed. CI has only a few, and the lab image has all."""
    scheme = uri.partition(":")[0].lower()
    # Its constructor has no types.
    manager: Any = ProvidersManagerTaskRuntime
    if scheme in PROVIDER_SCHEMES and scheme not in manager().asset_uri_handlers:
        pytest.skip(f"No installed provider has rules for {scheme}.")


@pytest.fixture
def dags(tmp_path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return the DAGs that DAGFactory builds from the golden files, and those of the export."""
    for file in GOLDEN.glob("*.yaml"):
        shutil.copy(file, tmp_path)
    folder = tmp_path / "exported"
    assert not export_pipelines([tmp_path], output_dir=folder).has_errors
    exported = {name: runpy.run_path(str(folder / f"{name}.py"))["dag"] for name in DAG_IDS}
    return dict(DAGFactory(tmp_path).build_all()), exported


def test_the_export_is_stored_like_the_dags_of_the_factory(
    dags: tuple[dict[str, Any], dict[str, Any]],
) -> None:
    def stored(dag: Any) -> Any:
        document = json.loads(json.dumps(DagSerialization.to_dict(dag)["dag"]))
        for name in ("fileloc", "relative_fileloc"):
            document.pop(name, None)
        for task in document["tasks"]:
            task["__var"].pop("cwd", None)
        document["tasks"].sort(key=lambda task: task["__var"]["task_id"])
        return document

    factory, exported = dags
    for name in DAG_IDS:
        assert stored(factory[name]) == stored(exported[name])


def test_each_schedule_has_its_condition_and_its_time(
    dags: tuple[dict[str, Any], dict[str, Any]],
) -> None:
    orders, stock = Asset("orders"), Asset("stock")
    for side in dags:
        kinds = {name: type(side[name].timetable).__name__ for name in DAG_IDS}
        assert kinds == {
            "orders": "CronTriggerTimetable",
            "report": "AssetTriggeredTimetable",
            "report_daily": "AssetOrTimeSchedule",
            "report_market": "AssetAndTimeSchedule",
        }
        report = side["report"].timetable.asset_condition
        assert report == Asset("orders_file", "s3://lake/orders") | (orders & stock)
        assert side["report_daily"].timetable.asset_condition == (orders & stock)
        task = side["orders"].get_task("export_orders")
        assert task.inlets == [orders]
        assert [asset.name for asset in task.outlets] == ["file:///data/orders.csv", "orders_file"]


@pytest.mark.parametrize(
    "uri",
    ["s3://b", "S3://b/k/", "s3://b/k?b=1&a=2#x", "gs://b/k/", "foo:bar", "x-a://B/c/", "http://h"]
    + ["postgresql://h/d//t", "postgres://h:1/d/s/t/", "mysql://h/d/t", "mariadb://me@h/d/t"]
    + [
        "ftp://h",
        "ftp://h/a",
        "sftp://h/a/",
        "snowflake://a/d/s/t",
        "bigquery://p/d/t",
        "file:///a/b",
    ]
    + ["https://h/a?q=&b=1", "foo:", "file:/a/b/", "kafka://h:9092/topic"],
)
def test_airflow_stores_a_uri_as_the_offline_check_expects(uri: str) -> None:
    skip_without_provider(uri)
    problems = AssetProblems()
    read_asset({"name": "a", "uri": uri}, (), problems)
    if not problems.found:
        assert Asset("a", uri).uri == normalized_uri(uri)


@pytest.mark.parametrize(
    "uri",
    ["s3:///k", "postgres://h/d", "postgres:///d/s/t", "mysql://h/d", "ftp:///a", "sftp:///a"]
    + ["snowflake://a/d/t", "bigquery://p/d", "airflow://a", "http://[::1", "x" * 1501, " "],
)
def test_what_airflow_refuses_is_an_offline_error(uri: str) -> None:
    skip_without_provider(uri)
    with pytest.raises(ValueError):
        Asset("a", uri)
    problems = AssetProblems()
    assert read_asset({"name": "a", "uri": uri}, (), problems) is None
    assert problems.found
