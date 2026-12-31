"""Checks that Airflow passes the outputs that the plan shows. They need Airflow."""

import json
import runpy
import shutil
import sys
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.sdk import XComArg
from airflow.serialization.serialized_objects import DagSerialization

from dagfoundry import DAGFactory
from dagfoundry.airflow.operators import DagBuildError
from dagfoundry.exporters.python import export_pipelines

GOLDEN = Path(__file__).parents[1] / "golden/output_references"
JOBS = """\
from airflow.sdk import BaseOperator


def extract():
    return {"count": 2, "rows": [1, 5]}


def load(everything, count, batches, period):
    return str(sum(batches[0]["rows"]))


class Report(BaseOperator):
    template_fields = ("sections", "heading")

    def __init__(self, *, sections, title=None, heading=None, **kwargs):
        super().__init__(**kwargs)
        self.heading = f"# {heading}"
        self.sections = sections
        self.title = title
"""


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    shutil.copy(GOLDEN / "pipeline.yaml", tmp_path)
    shutil.copy(GOLDEN / "dagfoundry.yaml", tmp_path)
    (tmp_path / "passing_jobs.py").write_text(JOBS, encoding="utf-8")
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.delitem(sys.modules, "passing_jobs", raising=False)
    return tmp_path


def stored(dag: Any) -> Any:
    document = json.loads(json.dumps(DagSerialization.to_dict(dag)["dag"]))
    del document["fileloc"]
    document["tasks"] = {task["__var"]["task_id"]: task for task in document["tasks"]}
    return document


def test_airflow_has_the_edges_and_lookups_of_the_plan(project: Path) -> None:
    assert not export_pipelines([project], output_dir=project / "exported").has_errors
    built = DAGFactory(project).build_all()["passing"]
    exported = runpy.run_path(str(project / "exported/passing.py"))["dag"]
    (planned,) = json.loads((GOLDEN / "plan.json").read_text(encoding="utf-8"))["pipelines"]
    dag: Any
    for dag in (built, exported):
        assert {task.task_id: sorted(task.upstream_task_ids) for task in dag.tasks} == {
            task["task_id"]: task["dependencies"] for task in planned["tasks"]
        }
        arguments = dag.get_task("warehouse.load").op_kwargs
        extract = dag.get_task("extract")
        assert arguments["everything"] == XComArg(extract)
        assert arguments["count"] == XComArg(extract, "count")
        assert arguments["batches"] == [{"rows": XComArg(extract, "rows")}, "plain"]
        assert arguments["period"] == {"from": "extract", "to": "2026-02-01"}
        # Airflow keeps the named outputs only when it is told to.
        assert extract.multiple_outputs
        assert not dag.get_task("warehouse.load").multiple_outputs
    assert stored(exported) == stored(built)


def test_an_output_in_a_field_that_airflow_does_not_fill_in_is_an_error(project: Path) -> None:
    def build(argument: str) -> Any:
        (project / "pipeline.yaml").write_text(
            f"""\
version: 1
pipeline: {{name: passing, schedule: null, start_date: "2026-01-01"}}
tasks:
  extract: {{uses: python.call@1, with: {{callable: extract}}}}
  report:
    uses: airflow.operator@1
    with: {{class: passing_jobs.Report, arguments: {{{argument}}}}}
""",
            encoding="utf-8",
        )
        return DAGFactory(project).build_all()["passing"]

    assert build("sections: [{from: extract}]").get_task("report").upstream_task_ids == {"extract"}
    with pytest.raises(DagBuildError, match='in "title", which the class does not list'):
        build("sections: [], title: {from: extract}")
    # The same output in a template field does not hide it.
    with pytest.raises(DagBuildError, match='in "title", which'):
        build("sections: {from: extract}, title: {from: extract}")
    # Airflow fills in the text that the class makes of this one.
    heading = build("sections: [], heading: {from: extract}").get_task("report").heading
    assert heading.startswith("# {{") and "extract" in heading
