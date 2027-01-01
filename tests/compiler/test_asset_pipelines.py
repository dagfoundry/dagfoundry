"""Checks on the plan, the comparison and the export of pipelines with assets."""

from pathlib import Path

from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.compiler.diff import compare_paths
from dagfoundry.compiler.planner import render_plan
from dagfoundry.compiler.risk import ChangeClass
from dagfoundry.exporters.python import render_python_dag

GOLDEN = Path(__file__).parents[1] / "golden/assets"
REPORT = """version: 1
pipeline:
  name: report
  schedule: {{assets: {schedule}}}
  start_date: "2026-01-01"
tasks:
  build:
    uses: empty.run@1
    outlets: {outlets}
"""


def write(folder: Path, schedule: str, outlets: str = "[]") -> Path:
    folder.mkdir()
    file = folder / "report.yaml"
    file.write_text(REPORT.format(schedule=schedule, outlets=outlets), encoding="utf-8")
    return file


def test_the_plan_is_the_recorded_one() -> None:
    compilation = compile_pipelines([GOLDEN])
    # Something outside the folder updates the stock.
    assert {item.code for item in compilation.diagnostics} == {"DF104"}
    plan = render_plan([pipeline.model for pipeline in compilation.pipelines])
    assert plan == (GOLDEN / "plan.json").read_text(encoding="utf-8")


def test_the_exported_files_are_the_recorded_ones() -> None:
    pipelines = compile_pipelines([GOLDEN]).pipelines
    assert len(pipelines) == 4
    for pipeline in pipelines:
        source, _, _ = render_python_dag(pipeline, output_dir=GOLDEN)
        recorded = GOLDEN / f"{pipeline.model.dag_id}.py.txt"
        assert source == recorded.read_text(encoding="utf-8")


def test_another_order_of_the_assets_is_no_change(tmp_path: Path) -> None:
    base = write(tmp_path / "a", "[orders, stock]", "[b, a]")
    proposed = write(tmp_path / "b", "{all: [stock, orders]}", "[a, b, a]")
    diff = compare_paths([base], [proposed]).diff
    assert diff is not None
    assert not diff.has_changes


def test_a_change_of_the_assets_has_its_class_and_place(tmp_path: Path) -> None:
    base = write(tmp_path / "a", "[orders, stock]", "[report]")
    proposed = write(tmp_path / "b", "{any: [orders, stock]}")
    diff = compare_paths([base], [proposed]).diff
    assert diff is not None
    (dag,) = diff.modified_dags
    (schedule,) = dag.pipeline_changes
    assert schedule.change_class is ChangeClass.CHANGED_SCHEDULE
    assert [place.line for place in schedule.after_sources] == [4]
    (task,) = dag.modified_tasks
    (outlets,) = task.changes
    assert (outlets.field, outlets.before, outlets.after) == ("outlets", ["report"], None)
    assert [place.line for place in outlets.before_sources] == [9]


def test_an_asset_with_two_uris_is_reported_in_one_file_too(tmp_path: Path) -> None:
    file = write(tmp_path / "a", "[{name: a, uri: 's3://b/a'}]", "[a]")
    (problem,) = compile_pipelines([file]).diagnostics
    assert (problem.code, problem.location.line) == ("DF103", 9)
