"""Checks on the tasks that wait, send HTTP requests or run pods."""

import json
from pathlib import Path

import pytest

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.diff import compare_paths
from dagfoundry.compiler.planner import render_plan
from dagfoundry.exporters.python import export_pipelines, render_python_dag

GOLDEN = Path(__file__).parents[1] / "golden/waits"


def write(folder: Path, task: str, check: str = "jobs:check") -> Path:
    folder.mkdir(exist_ok=True)
    project = f"version: 1\ncallables: {{check: '{check}'}}\n"
    (folder / "dagfoundry.yaml").write_text(project, encoding="utf-8")
    file = folder / "waits.yaml"
    head = 'version: 1\npipeline: {name: waits, schedule: null, start_date: "2026-01-01"}\n'
    first = "  ask: {uses: http.request@1}\n"
    file.write_text(f"{head}tasks:\n{first}  run: {{{task}}}\n", encoding="utf-8")
    return file


def compiled(file: Path) -> CompiledPipeline:
    compilation = compile_pipelines([file])
    assert compilation.diagnostics == ()
    return compilation.pipelines[0]


def messages(file: Path) -> list[tuple[str, str]]:
    return [(item.code, item.message) for item in compile_pipelines([file]).diagnostics]


def test_the_plan_is_the_recorded_one() -> None:
    plan = render_plan([compiled(GOLDEN / "pipeline.yaml").model])
    assert plan == (GOLDEN / "plan.json").read_text(encoding="utf-8")


def test_the_exported_file_is_the_recorded_one() -> None:
    pipeline = compiled(GOLDEN / "pipeline.yaml")
    source, _, _ = render_python_dag(pipeline, output_dir=pipeline.file.parent)
    assert source == (GOLDEN / "dag.py.txt").read_text(encoding="utf-8")


def test_the_manifest_has_the_versions_of_the_providers() -> None:
    assert export_pipelines([GOLDEN]).manifest["runtime_dependencies"] == [
        "apache-airflow",
        "apache-airflow-providers-cncf-kubernetes>=12.0,<13",
        "apache-airflow-providers-http>=6.4,<7",
        "apache-airflow-providers-standard>=1.22,<2",
    ]


@pytest.mark.parametrize(
    "until",
    [
        "2026-01-01T08:00:00+05:30",
        "2026-01-01 08:00Z",
        "{{ data_interval_end }}",
        "{% if a %}b{% endif %}",
    ],
)
def test_a_time_with_an_offset_or_a_template_is_accepted(tmp_path: Path, until: str) -> None:
    compiled(write(tmp_path, f'uses: time.wait@1, with: {{until: "{until}"}}'))


@pytest.mark.parametrize(
    "until", ["08:00", "2026-01-01", "2026-01-01T08:00:00", "2026-02-30T08:00:00Z", "tomorrow"]
)
def test_a_time_that_airflow_could_read_otherwise_is_refused(tmp_path: Path, until: str) -> None:
    assert messages(write(tmp_path, f'uses: time.wait@1, with: {{until: "{until}"}}')) == [
        ("DF303", f'"{until}" is not a date and time with an offset.')
    ]


@pytest.mark.parametrize(
    ("method", "name", "is_sent"),
    [
        ("GET", "data", True),
        ("HEAD", "data", False),
        ("GET", "body", False),
        ("HEAD", "body", False),
        ("DELETE", "body", True),
    ],
)
def test_what_a_method_does_not_send_is_reported(
    tmp_path: Path, method: str, name: str, is_sent: bool
) -> None:
    value = "{a: 1}" if name == "data" else "text"
    task = f"uses: http.request@1, with: {{method: {method}, {name}: {value}}}"
    expected = [] if is_sent else [("DF303", f'"{name}" is not sent with the method {method}.')]
    assert messages(write(tmp_path, task)) == expected


@pytest.mark.parametrize(
    "task",
    [
        "uses: file.wait@1, with: {path: {from: ask}}",
        "uses: time.wait@1, with: {until: {from: ask}}",
        "uses: http.wait@1, with: {endpoint: {from: ask}}",
        "uses: http.request@1, with: {headers: {X-Id: {from: ask}}}",
        "uses: kubernetes.pod@1, with: {image: a, args: [{from: ask}]}",
    ],
)
def test_an_output_makes_the_task_wait_for_the_other_one(tmp_path: Path, task: str) -> None:
    run = {item.task_id: item for item in compiled(write(tmp_path, task)).model.tasks}["run"]
    assert run.dependencies == ("ask",)


@pytest.mark.parametrize(
    "task",
    [
        "uses: kubernetes.pod@1, with: {image: {from: ask}}",
        "uses: kubernetes.pod@1, with: {image: a, env: {ID: {from: ask}}}",
        "uses: file.wait@1, with: {path: a, connection: {from: ask}}",
    ],
)
def test_an_output_in_another_place_is_refused(tmp_path: Path, task: str) -> None:
    ((code, message),) = messages(write(tmp_path, task))
    assert code == "DF306"
    assert message.endswith("does not take an output here.")


def test_another_function_behind_a_check_is_a_change_of_its_task(tmp_path: Path) -> None:
    task = "uses: http.wait@1, with: {endpoint: health, check: check}"
    base = write(tmp_path / "base", task)
    proposed = write(tmp_path / "proposed", task, check="jobs:other")
    diff = compare_paths([base], [proposed]).diff
    assert diff is not None
    ((task_change,),) = (dag.modified_tasks for dag in diff.modified_dags)
    ((change),) = task_change.changes
    assert (task_change.task_id, change.field) == ("run", "check_path")
    assert (change.before, change.after) == ("jobs:check", "jobs:other")
    (place,) = change.after_sources
    assert (Path(place.file).name, place.line) == ("dagfoundry.yaml", 2)


def test_a_secret_in_a_header_or_a_variable_is_hidden(tmp_path: Path) -> None:
    def change(task: str) -> str:
        base = write(tmp_path / "base", task.replace("SECRET", "first-value"))
        proposed = write(tmp_path / "proposed", task.replace("SECRET", "second-value"))
        diff = compare_paths([base], [proposed]).diff
        assert diff is not None and diff.has_changes
        return json.dumps(diff.to_dict())

    for task in (
        "uses: http.request@1, with: {headers: {Authorization: SECRET}}",
        "uses: kubernetes.pod@1, with: {image: a, env: {DB_PASSWORD: SECRET}}",
    ):
        assert "-value" not in change(task)
