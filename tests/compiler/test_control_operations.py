"""Checks on branches, short circuits, and tasks that start or wait for other DAGs."""

from pathlib import Path

import pytest

from dagfoundry.compiler.compiler import CompiledPipeline, compile_pipelines
from dagfoundry.compiler.diff import compare_paths
from dagfoundry.compiler.planner import render_plan
from dagfoundry.core.diagnostics import format_path
from dagfoundry.exporters.python import render_python_dag

GOLDEN = Path(__file__).parents[1] / "golden/control"
Problem = tuple[str, str, str, str | None]


def write(folder: Path, tasks: str, dag_id: str = "control") -> Path:
    folder.mkdir(exist_ok=True)
    project = "version: 1\ncallables: {job: jobs:job}\n"
    (folder / "dagfoundry.yaml").write_text(project, encoding="utf-8")
    file = folder / f"{dag_id}.yaml"
    head = f'version: 1\npipeline: {{name: {dag_id}, schedule: null, start_date: "2026-01-01"}}\n'
    file.write_text(f"{head}tasks:\n{tasks}", encoding="utf-8")
    return file


def branch(choices: str, name: str = "pick") -> str:
    return f"  {name}: {{uses: python.branch@1, with: {{callable: job, choices: {choices}}}}}\n"


def empty(name: str, *needs: str) -> str:
    return f"  {name}: {{uses: empty.run@1, needs: [{', '.join(needs)}]}}\n"


def compiled(file: Path) -> CompiledPipeline:
    compilation = compile_pipelines([file])
    assert compilation.diagnostics == ()
    return compilation.pipelines[0]


def problems(*files: Path) -> list[Problem]:
    return [
        (item.code, format_path(item.path), item.message, item.suggestion)
        for item in compile_pipelines(files).diagnostics
    ]


# The golden files


def test_the_plan_is_the_recorded_one() -> None:
    plan = render_plan([compiled(GOLDEN / "pipeline.yaml").model])
    assert plan == (GOLDEN / "plan.json").read_text(encoding="utf-8")


def test_the_exported_file_is_the_recorded_one() -> None:
    pipeline = compiled(GOLDEN / "pipeline.yaml")
    source, _, _ = render_python_dag(pipeline, output_dir=pipeline.file.parent)
    assert source == (GOLDEN / "dag.py.txt").read_text(encoding="utf-8")


# Branches


def test_a_misspelled_choice_is_corrected(tmp_path: Path) -> None:
    tasks = branch("[fulll, changes]") + empty("full", "pick") + empty("changes", "pick")
    assert problems(write(tmp_path, tasks)) == [
        (
            "DF101",
            "tasks.pick.with.choices[0]",
            'Unknown task "fulll".',
            'Did you mean "full"?',
        )
    ]


def test_a_choice_has_to_come_right_after_the_branch(tmp_path: Path) -> None:
    tasks = branch("[a, b, pick]") + empty("a", "pick") + empty("b", "a")
    assert problems(write(tmp_path, tasks)) == [
        (
            "DF204",
            "tasks.pick.with.choices[1]",
            '"pick" can choose "b", which does not come right after it.',
            'Add "pick" to the "needs" of "b".',
        ),
        (
            "DF204",
            "tasks.pick.with.choices[2]",
            '"pick" can choose "pick", which does not come right after it.',
            None,
        ),
    ]


def test_a_task_that_the_branch_always_skips_is_reported(tmp_path: Path) -> None:
    tasks = branch("[a]") + empty("a", "pick") + empty("b", "pick")
    assert problems(write(tmp_path, tasks)) == [
        (
            "DF204",
            "tasks.b.needs",
            'Task "b" never runs, because "pick" cannot choose it.',
            'Add it to the "choices" of "pick".',
        )
    ]


def test_a_join_can_need_the_branch_too(tmp_path: Path) -> None:
    # Airflow runs what comes after the chosen task, although the branch did not choose it.
    tasks = branch("[a]") + empty("a", "pick") + empty("b", "a") + empty("join", "pick", "b")
    assert problems(write(tmp_path, tasks)) == []


@pytest.mark.parametrize("choices", ["[load]", "[load.a, load.b]"])
def test_a_branch_can_choose_a_group_or_its_first_tasks(tmp_path: Path, choices: str) -> None:
    group = "  load:\n    needs: [pick]\n    tasks:\n" + "".join(
        f"    {empty(*task)}" for task in (("a",), ("b",), ("c", "a", "b"))
    )
    assert problems(write(tmp_path, branch(choices) + group)) == []


def test_a_choice_in_the_same_group_has_no_group_in_its_name(tmp_path: Path) -> None:
    group = f"  load:\n    tasks:\n    {branch('[a]')}    {empty('a', 'pick')}"
    tasks = {task.task_id: task for task in compiled(write(tmp_path, group)).model.tasks}
    assert dict(tasks["load.pick"].parameters.fields)["choices"] == ("load.a",)


@pytest.mark.parametrize(
    ("choices", "message"),
    [
        ("full", "Expected a list of task names, found a string."),
        ("[]", "Expected a list of task names, found an empty list."),
        ("[5]", "Expected a string, found an integer."),
    ],
)
def test_choices_are_a_list_of_names(tmp_path: Path, choices: str, message: str) -> None:
    ((code, _, found, _),) = problems(write(tmp_path, branch(choices)))
    assert (code, found) == ("DF303", message)


def test_a_branch_follows_a_renamed_group(tmp_path: Path) -> None:
    def tasks(group: str) -> str:
        inner = "".join(
            f"    {line}"
            for line in (
                branch("[a, sub]"),
                empty("a", "pick"),
                "  sub: {needs: [pick], tasks: {b: {uses: python.call@1, with: {callable: job}}}}\n",
            )
        )
        return f"  {group}:\n    tasks:\n{inner}"

    before = write(tmp_path / "before", tasks("load"))
    diff = compare_paths([before], [write(tmp_path / "after", tasks("store"))]).diff
    assert diff is not None
    assert diff.modified_dags[0].renamed_tasks == {
        "load.a": "store.a",
        "load.pick": "store.pick",
        "load.sub.b": "store.sub.b",
    }


# Other DAGs


def wait(values: str) -> str:
    return f"  wait: {{uses: dag.wait@1, with: {{{values}}}}}\n"


def test_an_awaited_task_is_checked_if_its_file_is_there(tmp_path: Path) -> None:
    load = f"  load:\n    tasks:\n    {empty('items')}"
    orders = write(tmp_path, load, "orders")
    path = "tasks.wait.with.task"

    def awaited(task: str) -> list[Problem]:
        return problems(orders, write(tmp_path, wait(f'dag: orders, task: "{task}"')))

    assert awaited("load.items") == []
    assert awaited("{{ var.value.task }}") == []
    assert awaited("load.itms") == [
        (
            "DF101",
            path,
            'The DAG "orders" has no task "load.itms".',
            'Did you mean "load.items"?',
        )
    ]
    assert awaited("load") == [
        (
            "DF101",
            path,
            '"load" is a group of the DAG "orders", and not a task.',
            "Name one of its tasks.",
        )
    ]
    # Alone, the file says nothing about the other DAG.
    assert problems(write(tmp_path, wait("dag: orders, task: other"))) == []


@pytest.mark.parametrize("text", ["soon", "0s", "99999999999999999999d", "200y"])
def test_a_wrong_duration_is_reported(tmp_path: Path, text: str) -> None:
    ((code, path, message, _),) = problems(write(tmp_path, wait(f"dag: a, timeout: {text}")))
    assert (code, path) == ("DF303", "tasks.wait.with.timeout")
    assert message == f'"{text}" is not a duration from 1s to 36500d.'


def test_wait_for_completion_is_a_boolean(tmp_path: Path) -> None:
    trigger = '  go: {uses: dag.trigger@1, with: {dag: a, wait_for_completion: "yes"}}\n'
    ((code, _, message, _),) = problems(write(tmp_path, trigger))
    assert (code, message) == ("DF303", "Expected a boolean, found a string.")
