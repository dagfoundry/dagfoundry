"""Tests for the class of each change in a plan, and for `dagfoundry plan --fail-on`.

Each folder in tests/compiler/risks is named after a class, and has two versions of a project
whose only change is of that class.
"""

import json
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from dagfoundry.compiler.diff import (
    PlanDiff,
    compare_paths,
    render_diff_json,
    render_diff_markdown,
    render_diff_text,
)
from dagfoundry.compiler.risk import ChangeClass, classify_setting

PAIRS = Path(__file__).parent / "risks"
BASE = (PAIRS / "other/base/orders.yaml").read_text(encoding="utf-8")


def compare(base: Path, proposed: Path) -> PlanDiff:
    comparison = compare_paths([base], [proposed])
    assert comparison.diff is not None, comparison.diagnostics
    return comparison.diff


def compare_texts(folder: Path, base: str, proposed: str, project: str = "") -> PlanDiff:
    for name, text in (("base", base), ("proposed", proposed)):
        (folder / name).mkdir()
        (folder / name / "p.yaml").write_text(text, encoding="utf-8")
        (folder / name / "dagfoundry.yaml").write_text(f"version: 1\n{project}", encoding="utf-8")
    return compare(folder / "base", folder / "proposed")


def edit(*edits: tuple[str, str]) -> str:
    text = BASE
    for old, new in edits:
        assert old in text
        text = text.replace(old, new)
    return text


def plan(base: Path, proposed: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    paths = [str(proposed), "--base", str(base)]
    return subprocess.run(
        [sys.executable, "-m", "dagfoundry.cli", "plan", *paths, *arguments],
        check=False,
        capture_output=True,
        encoding="utf-8",
    )


@pytest.mark.parametrize("item", ChangeClass)
def test_each_class_has_a_pair_of_fixtures(item: ChangeClass) -> None:
    diff = compare(PAIRS / item / "base", PAIRS / item / "proposed")
    assert diff.class_counts == {item: 1}
    # A risk stands out in the reports for people. The rest does not.
    assert (f"Risks: {item} (1).\n" in render_diff_text(diff)) is item.is_risk
    assert (f"**Risks:** `{item}` (1)\n" in render_diff_markdown(diff)) is item.is_risk


@pytest.mark.parametrize("item", ChangeClass)
def test_removed_dag_is_refused_only_when_a_dag_was_removed(item: ChangeClass) -> None:
    result = plan(PAIRS / item / "base", PAIRS / item / "proposed", "--fail-on", "removed-dag")
    assert result.returncode == (1 if item is ChangeClass.REMOVED_DAG else 0), result.stderr
    assert result.stdout.endswith(".\n")


def changes_in(report: Any) -> Iterator[dict[str, Any]]:
    """Yield every change of a field in a JSON report."""
    if isinstance(report, dict):
        if "before" in report:
            yield report
        else:
            for value in report.values():
                yield from changes_in(value)
    elif isinstance(report, list):
        for value in report:
            yield from changes_in(value)


@pytest.mark.parametrize("item", ChangeClass)
def test_the_json_report_names_the_class_of_every_change(item: ChangeClass) -> None:
    diff = compare(PAIRS / item / "base", PAIRS / item / "proposed")
    report = json.loads(render_diff_json(diff))
    assert report["summary"]["classes"] == {item: 1}
    found = [change["class"] for change in changes_in(report)]
    assert report["dag_classes"].keys() == {*report["added_dags"], *report["removed_dags"]}
    found += report["dag_classes"].values()
    for dag in report["modified_dags"]:
        assert dag["task_classes"].keys() == {*dag["added_tasks"], *dag["removed_tasks"]}
        found += dag["task_classes"].values()
    assert set(found) == {item}


def test_several_classes_can_be_refused(tmp_path: Path) -> None:
    compare_texts(
        tmp_path, BASE, edit(("retries: 3", "retries: 1"), ("  dagrun_timeout: 2h\n", ""))
    )
    sides = tmp_path / "base", tmp_path / "proposed"
    refused = ["--fail-on", "removed-timeout", "--fail-on", "fewer-retries"]
    result = plan(*sides, *refused, "--fail-on", "removed-dag", "--format", "json")
    assert result.returncode == 1
    # The report is still complete, and the reason is not in it.
    assert json.loads(result.stdout)["summary"]["modified_dags"] == 1
    assert "refuses: fewer-retries (1), removed-timeout (1)." in result.stderr
    assert plan(*sides).returncode == 0
    unknown = plan(*sides, "--fail-on", "fewer-retry")
    assert unknown.returncode == 2


def test_a_risk_is_marked_at_its_change(tmp_path: Path) -> None:
    diff = compare_texts(tmp_path, BASE, edit(("retries: 3", "retries: 1")))
    assert "        retries: 3 -> 1  [fewer-retries]\n" in render_diff_text(diff)
    assert "  - `retries`: `3` → `1`  **[fewer-retries]**\n" in render_diff_markdown(diff)


@pytest.mark.parametrize(
    ("name", "before", "after", "expected"),
    [
        ("retries", 1, 3, "other"),
        ("retries", None, 0, "other"),
        # Airflow's own default is no retries.
        ("retries", 3, None, "fewer-retries"),
        ("retries", 0, None, "other"),
        ("retries", 3, "$RETRIES", "other"),
        ("execution_timeout", "1h", None, "removed-timeout"),
        ("execution_timeout", None, "1h", "other"),
        ("catchup", True, False, "other"),
        ("start_date", "2026-01-01", "2026-01-02", "other"),
        ("start_date", "2026-01-01T00:00:00+00:00", "2025-01-01", "other"),
        ("pool", "a", "b", "other"),
    ],
)
def test_the_class_of_a_setting(name: str, before: object, after: object, expected: str) -> None:
    assert classify_setting(name, before, after) == expected


def test_a_default_in_the_project_file_counts_for_the_task(tmp_path: Path) -> None:
    text = edit(("    retries: 3\n", ""))
    compare_texts(tmp_path, text, text, "defaults: {retries: 2}\n")
    (tmp_path / "proposed/dagfoundry.yaml").write_text("version: 1\n", encoding="utf-8")
    diff = compare(tmp_path / "base", tmp_path / "proposed")
    assert diff.class_counts == {ChangeClass.FEWER_RETRIES: 2}


def test_tasks_renamed_together_are_all_found(tmp_path: Path) -> None:
    renamed = edit(("  extract:", "  read:"), ("[extract]", "[read]"), ("  load:", "  write:"))
    diff = compare_texts(tmp_path, BASE, renamed)
    (dag,) = diff.modified_dags
    assert dag.renamed_tasks == {"extract": "read", "load": "write"}
    assert diff.class_counts == {ChangeClass.RENAMED_TASK: 2}
    text = render_diff_text(diff)
    assert "    + task read (renamed from extract)  " in text
    assert "    - task extract (renamed to read)  " in text
    assert "- Removed task `load` (renamed to `write`)  " in render_diff_markdown(diff)


def test_a_dag_that_also_changed_is_not_a_rename(tmp_path: Path) -> None:
    diff = compare_texts(tmp_path, BASE, edit(("name: orders", "name: sales"), ("2h", "3h")))
    assert diff.class_counts == {ChangeClass.REMOVED_DAG: 1, ChangeClass.ADDED_DAG: 1}


def test_equal_tasks_are_not_paired(tmp_path: Path) -> None:
    head = BASE[: BASE.index("  extract:")]
    same = "{uses: shell.run@1, with: {command: x}}"
    base, proposed = (f"{head}  {a}: {same}\n  {b}: {same}\n" for a, b in ("ab", "cd"))
    diff = compare_texts(tmp_path, base, proposed)
    assert diff.class_counts == {ChangeClass.REMOVED_TASK: 2, ChangeClass.ADDED_TASK: 2}


def test_a_listed_operator_class(tmp_path: Path) -> None:
    path = "airflow.providers.standard.operators.bash.BashOperator"
    project = f"operators: {{Bash: {path}}}\n"
    listed = edit((path, "Bash"))
    # The name in the project file and the import path are the same class.
    assert compare_texts(tmp_path, listed, BASE, project).class_counts == {ChangeClass.OTHER: 2}
    (tmp_path / "proposed/p.yaml").write_text(listed, encoding="utf-8")
    (tmp_path / "proposed/dagfoundry.yaml").write_text(
        f"version: 1\n{project.replace('BashOperator', 'OtherOperator')}", encoding="utf-8"
    )
    diff = compare(tmp_path / "base", tmp_path / "proposed")
    assert diff.class_counts == {ChangeClass.CHANGED_OPERATOR: 1}


def test_another_operation(tmp_path: Path) -> None:
    python = edit(
        ("shell.run@1", "sql.execute@1"), ("command: python load.py", "connection: w, query: x")
    )
    counts = compare_texts(tmp_path, BASE, python).class_counts
    assert counts[ChangeClass.CHANGED_OPERATOR] == 1


def test_the_docs_list_every_class() -> None:
    page = (Path(__file__).parents[2] / "docs/authoring.md").read_text(encoding="utf-8")
    for item in ChangeClass:
        assert f"| `{item}` |" in page
