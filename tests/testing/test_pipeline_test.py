"""Checks on the helper that projects use in their own tests."""

import dataclasses
from collections.abc import Callable
from pathlib import Path

import pytest

from dagfoundry.core.exceptions import InvalidPipelineError
from dagfoundry.testing import PipelineTest

ROOT = Path(__file__).parents[2]


@pytest.fixture
def pipeline() -> PipelineTest:
    return PipelineTest.load(ROOT / "examples/customer.yaml")


def test_the_example_in_the_authoring_guide(monkeypatch: pytest.MonkeyPatch) -> None:
    page = (ROOT / "docs/authoring.md").read_text(encoding="utf-8")
    start = page.index("from dagfoundry.testing import PipelineTest")
    names: dict[str, Callable[[], None]] = {}
    exec(page[start : page.index("```", start)], names)  # noqa: S102
    monkeypatch.chdir(ROOT)
    names["test_customer_schedule"]()


@pytest.mark.parametrize(
    ("check", "message"),
    [
        (
            lambda pipeline: pipeline.assert_task_exists("extractt"),
            'There is no task "extractt". Did you mean "extract"?',
        ),
        (
            lambda pipeline: pipeline.assert_task_exists("zzz"),
            'There is no task "zzz". The tasks are: extract, transform.',
        ),
        (
            lambda pipeline: pipeline.assert_dependency("transform", "extract"),
            'Task "extract" does not need "transform". It needs: nothing.',
        ),
        (
            lambda pipeline: pipeline.assert_dependency("transform", "transform"),
            'Task "transform" does not need "transform". It needs: extract.',
        ),
        (
            lambda pipeline: pipeline.assert_dependency("zzz", "transform"),
            'There is no task "zzz". The tasks are: extract, transform.',
        ),
        (
            lambda pipeline: pipeline.assert_schedule(None),
            "The schedule is '0 2 * * *', and the test expects None.",
        ),
    ],
)
def test_a_wrong_expectation_fails_with_an_explanation(
    pipeline: PipelineTest, check: Callable[[PipelineTest], None], message: str
) -> None:
    with pytest.raises(AssertionError) as failure:
        check(pipeline)
    assert str(failure.value) == message


def test_a_cycle_in_the_model_is_found(pipeline: PipelineTest) -> None:
    extract, transform = pipeline.model.tasks
    looped = (dataclasses.replace(extract, dependencies=("transform",)), transform)
    with pytest.raises(AssertionError, match="Dependency cycle: extract → transform → extract"):
        PipelineTest(dataclasses.replace(pipeline.model, tasks=looped)).assert_no_cycles()


def test_loading_an_invalid_file_shows_every_problem(tmp_path: Path) -> None:
    file = tmp_path / "a.yaml"
    file.write_text("version: 1\ntasks: {}\n", encoding="utf-8")
    with pytest.raises(InvalidPipelineError) as failure:
        PipelineTest.load(file)
    text = str(failure.value)
    assert 'Missing field "pipeline".' in text
    assert "A pipeline needs at least one task." in text
    assert text.endswith("2 errors in 1 file.")
    assert [diagnostic.code for diagnostic in failure.value.diagnostics] == ["DF007", "DF008"]


def test_a_folder_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="is a folder"):
        PipelineTest.load(tmp_path)
