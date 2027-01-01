"""Check a pipeline file in a project's own tests, without Airflow."""

import os
from pathlib import Path

from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.core.exceptions import InvalidPipelineError
from dagfoundry.core.graph import find_cycles
from dagfoundry.core.models import AssetSchedule, PipelineSpec, ScheduleSpec, TaskSpec
from dagfoundry.core.wording import closest, did_you_mean

__all__ = ["PipelineTest"]


class PipelineTest:
    """One valid pipeline, with assertions about what it does."""

    def __init__(self, model: PipelineSpec) -> None:
        self.model = model
        self._tasks = {task.task_id: task for task in model.tasks}

    @classmethod
    def load(cls, path: str | os.PathLike[str]) -> "PipelineTest":
        """Read one pipeline file. Raise InvalidPipelineError if it has any error."""
        file = Path(path)
        if file.is_dir():
            raise ValueError(f'"{file}" is a folder. Give the path of one pipeline file.')
        result = compile_pipelines([file])
        if result.has_errors:
            raise InvalidPipelineError(result.diagnostics)
        return cls(result.pipelines[0].model)

    def assert_task_exists(self, task_id: str) -> None:
        """Check that the pipeline has a task."""
        self._task(task_id)

    def assert_dependency(self, upstream: str, downstream: str) -> None:
        """Check that `downstream` needs `upstream` itself, also through a group."""
        self._task(upstream)
        needs = self._task(downstream).dependencies
        if upstream not in needs:
            raise AssertionError(
                f'Task "{downstream}" does not need "{upstream}". '
                f"It needs: {', '.join(needs) or 'nothing'}."
            )

    def assert_no_cycles(self) -> None:
        """Check that no task depends on itself through others. `load` already refuses those."""
        cycles = find_cycles({task.task_id: task.dependencies for task in self.model.tasks})
        if cycles:
            raise AssertionError(f"Dependency cycle: {' → '.join((*cycles[0], cycles[0][0]))}")

    def assert_schedule(self, expected: str | ScheduleSpec | AssetSchedule | None) -> None:
        """Check the schedule. None means that the pipeline only runs when triggered."""
        if self.model.schedule != expected:
            raise AssertionError(
                f"The schedule is {self.model.schedule!r}, and the test expects {expected!r}."
            )

    def _task(self, task_id: str) -> TaskSpec:
        if task_id not in self._tasks:
            suggestion = did_you_mean(closest(task_id, self._tasks))
            known = suggestion or f"The tasks are: {', '.join(self._tasks)}."
            raise AssertionError(f'There is no task "{task_id}". {known}')
        return self._tasks[task_id]
