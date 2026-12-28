"""Build an Airflow DAG in memory from the pipeline model."""

from collections.abc import Collection
from datetime import datetime, time
from graphlib import TopologicalSorter
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from airflow.sdk import DAG, CronTriggerTimetable

from dagfoundry.airflow.operators import DagBuildError, create_operator
from dagfoundry.airflow.schedules import create_timetable
from dagfoundry.core.models import OutputRef, PipelineSpec, ScheduleSpec, TaskSpec
from dagfoundry.registry.operations import CallableRegistry, Operation, OperatorClasses


def build_dag(
    pipeline: PipelineSpec,
    callables: CallableRegistry,
    folder: Path,
    *,
    operations: Collection[Operation] = (),
    container_runtime: Any = None,
    classes: OperatorClasses | None = None,
) -> DAG:
    """Build the DAG of a checked pipeline.

    `folder` is the folder of the pipeline file. SQL files and shell commands start from there.
    """
    dag = DAG(
        pipeline.dag_id,
        schedule=_schedule(pipeline),
        # The DAG takes its time zone from here too.
        start_date=datetime.combine(pipeline.start_date, time(), ZoneInfo(pipeline.timezone)),
        catchup=pipeline.catchup,
        tags=pipeline.tags,
        default_args={} if pipeline.owner is None else {"owner": pipeline.owner},
    )
    operation_map = {(op.id, op.version): op for op in operations}
    operators: dict[str, Any] = {}
    for task in _ordered_tasks(pipeline.tasks):
        operators[task.task_id] = create_operator(
            task,
            dag,
            callables,
            folder,
            operations=operation_map,
            operators=operators,
            container_runtime=container_runtime,
            classes=classes,
        )
    for task in pipeline.tasks:
        operators[task.task_id].set_upstream([operators[name] for name in task.dependencies])
    return dag


def _ordered_tasks(tasks: tuple[TaskSpec, ...]) -> list[TaskSpec]:
    """Create output producers first. Plain needs edges are wired after all operators exist."""
    by_id = {task.task_id: task for task in tasks}
    sorter: TopologicalSorter[str] = TopologicalSorter()
    for task in tasks:
        sorter.add(task.task_id)
        for _, value in task.parameters.fields:
            for item in value if isinstance(value, tuple) else (value,):
                if isinstance(item, OutputRef):
                    sorter.add(task.task_id, item.producer)
    return [by_id[task_id] for task_id in sorter.static_order() if task_id in by_id]


def _schedule(pipeline: PipelineSpec) -> Any:
    """Choose what triggers the DAG, without leaving any of the choice to Airflow's settings.

    Given a cron expression as text, Airflow picks a timetable by its `create_cron_data_intervals`
    setting. One of the two starts each run a whole interval late.
    """
    if isinstance(pipeline.schedule, ScheduleSpec):
        return create_timetable(
            pipeline.schedule,
            timezone=pipeline.timezone,
            dag_id=pipeline.dag_id,
            error_type=DagBuildError,
        )
    # Airflow has no public timetable for these two, and no setting changes what they mean.
    if pipeline.schedule in (None, "@once"):
        return pipeline.schedule
    return CronTriggerTimetable(pipeline.schedule, timezone=pipeline.timezone)
