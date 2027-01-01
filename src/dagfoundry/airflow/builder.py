"""Build an Airflow DAG in memory from the pipeline model."""

from collections.abc import Collection
from datetime import date, datetime, time
from graphlib import TopologicalSorter
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from airflow.sdk import DAG, CronTriggerTimetable, Param

from dagfoundry.airflow.assets import create_asset_schedule
from dagfoundry.airflow.operators import DagBuildError, create_operator
from dagfoundry.airflow.schedules import create_timetable
from dagfoundry.airflow.taskgroups import create_groups
from dagfoundry.compiler.compiler import CompiledPipeline
from dagfoundry.core.models import (
    AssetSchedule,
    ParamSpec,
    PipelineSpec,
    ScheduleSpec,
    TaskSpec,
    find_output_refs,
)
from dagfoundry.registry.operations import CallableRegistry, Operation, OperatorClasses


def build_compiled(pipeline: CompiledPipeline, container_runtime: Any = None) -> DAG:
    """Build the DAG of a compiled pipeline, with the container settings of its project or others."""
    return build_dag(
        pipeline.model,
        pipeline.callables,
        folder=pipeline.file.parent,
        operations=pipeline.operations,
        classes=pipeline.classes,
        container_runtime=(
            pipeline.container_runtime if container_runtime is None else container_runtime
        ),
    )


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
        start_date=_midnight(pipeline.start_date, pipeline.timezone),
        end_date=(
            None if pipeline.end_date is None else _midnight(pipeline.end_date, pipeline.timezone)
        ),
        catchup=pipeline.catchup,
        tags=pipeline.tags,
        default_args={} if pipeline.owner is None else {"owner": pipeline.owner},
        description=pipeline.description,
        doc_md=pipeline.doc_text,
        max_active_runs=pipeline.max_active_runs,
        max_active_tasks=pipeline.max_active_tasks,
        dagrun_timeout=pipeline.dagrun_timeout,
        is_paused_upon_creation=pipeline.is_paused_upon_creation,
        params={param.name: _param(param) for param in pipeline.params},
    )
    operation_map = {(op.id, op.version): op for op in operations}
    groups = create_groups((task.task_id for task in pipeline.tasks), dag)
    named = pipeline.tasks_with_named_outputs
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
            groups=groups,
            has_named_outputs=task.task_id in named,
        )
    for task in pipeline.tasks:
        operators[task.task_id].set_upstream([operators[name] for name in task.dependencies])
    return dag


def _midnight(day: date, timezone: str) -> datetime:
    return datetime.combine(day, time(), ZoneInfo(timezone))


def _param(param: ParamSpec) -> Param:
    # Any, because the arguments come from a file. The offline checks know their types.
    arguments: dict[str, Any] = param.arguments
    return Param(**arguments)


def _ordered_tasks(tasks: tuple[TaskSpec, ...]) -> list[TaskSpec]:
    """Create output producers first. Plain needs edges are wired after all operators exist."""
    by_id = {task.task_id: task for task in tasks}
    sorter: TopologicalSorter[str] = TopologicalSorter()
    for task in tasks:
        sorter.add(task.task_id, *(ref.producer for ref in find_output_refs(task.parameters)))
    return [by_id[task_id] for task_id in sorter.static_order() if task_id in by_id]


def _schedule(pipeline: PipelineSpec) -> Any:
    """Choose what triggers the DAG, without leaving any of the choice to Airflow's settings.

    Given a cron expression as text, Airflow picks a timetable by its `create_cron_data_intervals`
    setting. One of the two starts each run a whole interval late.
    """
    if isinstance(pipeline.schedule, AssetSchedule):
        return create_asset_schedule(
            pipeline.schedule,
            timezone=pipeline.timezone,
            dag_id=pipeline.dag_id,
            error_type=DagBuildError,
        )
    if isinstance(pipeline.schedule, ScheduleSpec):
        return create_timetable(
            pipeline.schedule,
            timezone=pipeline.timezone,
            dag_id=pipeline.dag_id,
            error_type=DagBuildError,
        )
    # Airflow has no public timetable for these, and no setting changes what they mean.
    if pipeline.schedule in (None, "@once", "@continuous"):
        return pipeline.schedule
    return CronTriggerTimetable(pipeline.schedule, timezone=pipeline.timezone)
