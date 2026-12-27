"""Build an Airflow DAG in memory from the pipeline model."""

from datetime import datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.sdk import DAG, CronTriggerTimetable

from dagfoundry.airflow.operators import create_operator
from dagfoundry.core.models import PipelineSpec
from dagfoundry.registry.operations import CallableRegistry


def build_dag(pipeline: PipelineSpec, callables: CallableRegistry, folder: Path) -> DAG:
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
    operators = {
        task.task_id: create_operator(task, dag, callables, folder) for task in pipeline.tasks
    }
    for task in pipeline.tasks:
        operators[task.task_id].set_upstream([operators[name] for name in task.dependencies])
    return dag


def _schedule(pipeline: PipelineSpec) -> CronTriggerTimetable | str | None:
    """Choose what triggers the DAG, without leaving any of the choice to Airflow's settings.

    Given a cron expression as text, Airflow picks a timetable by its `create_cron_data_intervals`
    setting. One of the two starts each run a whole interval late.
    """
    # Airflow has no public timetable for these two, and no setting changes what they mean.
    if pipeline.schedule in (None, "@once"):
        return pipeline.schedule
    return CronTriggerTimetable(pipeline.schedule, timezone=pipeline.timezone)
