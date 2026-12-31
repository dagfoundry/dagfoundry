"""Create the Airflow task groups that the IDs of the tasks name."""

from collections.abc import Iterable

from airflow.sdk import DAG, TaskGroup

from dagfoundry.core.groups import find_groups, group_of


def create_groups(task_ids: Iterable[str], dag: DAG) -> dict[str, TaskGroup]:
    """Create every group that some tasks are in, and return them by their full IDs.

    The empty ID stands for the group that Airflow makes for the DAG itself. The groups get no
    dependencies of their own, because the model has them between the tasks already.
    """
    groups = {"": dag.task_group}
    for group in find_groups(task_ids):
        # Airflow puts the names of the groups around it in front.
        groups[group] = TaskGroup(
            group_id=group.rpartition(".")[2], parent_group=groups[group_of(group)], dag=dag
        )
    return groups
