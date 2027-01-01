"""Create Airflow assets, and schedules on them."""

from typing import Any

from airflow.sdk import (
    Asset,
    AssetAll,
    AssetAndTimeSchedule,
    AssetAny,
    AssetOrTimeSchedule,
    CronTriggerTimetable,
)

from dagfoundry.airflow.schedules import create_timetable
from dagfoundry.core.models import AssetCondition, AssetSchedule, AssetSpec, ScheduleSpec


def create_asset(asset: AssetSpec) -> Asset:
    return Asset(asset.name, asset.uri)


def create_asset_schedule(
    schedule: AssetSchedule, *, timezone: str, dag_id: str, error_type: type[Exception]
) -> Any:
    """Create the condition on the assets, combined with a timetable if the schedule has a time."""
    assets = _create_condition(schedule.assets)
    if schedule.time is None:
        return assets
    timetable: Any
    if isinstance(schedule.time, ScheduleSpec):
        timetable = create_timetable(
            schedule.time, timezone=timezone, dag_id=dag_id, error_type=error_type
        )
    else:
        timetable = CronTriggerTimetable(schedule.time, timezone=timezone)
    combined = AssetOrTimeSchedule if schedule.combine == "or" else AssetAndTimeSchedule
    return combined(assets=assets, timetable=timetable)


def _create_condition(part: AssetSpec | AssetCondition) -> Asset | AssetAll | AssetAny:
    if isinstance(part, AssetSpec):
        return create_asset(part)
    parts = [_create_condition(item) for item in part.parts]
    return AssetAll(*parts) if part.kind == "all" else AssetAny(*parts)
