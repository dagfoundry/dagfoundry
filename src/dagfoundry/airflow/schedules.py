"""Map structured ScheduleSpec definitions to Airflow timetables."""

from __future__ import annotations

from typing import Any

from dagfoundry.core.models import ScheduleSpec, thaw_value


def create_timetable(
    schedule: ScheduleSpec,
    *,
    timezone: str,
    dag_id: str,
    error_type: type[Exception],
) -> Any:
    """Instantiate the Airflow Timetable for a resolved ScheduleSpec."""
    params = {name: thaw_value(value) for name, value in schedule.parameters.fields}

    if schedule.uses == "exchange.nyse@1":
        try:
            from dagfoundry_plugins.timetables.nyse import NYSETimetable
        except Exception as error:
            raise error_type(
                f'Pipeline "{dag_id}" uses schedule "{schedule.uses}", which requires '
                f"dagfoundry-plugins. {type(error).__name__}: {error}"
            ) from error
        return NYSETimetable(timezone=timezone, **params)

    if schedule.uses == "exchange.nse@1":
        try:
            from dagfoundry_plugins.timetables.nse import NSETimetable
        except Exception as error:
            raise error_type(
                f'Pipeline "{dag_id}" uses schedule "{schedule.uses}", which requires '
                f"dagfoundry-plugins. {type(error).__name__}: {error}"
            ) from error
        return NSETimetable(timezone=timezone, **params)

    raise error_type(f'Pipeline "{dag_id}" uses unknown schedule timetable "{schedule.uses}".')
