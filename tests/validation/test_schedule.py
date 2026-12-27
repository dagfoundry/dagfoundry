"""Checks on schedules."""

import pytest

from dagfoundry.validation.schedule import PRESETS, schedule_problem


@pytest.mark.parametrize(
    "schedule",
    [
        *PRESETS,
        "0 2 * * *",
        "*/15 0-6,22-23 1,15 * 1-5",
        "59 23 31 12 7",
        "0  2\t* * *",
        # Airflow checks these, so nothing is reported here.
        "0 2 * JAN MON-FRI",
        "0 2 L * *",
        "0 2 * * fri#2",
    ],
)
def test_a_schedule_that_can_work_has_no_problem(schedule: str) -> None:
    assert schedule_problem(schedule) is None


@pytest.mark.parametrize(
    ("schedule", "message", "suggestion"),
    [
        ("@dialy", 'Unknown schedule preset "@dialy".', 'Did you mean "@daily"?'),
        ("@continuous", 'Unknown schedule preset "@continuous".', "Use @once, @hourly, "),
        ("daily", '"daily" is not a schedule.', "Use five cron fields"),
        ("", '"" is not a schedule.', "Use five cron fields"),
        ("0 2 * *", '"0 2 * *" is not a schedule.', "Use five cron fields"),
        ("0 0 2 * * *", '"0 0 2 * * *" is not a schedule.', "Use five cron fields"),
        ("60 2 * * *", '"60" is not a valid minute', "Use numbers from 0 to 59, or *."),
        ("0 9-24 * * *", '"9-24" is not a valid hour', "Use numbers from 0 to 23, or *."),
        ("0 2 0 * *", '"0" is not a valid day of month', "Use numbers from 1 to 31, or *."),
        ("0 2 * 1,13 *", '"1,13" is not a valid month', "Use numbers from 1 to 12, or *."),
        ("0 2 * * 8", '"8" is not a valid day of week', "Use numbers from 0 to 7, or *."),
        ("*/0 2 * * *", '"*/0" is not a valid minute', "Use numbers from 0 to 59, or *."),
        ("1, 2 * * *", '"1," is not a valid minute', "Use numbers from 0 to 59, or *."),
        ("-5 2 * * *", '"-5" is not a valid minute', "Use numbers from 0 to 59, or *."),
        ("\N{ARABIC-INDIC DIGIT ONE} 2 * * *", "is not a valid minute", "Use numbers"),
    ],
)
def test_a_schedule_that_cannot_work_is_explained(
    schedule: str, message: str, suggestion: str
) -> None:
    problem = schedule_problem(schedule)
    assert problem is not None
    assert message in problem[0]
    assert problem[1] is not None and suggestion in problem[1]
