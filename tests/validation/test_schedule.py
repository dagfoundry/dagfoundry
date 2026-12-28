"""Checks on schedules."""

import json
import sys
import types
from pathlib import Path
from typing import Any

import pytest

from dagfoundry.airflow.schedules import create_timetable
from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.compiler.planner import render_plan
from dagfoundry.core.models import ScheduleSpec, freeze_mapping
from dagfoundry.testing import PipelineTest
from dagfoundry.validation.schedule import PRESETS, schedule_problem, timetable_schedule_problem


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
        ("@never", 'Unknown schedule preset "@never".', "Use @once, @continuous, @hourly, "),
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


@pytest.mark.parametrize(
    "schedule",
    [
        {"uses": "exchange.nyse@1"},
        {
            "uses": "exchange.nyse@1",
            "with": {
                "delay_minutes": 15,
                "extra_holidays": ["2026-07-06"],
                "extra_working_days": [],
                "include_special_closures": False,
            },
        },
        {
            "uses": "exchange.nse@1",
            "with": {"delay_minutes": 30, "extra_holidays": ["2026-07-13"]},
        },
    ],
)
def test_valid_exchange_timetable_schedules_have_no_problem(schedule: dict[str, Any]) -> None:
    assert timetable_schedule_problem(schedule) is None


@pytest.mark.parametrize(
    ("schedule", "message"),
    [
        ({"with": {}}, 'Missing field "uses"'),
        ({"uses": "exchange.nys@1"}, 'Unknown schedule timetable "exchange.nys@1".'),
        ({"uses": "exchange.nyse@1", "extra": 1}, 'Unknown schedule field "extra".'),
        (
            {"uses": "exchange.nse@1", "with": {"include_special_closures": True}},
            "Unknown schedule parameter",
        ),
        ({"uses": "exchange.nyse@1", "with": {"delay_minutes": -5}}, "non-negative integer"),
        ({"uses": "exchange.nyse@1", "with": {"extra_holidays": ["not-a-date"]}}, "Invalid date"),
    ],
)
def test_invalid_exchange_timetable_schedules_are_explained(
    schedule: dict[str, Any], message: str
) -> None:
    problem = timetable_schedule_problem(schedule)
    assert problem is not None
    assert message in problem[0]


def test_exchange_timetable_compiles_freezes_and_renders_in_plan(tmp_path: Path) -> None:
    file = tmp_path / "nyse.yaml"
    file.write_text(
        """version: 1
pipeline:
  name: nyse_orders
  timezone: America/New_York
  start_date: "2026-01-01"
  schedule:
    uses: exchange.nyse@1
    with:
      delay_minutes: 15
      extra_holidays: ["2026-07-06"]
tasks:
  start:
    uses: empty.run@1
""",
        encoding="utf-8",
    )
    result = compile_pipelines([file])
    assert result.diagnostics == ()
    (compiled,) = result.pipelines
    expected = ScheduleSpec(
        uses="exchange.nyse@1",
        parameters=freeze_mapping({"delay_minutes": 15, "extra_holidays": ["2026-07-06"]}),
    )
    assert compiled.model.schedule == expected
    PipelineTest.load(file).assert_schedule(expected)

    plan = json.loads(render_plan([compiled.model]))
    assert plan["pipelines"][0]["schedule"] == {
        "uses": "exchange.nyse@1",
        "with": {"delay_minutes": 15, "extra_holidays": ["2026-07-06"]},
    }


def test_create_timetable_instantiates_nyse_and_nse(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakeNYSE:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    class FakeNSE:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    plugins_mod = types.ModuleType("dagfoundry_plugins")
    tt_pkg = types.ModuleType("dagfoundry_plugins.timetables")
    nyse_mod = types.ModuleType("dagfoundry_plugins.timetables.nyse")
    nse_mod = types.ModuleType("dagfoundry_plugins.timetables.nse")
    nyse_mod.NYSETimetable = FakeNYSE  # type: ignore[attr-defined]
    nse_mod.NSETimetable = FakeNSE  # type: ignore[attr-defined]

    for name, mod in (
        ("dagfoundry_plugins", plugins_mod),
        ("dagfoundry_plugins.timetables", tt_pkg),
        ("dagfoundry_plugins.timetables.nyse", nyse_mod),
        ("dagfoundry_plugins.timetables.nse", nse_mod),
    ):
        monkeypatch.setitem(sys.modules, name, mod)

    nyse_spec = ScheduleSpec("exchange.nyse@1", freeze_mapping({"delay_minutes": 15}))
    nyse_tt = create_timetable(
        nyse_spec, timezone="America/New_York", dag_id="us_trades", error_type=RuntimeError
    )
    assert isinstance(nyse_tt, FakeNYSE)
    assert nyse_tt.kwargs == {"timezone": "America/New_York", "delay_minutes": 15}

    nse_spec = ScheduleSpec("exchange.nse@1", freeze_mapping({"delay_minutes": 30}))
    nse_tt = create_timetable(
        nse_spec, timezone="Asia/Kolkata", dag_id="in_trades", error_type=RuntimeError
    )
    assert isinstance(nse_tt, FakeNSE)
    assert nse_tt.kwargs == {"timezone": "Asia/Kolkata", "delay_minutes": 30}
