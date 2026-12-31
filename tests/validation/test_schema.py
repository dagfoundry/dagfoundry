"""Checks on the shape of a pipeline file."""

import re
from datetime import date, timedelta
from pathlib import Path

import pytest

from dagfoundry.core.diagnostics import Diagnostic, DiagnosticCollector
from dagfoundry.core.models import TASK_SETTINGS
from dagfoundry.parsers.yaml import parse_yaml
from dagfoundry.validation.schema import (
    TRIGGER_RULES,
    CheckedFile,
    GroupSettings,
    ParamSettings,
    PipelineFile,
    PipelineSettings,
    ProjectFile,
    TaskDefaults,
    TaskSettings,
    UsableTask,
    check_pipeline_file,
    field_names,
)

ROOT = Path(__file__).parents[2]
PIPELINE = 'pipeline: {name: a, schedule: null, start_date: "2026-01-01"}\n'
TASKS = "tasks: {t: {uses: empty.run@1}}\n"


def check(folder: Path, content: str) -> tuple[CheckedFile | None, tuple[Diagnostic, ...]]:
    file = folder / "pipeline.yaml"
    file.write_text(content, encoding="utf-8")
    collector = DiagnosticCollector()
    parsed = parse_yaml(file, collector)
    assert parsed is not None, collector.diagnostics
    return check_pipeline_file(parsed, collector), collector.diagnostics


def content_of(folder: Path, content: str) -> PipelineFile:
    checked, diagnostics = check(folder, content)
    assert diagnostics == ()
    assert checked is not None and checked.content is not None
    return checked.content


def the_problem(folder: Path, content: str) -> tuple[str, int | None, str, str | None]:
    """Return the code, line, message and suggestion of the only problem in a file."""
    _, (diagnostic,) = check(folder, content)
    return (
        diagnostic.code,
        diagnostic.location.line,
        diagnostic.message,
        diagnostic.suggestion,
    )


def in_pipeline(field: str) -> str:
    """Write a valid file with one field of `pipeline` set or replaced, on line 6."""
    required = ("name: a", "schedule: null", "start_date: 2026-01-01")
    others = [line for line in required if line.split(":")[0] != field.split(":")[0]]
    padding = ["# Keeps the line number."] * (3 - len(others))
    lines = [f"  {line}" for line in (*padding, *others, field)]
    return "\n".join(["version: 1", "pipeline:", *lines, TASKS])


def in_param(fields: str, schedule: str = "null") -> str:
    """Write a valid file with one param, whose fields are on line 7."""
    return (
        f"version: 1\npipeline:\n  name: a\n  schedule: {schedule}\n  start_date: 2026-01-01\n"
        f"  params:\n    p: {{{fields}}}\n{TASKS}"
    )


def in_task(field: str) -> str:
    """Write a valid file with one more field in a task, on line 6."""
    return f"version: 1\n{PIPELINE}tasks:\n  t:\n    uses: empty.run@1\n    {field}\n"


def test_the_customer_example_is_valid(tmp_path: Path) -> None:
    content = content_of(tmp_path, (ROOT / "examples/customer.yaml").read_text(encoding="utf-8"))
    assert content.pipeline.name == "customer_pipeline"
    assert content.pipeline.start_date == date(2026, 1, 1)
    extract, transform = content.tasks["extract"], content.tasks["transform"]
    assert isinstance(extract, TaskSettings)
    assert transform.needs == ["extract"]
    assert extract.parameters == {
        "connection": "postgres_default",
        "query": "sql/extract.sql",
    }


def test_optional_fields_have_the_documented_defaults(tmp_path: Path) -> None:
    content = content_of(tmp_path, f"version: 1\n{PIPELINE}{TASKS}")
    pipeline = content.pipeline
    assert (pipeline.timezone, pipeline.catchup, pipeline.owner, pipeline.tags) == (
        "UTC", False, None, [],
    )  # fmt: skip
    task = content.tasks["t"]
    assert isinstance(task, TaskSettings)
    assert (task.parameters, task.needs, task.retries) == ({}, [], None)


def test_the_docs_list_every_field() -> None:
    page = (ROOT / "docs/schema.md").read_text(encoding="utf-8")
    documented = re.findall(r"^\| `(\w+)` \| .* \| (Yes|No) \|", page, flags=re.MULTILINE)
    models = (
        PipelineFile,
        PipelineSettings,
        ParamSettings,
        TaskSettings,
        GroupSettings,
        ProjectFile,
    )
    assert documented == [
        (field.alias or name, "Yes" if field.is_required() else "No")
        for model in models
        # The page lists the fields of a task before the settings that it shares with defaults.
        for name, field in sorted(
            model.model_fields.items(), key=lambda item: item[0] not in model.__annotations__
        )
    ]


@pytest.mark.parametrize(
    "field",
    [
        "start_date: 2026-01-01",
        'start_date: "2026-01-01"',
        "timezone: Europe/Paris",
        "name: sales.daily_load-2",
        f"name: {'a' * 250}",
        f"tags: [{'t' * 100}]",
        "tags: []",
    ],
)
def test_these_pipeline_values_are_valid(tmp_path: Path, field: str) -> None:
    content_of(tmp_path, in_pipeline(field))


def test_a_misspelled_field_has_a_location_and_a_suggestion(tmp_path: Path) -> None:
    content = "version: 1\npipeline:\n  name: a\n  start_date: 2026-01-01\n  scheduel: null\n"
    checked, (diagnostic,) = check(tmp_path, content + TASKS)
    assert checked is not None and checked.content is None
    assert diagnostic.code == "DF006"
    assert (diagnostic.location.line, diagnostic.location.column) == (5, 3)
    assert diagnostic.path == ("pipeline", "scheduel")
    assert diagnostic.message == 'Unknown field "scheduel".'
    # The required "schedule" is missing too, but that is the same mistake.
    assert diagnostic.suggestion == 'Did you mean "schedule"?'


@pytest.mark.parametrize(
    ("field", "message", "suggestion"),
    [
        ("name: 42", "Expected a string, found an integer.", "Put quotes around it."),
        ("name: my pipeline", '"my pipeline" is not a valid DAG ID.', "Use up to 250 letters"),
        ("name: données", '"données" is not a valid DAG ID.', "Use up to 250 letters"),
        ('name: "a\\n"', '"a\n" is not a valid DAG ID.', "Use up to 250 letters"),
        (f"name: {'a' * 251}", "is not a valid DAG ID.", "Use up to 250 letters"),
        ("name:", "Expected a string, found null.", "Give it a value"),
        ("schedule: 5", "Expected a string, found an integer.", "Put quotes around it."),
        ("schedule: 0 25 * * *", '"25" is not a valid hour', "Use numbers from 0 to 23"),
        ("start_date: 2026-01-01 02:00:00", "Expected a date, found a date and time.", None),
        ("start_date: January", '"January" is not a date.', 'Write it like "2026-01-31".'),
        ('start_date: "2026-02-30"', '"2026-02-30" is not a date.', 'Write it like "2026-01-31".'),
        ("start_date: 20260101", "Expected a date, found an integer.", None),
        ('start_date: "20260101"', '"20260101" is not a date.', 'Write it like "2026-01-31".'),
        # Located at the key. The mapping itself starts on the next line.
        ("catchup:\n    a: 1", "Expected a boolean, found a mapping.", "Write true or false"),
        ("timezone: europe/paris", 'Unknown time zone "europe/paris".', '"Europe/Paris"?'),
        ("timezone: ../etc", 'Unknown time zone "../etc".', None),
        ('catchup: "false"', "Expected a boolean, found a string.", "Write true or false"),
        ("catchup: yes", "Expected a boolean, found a string.", "Write true or false"),
        ("owner: null", "Expected a string, found null.", "or remove the field"),
        ("tags: sales", "Expected a list, found a string.", "Write [sales]."),
        ("tags: [a, 1]", "Expected a string, found an integer.", "Put quotes around it."),
        ("description: 5", "Expected a string, found an integer.", "Put quotes around it."),
        ("doc_md:", "Expected a string, found null.", "or remove the field"),
        ("end_date: soon", '"soon" is not a date.', 'Write it like "2026-01-31".'),
        ("end_date:", "Expected a date, found null.", "or remove the field"),
        (
            "end_date: 2025-12-31",
            "The end date 2025-12-31 is before the start date 2026-01-01.",
            "Use a later date.",
        ),
        ("max_active_runs: 0", "Expected 1 or more, found 0.", None),
        ("max_active_runs:", "Expected an integer, found null.", "or remove the field"),
        ("max_active_tasks: 2.5", "Expected an integer, found a number.", None),
        ("dagrun_timeout: 0m", "A timeout must be longer than zero.", "Use at least 1s."),
        ("dagrun_timeout: 60", "Expected a duration, found an integer.", 'Write "60s"'),
        ('is_paused_upon_creation: "no"', "Expected a boolean, found a string.", "Write true"),
        ("params: [a]", "Expected a mapping, found a list.", None),
        ("params: {a b: {type: string}}", '"a b" is not a valid param name.', "Use up to 250"),
        (f"tags: [{'t' * 101}]", "The tag is longer than 100 characters.", "Shorten it."),
    ],
)
def test_an_invalid_pipeline_value_is_explained(
    tmp_path: Path, field: str, message: str, suggestion: str | None
) -> None:
    code, line, found_message, found_suggestion = the_problem(tmp_path, in_pipeline(field))
    assert (code, line) == ("DF008", 6)
    assert message in found_message
    if suggestion is not None:
        assert found_suggestion is not None and suggestion in found_suggestion


@pytest.mark.parametrize(
    ("field", "message", "suggestion"),
    [
        ("with: [a]", "Expected a mapping, found a list.", None),
        ("needs: extract", "Expected a list, found a string.", "Write [extract]."),
        ("needs:", "Expected a list, found null.", "Give it a value, or remove the field"),
        ("needs: [1]", "Expected a string, found an integer.", "Put quotes around it."),
        ("retries: -1", "Expected 0 or more, found -1.", None),
        ("retries: 1.5", "Expected an integer, found a number.", None),
        ("retries: true", "Expected an integer, found a boolean.", None),
        ('retries: "3"', "Expected an integer, found a string.", "Remove the quotes."),
        (
            "retry_delay: 5 min",
            '"5 min" is not a duration.',
            'Write it like "5m", "1h30m" or "PT1H".',
        ),
        ("retry_delay: P1M", '"P1M" is not a duration.', 'Write it like "5m", "1h30m" or "PT1H".'),
        ("retry_delay: 300", "Expected a duration, found an integer.", 'Write "300s" for seconds.'),
        (
            "retry_delay: 1.5",
            "Expected a duration, found a number.",
            'Write it like "5m", "1h30m" or "PT1H".',
        ),
        ("retry_delay: 36501d", '"36501d" is too long.', "Use up to 36500d."),
        ("retry_delay: 99999999999d", '"99999999999d" is too long.', "Use up to 36500d."),
        ("execution_timeout: 0s", "A timeout must be longer than zero.", "Use at least 1s."),
        (
            "execution_timeout: [1h]",
            "Expected a duration, found a list.",
            'Write it like "5m", "1h30m" or "PT1H".',
        ),
        (
            "retry_exponential_backoff: true",
            "Expected a number, found a boolean.",
            "Write 2 to double the delay",
        ),
        ("retry_exponential_backoff: -1", "Expected 0 or more, found -1.", None),
        ("retry_exponential_backoff: .inf", "Expected a finite number, found inf.", None),
        ('retry_exponential_backoff: "2"', "Expected a number, found a string.", None),
        ("trigger_rule: al_done", 'Unknown trigger rule "al_done".', 'Did you mean "all_done"?'),
        ("trigger_rule: ALL_DONE", 'Unknown trigger rule "ALL_DONE".', 'Did you mean "all_done"?'),
        ("trigger_rule: xyz", 'Unknown trigger rule "xyz".', '"none_skipped" or "always".'),
        ('pool: ""', "The name is empty.", "Write a name, or remove the field."),
        (f"queue: {'q' * 257}", "The name is longer than 256 characters.", "Shorten it."),
        ("pool_slots: 0", "Expected 1 or more, found 0.", None),
        ("max_active_tis_per_dag: 0", "Expected 1 or more, found 0.", None),
        (
            "priority_weight: 2147483648",
            "Expected 2147483647 or less, found 2147483648.",
            None,
        ),
        ('depends_on_past: "true"', "Expected a boolean, found a string.", "Write true or false"),
        ("doc_md: 5", "Expected a string, found an integer.", "Put quotes around it."),
        ("needs:", "Expected a list, found null.", "or remove the field"),
    ],
)
def test_an_invalid_task_value_is_explained(
    tmp_path: Path, field: str, message: str, suggestion: str | None
) -> None:
    code, line, found_message, found_suggestion = the_problem(tmp_path, in_task(field))
    assert (code, line, found_message) == ("DF008", 6, message)
    if suggestion is not None:
        assert found_suggestion is not None and suggestion in found_suggestion


@pytest.mark.parametrize(
    ("content", "code", "line", "message", "suggestion"),
    [
        ("", "DF008", None, "The file is empty.", None),
        ("- a\n", "DF008", 1, "Expected a mapping, found a list.", None),
        (f"{PIPELINE}{TASKS}", "DF007", 1, 'Missing field "version".', None),
        (f"version: 1\n{TASKS}", "DF007", 1, 'Missing field "pipeline".', None),
        (f"version: 1\n{PIPELINE}", "DF007", 1, 'Missing field "tasks".', None),
        (
            f'version: "1"\n{PIPELINE}{TASKS}',
            "DF008",
            1,
            "Expected an integer, found a string.",
            "Remove the quotes.",
        ),
        (
            f"version: 1\n{PIPELINE}tasks: {{}}\n",
            "DF008",
            3,
            "A pipeline needs at least one task.",
            None,
        ),
        (
            f"version: 1\n{PIPELINE}tasks:\n  t:\n    retries: 1\n",
            "DF007",
            4,
            'Missing field "uses".',
            None,
        ),
        (
            f"version: 1\n{PIPELINE}tasks:\n  load.all: {{uses: empty.run@1}}\n",
            "DF008",
            4,
            '"load.all" is not a valid task ID.',
            'Use up to 250 letters, digits, "_" and "-".',
        ),
        (
            f"version: 1\n{PIPELINE}tasks:\n  t:\n",
            "DF008",
            4,
            "Expected a mapping, found null.",
            "Give it a value, or remove the field if it is optional.",
        ),
    ],
)
def test_a_problem_with_the_layout_is_located(
    tmp_path: Path,
    content: str,
    code: str,
    line: int | None,
    message: str,
    suggestion: str | None,
) -> None:
    assert the_problem(tmp_path, content) == (code, line, message, suggestion)


def test_an_unsupported_version_is_the_only_problem_reported(tmp_path: Path) -> None:
    checked, (diagnostic,) = check(tmp_path, "version: 2\nanything: {else: true}\n")
    assert checked is None
    assert (diagnostic.code, diagnostic.location.column) == ("DF009", 10)
    assert diagnostic.message == "Schema version 2 is not supported."


def test_all_problems_in_a_file_are_reported_together(tmp_path: Path) -> None:
    content = (
        "version: 1\n"
        "pipeline:\n"
        "  schedule: '@dialy'\n"
        "  start_date: 2026-01-01\n"
        "tasks:\n"
        "  a:\n"
        "    use: empty.run@1\n"
        "    needs: [1]\n"
        "extra: 1\n"
    )
    _, diagnostics = check(tmp_path, content)
    assert [(d.code, d.location.line, ".".join(map(str, d.path))) for d in diagnostics] == [
        ("DF007", 2, "pipeline.name"),
        ("DF008", 3, "pipeline.schedule"),
        ("DF006", 7, "tasks.a.use"),
        ("DF008", 8, "tasks.a.needs.0"),
        ("DF006", 9, "extra"),
    ]


def test_later_checks_get_the_parts_without_problems(tmp_path: Path) -> None:
    content = (
        "version: 1\n"
        "pipeline: {name: a, schedule: 5, start_date: 2026-01-01}\n"
        "tasks:\n"
        "  good: {uses: empty.run@1, needs: [bad_needs]}\n"
        "  bad_needs: {uses: empty.run@1, needs: [1], with: {x: 1}}\n"
        "  bad_with: {uses: empty.run@1, with: 3}\n"
        "  no_uses: {retries: -1}\n"
        "  not_a_task: 7\n"
    )
    checked, _ = check(tmp_path, content)
    assert checked is not None
    assert checked.content is None
    assert checked.dag_id == "a"
    assert checked.tasks == {
        "good": UsableTask("empty.run@1", {}, ["bad_needs"]),
        "bad_needs": UsableTask("empty.run@1", {"x": 1}, None),
        "bad_with": UsableTask("empty.run@1", None, []),
        "no_uses": UsableTask(None, {}, []),
        "not_a_task": UsableTask(None, None, None),
    }


@pytest.mark.parametrize("name", ["name: 1", "name: a b"])
def test_an_invalid_dag_id_is_not_passed_on(tmp_path: Path, name: str) -> None:
    checked, _ = check(tmp_path, in_pipeline(name))
    assert checked is not None and checked.dag_id is None


def test_braces_in_a_value_are_kept_in_the_message(tmp_path: Path) -> None:
    _, _, message, _ = the_problem(tmp_path, in_pipeline('name: "{x}{0}"'))
    assert message == '"{x}{0}" is not a valid DAG ID.'


def test_the_task_settings_are_read(tmp_path: Path) -> None:
    fields = (
        "retry_delay: PT5M",
        "retry_exponential_backoff: 2",
        "execution_timeout: 1h30m",
        "trigger_rule: none_failed",
        "pool: warehouse",
        "pool_slots: 2",
        "queue: large",
        "priority_weight: -5",
        "depends_on_past: false",
        "max_active_tis_per_dag: 1",
        "doc_md: |\n      # Load\n      Loads the orders.",
    )
    task = content_of(tmp_path, in_task("\n    ".join(fields))).tasks["t"]
    assert task.model_dump(exclude_unset=True, exclude={"uses"}) == {
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": 2.0,
        "execution_timeout": timedelta(minutes=90),
        "trigger_rule": "none_failed",
        "pool": "warehouse",
        "pool_slots": 2,
        "queue": "large",
        "priority_weight": -5,
        "depends_on_past": False,
        "max_active_tis_per_dag": 1,
        "doc_md": "# Load\nLoads the orders.\n",
    }


def test_the_docs_list_every_trigger_rule() -> None:
    page = (ROOT / "docs/schema.md").read_text(encoding="utf-8")
    (sentence,) = re.findall(r"^`trigger_rule` is one of (.*?)\. ", page, flags=re.MULTILINE)
    assert tuple(re.findall(r"`(\w+)`", sentence)) == TRIGGER_RULES


@pytest.mark.parametrize(
    "fields",
    [
        "type: string, default: ''",
        "type: string, enum: [eu, us], default: us, description: Where.",
        "type: integer, minimum: 1, maximum: 5, default: 5",
        "type: number, minimum: 0.5, default: 1",
        "type: number, enum: [1, 2.5], default: 2.5",
        "type: boolean, default: false",
        "type: array, default: [a, {b: 1}]",
        "type: object, default: {a: [1, null]}",
        # The value is optional.
        "type: integer, enum: [1, 2], minimum: 1, default: null",
    ],
)
def test_these_params_are_valid_with_a_schedule(tmp_path: Path, fields: str) -> None:
    content_of(tmp_path, in_param(fields, schedule="'@daily'"))


@pytest.mark.parametrize(
    ("fields", "code", "message", "suggestion"),
    [
        ("default: 1", "DF007", 'Missing field "type".', None),
        ("type: string, defualt: a", "DF006", 'Unknown field "defualt".', '"default"?'),
        ("type: int", "DF008", 'Unknown param type "int".', 'Did you mean "integer"?'),
        ("type: xyz", "DF008", 'Unknown param type "xyz".', '"array" or "object".'),
        ("type: strin", "DF008", 'Unknown param type "strin".', 'Did you mean "string"?'),
        ("type: string, default: 5", "DF008", "Expected a string, found an integer.", "quotes"),
        (
            "type: string, default: 2026-01-01",
            "DF008",
            "Expected a string, found a date.",
            "quotes",
        ),
        ("type: integer, default: 5.0", "DF008", "Expected an integer, found a number.", None),
        ("type: integer, default: true", "DF008", "Expected an integer, found a boolean.", None),
        ("type: number, default: .nan", "DF008", "number that is not finite.", None),
        (
            "type: object, default: {a: [2026-01-01]}",
            "DF008",
            "Expected a JSON value, found a date at ['a'][0].",
            None,
        ),
        ("type: string, enum: []", "DF008", "The list is empty.", "Add a value"),
        ("type: string, enum: [a, 1]", "DF008", "Expected a string, found an integer.", "quotes"),
        ("type: boolean, enum: [true]", "DF008", "cannot have a list of allowed", "Remove"),
        (
            "type: string, enum: [eu, us], default: uk",
            "DF008",
            'The default "uk" is not in "enum".',
            'Use "eu" or "us".',
        ),
        ("type: string, minimum: 1", "DF008", 'type "string" cannot have a minimum.', "Remove"),
        ("type: integer, minimum: 1.5", "DF008", "Expected an integer, found a number.", None),
        ("type: integer, maximum: ", "DF008", "Expected a number, found null.", "or remove"),
        (
            "type: integer, minimum: 5, maximum: 1",
            "DF008",
            "The maximum 1 is below the minimum 5.",
            None,
        ),
        (
            "type: integer, minimum: 5, default: 4",
            "DF008",
            "The default 4 is below the minimum 5.",
            None,
        ),
        (
            "type: number, maximum: 5, default: 5.5",
            "DF008",
            "The default 5.5 is above the maximum 5.",
            None,
        ),
    ],
)
def test_an_invalid_param_is_explained(
    tmp_path: Path, fields: str, code: str, message: str, suggestion: str | None
) -> None:
    found = the_problem(tmp_path, in_param(fields))
    assert found[:2] == (code, 7)
    assert message in found[2]
    if suggestion is not None:
        assert found[3] is not None and suggestion in found[3]


def test_a_param_without_a_default_needs_a_person(tmp_path: Path) -> None:
    content_of(tmp_path, in_param("type: string"))
    checked, (diagnostic,) = check(tmp_path, in_param("type: string", schedule="'@daily'"))
    assert checked is not None and checked.content is None
    assert (diagnostic.code, diagnostic.location.line) == ("DF008", 7)
    assert diagnostic.path == ("pipeline", "params", "p")
    assert diagnostic.message == 'Param "p" has no default, and the pipeline has a schedule.'


@pytest.mark.parametrize("schedule", ["5", "'@dialy'"])
def test_a_wrong_schedule_says_nothing_about_the_params(tmp_path: Path, schedule: str) -> None:
    _, (diagnostic,) = check(tmp_path, in_param("type: string", schedule=schedule))
    assert diagnostic.path == ("pipeline", "schedule")


def test_the_continuous_schedule_allows_one_active_run(tmp_path: Path) -> None:
    def content(runs: str) -> str:
        return in_pipeline("schedule: '@continuous'").replace("  name: a", f"  name: a{runs}")

    content_of(tmp_path, content(""))
    content_of(tmp_path, content("\n  max_active_runs: 1"))
    _, (diagnostic,) = check(tmp_path, content("\n  max_active_runs: 2"))
    assert diagnostic.path == ("pipeline", "max_active_runs")
    assert diagnostic.message == 'The schedule "@continuous" allows one active run, found 2.'


def documented_examples() -> list[tuple[str, str]]:
    """Return the part of the schema and the text of each example in the tables of fields."""
    page = (ROOT / "docs/schema.md").read_text(encoding="utf-8")
    examples = []
    for section in ("Pipeline", "Params", "Tasks"):
        text = re.split(rf"^##+ {section}$", page, flags=re.MULTILINE)[1]
        table = re.split(r"^##", text, flags=re.MULTILINE)[0]
        rows = re.findall(
            r"^\| `(\w+)` \| [^|]+ \| (?:Yes|No) \|[^|]*\| `([^|]+)` \|", table, flags=re.MULTILINE
        )
        examples += [(section, f"{name}: {example}") for name, example in rows]
    return examples


def test_every_documented_example_is_valid(tmp_path: Path) -> None:
    examples = documented_examples()
    fields = [len(field_names(model)) for model in (PipelineSettings, ParamSettings, TaskSettings)]
    assert len(examples) == sum(fields)
    for section, field in examples:
        if section == "Pipeline":
            content = in_pipeline(field)
        elif section == "Params":
            content = in_param(field if field.startswith("type:") else f"type: integer, {field}")
        elif field.startswith("uses:"):
            content = in_task(field).replace("    uses: empty.run@1\n", "")
        else:
            content = in_task(field)
        content_of(tmp_path, content)


def test_defaults_hold_exactly_the_task_settings() -> None:
    assert tuple(TaskDefaults.model_fields) == TASK_SETTINGS


@pytest.mark.parametrize(
    ("field", "code", "message", "suggestion"),
    [
        ("retires: 3", "DF006", 'Unknown field "retires".', 'Did you mean "retries"?'),
        ("needs: [a]", "DF006", 'Unknown field "needs".', None),
        ("retries: -1", "DF008", "Expected 0 or more, found -1.", None),
        ("retry_delay: 5", "DF008", "Expected a duration, found an integer.", 'Write "5s"'),
    ],
)
def test_an_invalid_default_is_explained_once(
    tmp_path: Path, field: str, code: str, message: str, suggestion: str | None
) -> None:
    # The second task inherits the default, and has no problem of its own.
    tasks = "tasks: {t: {uses: empty.run@1}, u: {uses: empty.run@1}}\n"
    found = the_problem(tmp_path, f"version: 1\n{PIPELINE}defaults:\n  {field}\n{tasks}")
    assert found[:3] == (code, 4, message)
    assert found[3] == suggestion or (suggestion and found[3] and suggestion in found[3])


@pytest.mark.parametrize("name", TASK_SETTINGS)
def test_null_is_a_task_setting_that_removes_an_inherited_value(tmp_path: Path, name: str) -> None:
    content = in_task(f"{name}: null").replace("tasks:", f"defaults: {{{name}: null}}\ntasks:")
    checked = content_of(tmp_path, content)
    assert checked.tasks["t"].model_fields_set == {"uses", name}
    assert checked.defaults.model_fields_set == {name}
