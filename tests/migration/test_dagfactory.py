"""Checks on the reader for dag-factory files. tests/test_corpus.py checks what it reports."""

import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from dagfoundry.core.diagnostics import Severity
from dagfoundry.migration.dagfactory import DagFactoryReading, read_dag_factory
from dagfoundry.parsers.yaml import TaggedValue

CORPUS = Path(__file__).parents[1] / "corpus/dagfactory"
RECORDED = json.loads((CORPUS / "expected.json").read_text(encoding="utf-8"))
OURS, RELEASE = "2e2ca5e", "1.1.0"
FILES = sorted(RECORDED[OURS])


def read_corpus() -> DagFactoryReading:
    # Each of these folders is a DAG folder of its own.
    readings = [read_dag_factory([CORPUS / folder]) for folder in ("airflow3", "rules")]
    return DagFactoryReading(
        tuple(dag for reading in readings for dag in reading.dags),
        tuple(diagnostic for reading in readings for diagnostic in reading.diagnostics),
    )


def as_json(value: object) -> object:
    assert isinstance(value, date), type(value)
    return {"$date": value.isoformat()}


def evaluate(value: Any) -> Any:
    """Work out the lists and texts that the reader keeps as they are written."""
    if isinstance(value, list):
        return [evaluate(item) for item in value]
    if not isinstance(value, dict):
        return value
    if value.get("__type__") == "builtins.list":
        return evaluate(value["items"])
    if "__join__" in value:
        return "".join(value["__join__"])
    return {key: evaluate(item) for key, item in value.items()}


def write(folder: Path, files: dict[str, str]) -> None:
    for name, text in files.items():
        file = folder / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")


def owner(reading: DagFactoryReading, dag_id: str = "d") -> object:
    assert not reading.has_errors, reading.diagnostics
    (config,) = (dag.config for dag in reading.dags if dag.dag_id == dag_id)
    args = config["default_args"]
    assert isinstance(args, dict)
    return args.get("owner")


@pytest.mark.parametrize("file", FILES)
def test_the_merged_dags_are_those_of_dag_factory(file: str) -> None:
    found: dict[str, Any] = {
        dag.dag_id: dict(dag.config) for dag in read_corpus().dags if dag.file == CORPUS / file
    }
    assert evaluate(json.loads(json.dumps(found, default=as_json))) == RECORDED[OURS][file]


def test_every_example_is_compared() -> None:
    files = {
        path.relative_to(CORPUS).as_posix()
        for folder in ("airflow3", "rules")
        for path in (CORPUS / folder).rglob("*.yml")
        if path.name != "defaults.yml"
    }
    assert files == set(FILES) == set(RECORDED[RELEASE])


def test_a_warning_marks_exactly_the_files_that_the_release_merges_differently() -> None:
    warned = {
        Path(diagnostic.location.file).relative_to(CORPUS).as_posix()
        for diagnostic in read_corpus().diagnostics
        if diagnostic.code == "DF402"
    }
    assert warned == {file for file in FILES if RECORDED[OURS][file] != RECORDED[RELEASE][file]}


def test_the_unmodified_examples_have_no_errors() -> None:
    assert not read_corpus().has_errors


def test_each_value_has_the_place_that_it_comes_from() -> None:
    file = CORPUS / "airflow3/example_dag_factory_default_config.yml"
    lines = file.read_text(encoding="utf-8").splitlines()
    (dag,) = (dag for dag in read_dag_factory([file]).dags if dag.dag_id == "machine_learning")

    def line(*path: str | int) -> str:
        return lines[(dag.origins[path].line or 0) - 1].strip()

    assert line("schedule") == "schedule: 0 0 * * *"
    assert line("tasks", "transform", "bash_command") == 'bash_command: "echo transform"'
    # The DAG changes one field of one task, and inherits everything else.
    own = lines.index("machine_learning:") + 1
    assert [path for path, place in dag.origins.items() if (place.line or 0) > own] == [
        ("tasks",),
        ("tasks", "load"),
        ("tasks", "load", "bash_command"),
    ]


def test_a_value_from_a_defaults_file_points_at_that_file(tmp_path: Path) -> None:
    write(
        tmp_path,
        {
            "defaults.yml": "default_args:\n  owner: root\n",
            "d.yml": "d: {tasks: {t: {operator: a.B}}}",
        },
    )
    (dag,) = read_dag_factory([tmp_path]).dags
    place = dag.origins["default_args", "owner"]
    assert (place.file, place.line) == ((tmp_path / "defaults.yml").as_posix(), 2)


def test_nothing_is_imported_or_expanded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    write(
        tmp_path,
        {
            "noisy_module.py": "print('imported')\nclass Operator: ...\n",
            "d.yml": """\
d:
  tasks:
    t:
      operator: noisy_module.Operator
      path: $SECRET_FOLDER/${SECRET_FOLDER}
      pod: {__type__: noisy_module.Operator, a: 1}
      call: !!python/name:noisy_module.Operator ""
""",
        },
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("SECRET_FOLDER", "expanded")
    (dag,) = read_dag_factory([tmp_path]).dags
    assert dag.config["tasks"] == {
        "t": {
            "operator": "noisy_module.Operator",
            "path": "$SECRET_FOLDER/${SECRET_FOLDER}",
            "pod": {"__type__": "noisy_module.Operator", "a": 1},
            "call": TaggedValue("!!python/name:noisy_module.Operator", ""),
        }
    }
    assert capsys.readouterr().out == ""


def test_the_files_do_not_change() -> None:
    before = {path: path.read_bytes() for path in CORPUS.rglob("*") if path.is_file()}
    read_dag_factory([CORPUS])
    assert {path: path.read_bytes() for path in CORPUS.rglob("*") if path.is_file()} == before


DAG = "d: {tasks: {t: {operator: a.B}}}"


def test_the_search_for_defaults_ends_at_the_folder_that_is_checked(tmp_path: Path) -> None:
    write(
        tmp_path,
        {
            "defaults.yml": "default_args: {owner: above}",
            "dags/team/d.yml": DAG,
        },
    )
    assert owner(read_dag_factory([tmp_path])) == "above"
    assert owner(read_dag_factory([tmp_path / "dags"])) is None
    assert owner(read_dag_factory([tmp_path / "dags/team/d.yml"])) is None
    assert owner(read_dag_factory([tmp_path / "dags"], tmp_path)) == "above"
    # The widest of the given folders counts, in any order.
    assert owner(read_dag_factory([tmp_path / "dags", tmp_path])) == "above"


def test_a_defaults_folder_elsewhere_adds_to_the_folder_of_the_file(tmp_path: Path) -> None:
    write(
        tmp_path,
        {
            "shared/defaults.yml": "default_args: {owner: shared, retries: 1}",
            "dags/defaults.yml": "default_args: {owner: between}",
            "dags/team/d.yml": DAG,
        },
    )
    assert owner(read_dag_factory([tmp_path / "dags"], tmp_path / "shared")) == "shared"
    write(tmp_path, {"dags/team/defaults.yaml": "default_args: {owner: closest}"})
    assert owner(read_dag_factory([tmp_path / "dags"], tmp_path / "shared")) == "closest"
    # The other name wins where a folder has both.
    write(tmp_path, {"dags/team/defaults.yml": "default_args: {owner: yml}"})
    assert owner(read_dag_factory([tmp_path / "dags"], tmp_path / "shared")) == "yml"


def test_a_mistake_in_a_shared_default_is_reported_once(tmp_path: Path) -> None:
    default = "default: {tasks: {t: {operator: a.B, dependencies: [x]}}}\n"
    write(tmp_path, {"d.yml": default + "a: {}\nb: {}\nc: {}\n"})
    reading = read_dag_factory([tmp_path])
    assert [diagnostic.code for diagnostic in reading.diagnostics] == ["DF101"]
    assert reading.dags == ()


def test_only_the_dags_with_errors_are_left_out(tmp_path: Path) -> None:
    good, bad = "{tasks: {t: {operator: a.B}}}", "{tasks: {t: {}}}"
    write(
        tmp_path,
        {"a.yml": f"good: {good}\nbad: {bad}\nsame: {good}\n", "b.yml": f"same: {good}\n"},
    )
    reading = read_dag_factory([tmp_path])
    assert [dag.dag_id for dag in reading.dags] == ["good"]
    assert [diagnostic.code for diagnostic in reading.diagnostics] == ["DF007", "DF102"]


def test_an_airflowignore_file_is_a_warning(tmp_path: Path) -> None:
    write(tmp_path, {"team/.airflowignore": "d.yml", "team/d.yml": DAG})
    (diagnostic,) = read_dag_factory([tmp_path]).diagnostics
    assert (diagnostic.code, diagnostic.severity) == ("DF401", Severity.WARNING)
    assert diagnostic.location.file == (tmp_path / "team/.airflowignore").as_posix()


def test_a_folder_with_only_defaults_has_no_dags(tmp_path: Path) -> None:
    write(tmp_path, {"defaults.yml": "default_args: {}"})
    (diagnostic,) = read_dag_factory([tmp_path]).diagnostics
    assert diagnostic.code == "DF005"
