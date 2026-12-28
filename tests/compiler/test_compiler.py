"""Checks on the whole path from files to models."""

import shutil
from pathlib import Path

import pytest

from dagfoundry.compiler.compiler import Compilation, compile_pipelines, find_pipeline
from dagfoundry.core.diagnostics import DiagnosticCollector
from dagfoundry.core.models import FieldKey
from dagfoundry.parsers.yaml import ParsedFile, parse_yaml

CUSTOMER = Path(__file__).parents[2] / "examples/customer.yaml"

VALID = """\
version: 1
pipeline: {name: NAME, schedule: null, start_date: "2026-01-01"}
tasks:
  extract: {uses: empty.run@1}
"""
CALLS_LOAD = VALID + "  load: {uses: python.call@1, with: {callable: load}, needs: [extract]}\n"


def write(folder: Path, **files: str) -> None:
    """Write each file as <name>.yaml, with its own name as the DAG ID."""
    for name, content in files.items():
        text = content.replace("NAME", name)
        (folder / f"{name}.yaml").write_text(text, encoding="utf-8")


def problems(compilation: Compilation) -> list[tuple[str, str, int | None]]:
    return [
        (diagnostic.code, Path(diagnostic.location.file).name, diagnostic.location.line)
        for diagnostic in compilation.diagnostics
    ]


def dag_ids(compilation: Compilation) -> list[str]:
    return [pipeline.model.dag_id for pipeline in compilation.pipelines]


def test_a_valid_folder_gives_its_pipelines_in_order_of_dag_id(tmp_path: Path) -> None:
    write(tmp_path, a=VALID.replace("NAME", "zebra"), b=VALID.replace("NAME", "apple"))
    compilation = compile_pipelines([tmp_path])
    assert compilation.diagnostics == ()
    assert not compilation.has_errors
    assert dag_ids(compilation) == ["apple", "zebra"]
    assert compilation.pipelines[0].file == tmp_path / "b.yaml"


def test_a_compiled_pipeline_can_be_explained(tmp_path: Path) -> None:
    file = shutil.copy(CUSTOMER, tmp_path)
    (pipeline,) = compile_pipelines([Path(file)]).pipelines
    location = pipeline.source_map[FieldKey("customer_pipeline", "extract", ("with", "query"))]
    assert (Path(location.file).name, location.line) == ("customer.yaml", 18)


def test_all_independent_errors_in_a_folder_are_reported_together(tmp_path: Path) -> None:
    write(
        tmp_path,
        syntax="version: [\n",
        repeated="version: 1\nversion: 1\n",
        shape=VALID + "extra: 1\n",
        reference=VALID + "  load: {uses: empty.run@1, needs: [extractt]}\n",
        cycle=VALID
        + "  a: {uses: empty.run@1, needs: [b]}\n"
        + "  b: {uses: empty.run@1, needs: [a]}\n",
        operation=VALID + "  load: {uses: shell.run@1, with: {comand: ls}}\n",
        same_one=VALID.replace("NAME", "same"),
        same_two=VALID.replace("NAME", "same"),
        good=VALID,
    )
    compilation = compile_pipelines([tmp_path])
    found = problems(compilation)
    assert [(code, file) for code, file, _ in found] == [
        ("DF203", "cycle.yaml"),
        ("DF304", "operation.yaml"),
        ("DF101", "reference.yaml"),
        ("DF004", "repeated.yaml"),
        ("DF102", "same_two.yaml"),
        ("DF006", "shape.yaml"),
        ("DF002", "syntax.yaml"),
    ]
    assert compilation.has_errors
    # Neither of the two files with the same DAG ID can be used.
    assert dag_ids(compilation) == ["good"]


def test_different_problems_in_one_file_are_reported_together(tmp_path: Path) -> None:
    content = VALID + (
        "  broken: {uses: 5, needs: [extractt], retries: -1}\n"
        "  other: {uses: shell.rum@1, needs: [broken]}\n"
    )
    write(tmp_path, a=content)
    assert problems(compile_pipelines([tmp_path])) == [
        ("DF008", "a.yaml", 5),
        ("DF101", "a.yaml", 5),
        ("DF008", "a.yaml", 5),
        ("DF301", "a.yaml", 6),
    ]


def test_a_registered_callable_is_known_to_the_whole_project(tmp_path: Path) -> None:
    (tmp_path / "team").mkdir()
    write(tmp_path, dagfoundry="version: 1\ncallables: {load: sales.tasks:load}\n")
    write(tmp_path / "team", a=CALLS_LOAD)
    compilation = compile_pipelines([tmp_path / "team"])
    assert compilation.diagnostics == ()
    assert compilation.pipelines[0].callables.import_path("load") == "sales.tasks:load"


def test_an_unregistered_callable_is_an_error(tmp_path: Path) -> None:
    write(tmp_path, a=CALLS_LOAD)
    compilation = compile_pipelines([tmp_path])
    assert problems(compilation) == [("DF305", "a.yaml", 5)]
    assert compilation.pipelines == ()


@pytest.mark.parametrize("project", ["version: 1\ncallables: {load: wrong}\n", "version: ["])
def test_a_broken_project_file_does_not_make_its_callables_unknown(
    tmp_path: Path, project: str
) -> None:
    # The second pipeline has a mistake that does not depend on the project file.
    write(tmp_path, dagfoundry=project, a=CALLS_LOAD, b=VALID.replace("empty.run", "empty.ru"))
    compilation = compile_pipelines([tmp_path])
    files = [file for _, file, _ in problems(compilation)]
    assert files == ["b.yaml", "dagfoundry.yaml"]
    assert compilation.pipelines == ()


def test_the_project_file_can_be_named_directly(tmp_path: Path) -> None:
    write(tmp_path, dagfoundry="version: 1\ncallable: {}\n", a=VALID)
    compilation = compile_pipelines([tmp_path / "a.yaml", tmp_path / "dagfoundry.yaml"])
    assert problems(compilation) == [("DF006", "dagfoundry.yaml", 2)]


def test_a_missing_file_is_an_error_even_if_it_is_named_like_a_project_file(
    tmp_path: Path,
) -> None:
    for name in ("missing.yaml", "dagfoundry.yaml"):
        assert problems(compile_pipelines([tmp_path / name])) == [("DF001", name, None)]


def test_the_order_of_the_inputs_does_not_change_the_result(tmp_path: Path) -> None:
    write(tmp_path, a=VALID, b=VALID.replace("NAME", "a"), c=VALID, d="version: [\n")
    files = sorted(tmp_path.iterdir())
    first, second = compile_pipelines(files), compile_pipelines(reversed(files))
    assert first.diagnostics == second.diagnostics
    assert [pipeline.model for pipeline in first.pipelines] == [
        pipeline.model for pipeline in second.pipelines
    ]


def test_finding_a_pipeline_parses_only_the_files_that_mention_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(tmp_path, orders=VALID, orders_eu=VALID, customers=VALID, broken="version: [\n")
    parsed: list[str] = []

    def record(file: Path, collector: DiagnosticCollector) -> ParsedFile | None:
        parsed.append(file.name)
        return parse_yaml(file, collector)

    monkeypatch.setattr("dagfoundry.compiler.compiler.parse_yaml", record)
    pipeline = find_pipeline(tmp_path, "orders")
    assert pipeline is not None
    assert pipeline.model.dag_id == "orders"
    assert parsed == ["orders.yaml", "orders_eu.yaml"]


def test_an_error_in_another_file_that_mentions_the_dag_id_is_ignored(tmp_path: Path) -> None:
    write(tmp_path, orders=VALID, broken="# Runs after orders\nversion: [\n")
    pipeline = find_pipeline(tmp_path, "orders")
    assert pipeline is not None
    assert pipeline.file == tmp_path / "orders.yaml"


def test_a_pipeline_that_is_unknown_broken_or_ambiguous_is_not_found(tmp_path: Path) -> None:
    twice = VALID.replace("NAME", "twice")
    write(tmp_path, a=twice, b=twice, invalid=VALID.replace("empty.run", "empty.walk"))
    assert find_pipeline(tmp_path, "missing") is None
    assert find_pipeline(tmp_path, "invalid") is None
    assert find_pipeline(tmp_path, "twice") is None


@pytest.mark.parametrize("operators", ["{copy: acme.Copy, load: wrong}", "["])
def test_a_broken_project_file_does_not_make_its_operator_classes_unlisted(
    tmp_path: Path, operators: str
) -> None:
    write(
        tmp_path,
        dagfoundry=f"version: 1\noperators: {operators}\n",
        a=VALID + "  copy: {uses: airflow.operator@1, with: {class: copy}}\n",
    )
    (diagnostic,) = compile_pipelines([tmp_path]).diagnostics
    assert Path(diagnostic.location.file).name == "dagfoundry.yaml"
