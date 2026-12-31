"""Checks on the schema command."""

import json
from pathlib import Path

from typer.testing import CliRunner

from dagfoundry.cli.app import app
from dagfoundry.cli.exit_codes import ExitCode


def test_the_schemas_of_a_project_are_written(tmp_path: Path) -> None:
    (tmp_path / "dagfoundry.yaml").write_text(
        "version: 1\ncallables: {clean_orders: jobs:clean}\n", encoding="utf-8"
    )
    folder = tmp_path / "pipelines"
    folder.mkdir()
    output = tmp_path / ".vscode/dagfoundry"
    # The second run replaces the files of the first.
    for _ in range(2):
        result = CliRunner().invoke(app, ["schema", str(folder), "--output", str(output)])
        assert result.exit_code == 0, result.output
    assert sorted(file.name for file in output.iterdir()) == [
        "pipeline.schema.json",
        "project.schema.json",
    ]
    text = (output / "pipeline.schema.json").read_text(encoding="utf-8")
    assert json.loads(text)["$schema"] == "http://json-schema.org/draft-07/schema#"
    assert '"clean_orders"' in text


def test_a_broken_project_file_is_reported_and_nothing_is_written(tmp_path: Path) -> None:
    (tmp_path / "dagfoundry.yaml").write_text("version: 1\ncallable: {}\n", encoding="utf-8")
    output = tmp_path / "out"
    result = CliRunner().invoke(app, ["schema", str(tmp_path), "--output", str(output)])
    assert result.exit_code == ExitCode.INPUT_ERRORS
    assert "DF006" in result.output
    assert not output.exists()


def test_a_folder_that_does_not_exist_is_refused(tmp_path: Path) -> None:
    result = CliRunner().invoke(app, ["schema", str(tmp_path / "no"), "--output", str(tmp_path)])
    assert result.exit_code == ExitCode.USAGE_ERROR
