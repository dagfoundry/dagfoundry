"""Checks on the command line itself, before any command is added."""

import os
import shutil
import subprocess
import sys
import sysconfig
from importlib.metadata import version

import pytest

# Typer adds colour codes inside option names when it sees any of these.
COLOUR_VARIABLES = {"FORCE_COLOR", "GITHUB_ACTIONS", "PY_COLORS"}

# Stands in for later commands: one that finds errors in its input and one with a bug.
ADD_COMMANDS = """
import typer

from dagfoundry.cli.__main__ import main
from dagfoundry.cli.app import app
from dagfoundry.cli.exit_codes import ExitCode


@app.command()
def reject():
    raise typer.Exit(ExitCode.INPUT_ERRORS)


@app.command()
def crash():
    raise RuntimeError("a bug")


main()
"""

BREAK_THE_INSTALLATION = """
import sys

sys.modules["typer"] = None  # Importing Typer now raises.

from dagfoundry.cli.__main__ import main

main()
"""


def run(*command: str) -> subprocess.CompletedProcess[str]:
    """Run a command with plain output of a fixed width."""
    env = {name: value for name, value in os.environ.items() if name not in COLOUR_VARIABLES}
    env["COLUMNS"] = "80"
    return subprocess.run(command, check=False, capture_output=True, text=True, env=env)


def installed_script() -> str:
    """Find the dagfoundry command that belongs to the Python running the tests."""
    script = shutil.which("dagfoundry", path=sysconfig.get_path("scripts"))
    assert script is not None, "the dagfoundry command is not installed"
    return script


def test_help_describes_the_command() -> None:
    result = run(installed_script(), "--help")
    assert result.returncode == 0, result.stderr
    assert "Usage: dagfoundry" in result.stdout
    assert "--version" in result.stdout


@pytest.mark.parametrize("as_module", [False, True])
def test_version_is_the_installed_one(as_module: bool) -> None:
    command = [sys.executable, "-m", "dagfoundry.cli"] if as_module else [installed_script()]
    result = run(*command, "--version")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == f"dagfoundry {version('dagfoundry')}"


def test_no_arguments_shows_the_help_as_wrong_usage() -> None:
    result = run(installed_script())
    assert result.returncode == 2
    assert "Usage: dagfoundry" in result.stdout


@pytest.mark.parametrize("argument", ["--unknown", "unknown"])
def test_wrong_usage_exits_with_2(argument: str) -> None:
    result = run(installed_script(), argument)
    assert result.returncode == 2
    assert argument in result.stderr


def test_input_errors_exit_with_1() -> None:
    result = run(sys.executable, "-c", ADD_COMMANDS, "reject")
    assert result.returncode == 1, result.stderr
    assert result.stderr == ""


def test_a_crash_exits_with_70_and_keeps_the_traceback() -> None:
    result = run(sys.executable, "-c", ADD_COMMANDS, "crash")
    assert result.returncode == 70
    assert "Traceback (most recent call last)" in result.stderr
    assert "RuntimeError: a bug" in result.stderr


def test_a_broken_installation_counts_as_a_crash() -> None:
    result = run(sys.executable, "-c", BREAK_THE_INSTALLATION, "--help")
    assert result.returncode == 70
    assert "import of typer halted" in result.stderr
