"""The Typer application that every command is added to."""

from enum import StrEnum
from importlib.metadata import version
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console

from dagfoundry.cli.exit_codes import ExitCode
from dagfoundry.compiler.compiler import compile_pipelines
from dagfoundry.core.diagnostics import render_json, render_text

app = typer.Typer(no_args_is_help=True, add_completion=False)


def show_version(requested: bool) -> None:
    """Print the installed version and stop."""
    if requested:
        typer.echo(f"dagfoundry {version('dagfoundry')}")
        raise typer.Exit()


@app.callback()
def dagfoundry(
    version: Annotated[
        bool,
        typer.Option(
            "--version", callback=show_version, is_eager=True, help="Show the version and exit."
        ),
    ] = False,
) -> None:
    """Configuration compiler for Apache Airflow DAGs."""


class OutputFormat(StrEnum):
    """How a command writes its result."""

    TEXT = "text"
    JSON = "json"


@app.command()
def validate(
    paths: Annotated[
        list[Path], typer.Argument(help="Pipeline files, and folders to search for them.")
    ],
    output_format: Annotated[
        OutputFormat, typer.Option("--format", help="Text for people or JSON for tools.")
    ] = OutputFormat.TEXT,
) -> None:
    """Check pipeline files without Airflow, and report every error in them."""
    result = compile_pipelines(paths)
    if output_format is OutputFormat.JSON:
        # Bytes, so that a pipe on Windows gets UTF-8 too.
        typer.echo(render_json(result.diagnostics).encode("utf-8"))
    else:
        note = "Airflow provider checks have not run."
        render_text(result.diagnostics, Console(), note)
    if result.has_errors:
        raise typer.Exit(ExitCode.INPUT_ERRORS)
