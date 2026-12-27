"""The Typer application that every command is added to."""

from importlib.metadata import version
from typing import Annotated

import typer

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
