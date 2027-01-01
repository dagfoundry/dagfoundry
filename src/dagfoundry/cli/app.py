"""The Typer application that every command is added to."""

import json
from enum import StrEnum
from importlib.metadata import version
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console

from dagfoundry.cli.exit_codes import ExitCode
from dagfoundry.cli.starter import STARTER_FILES
from dagfoundry.compiler.compiler import Compilation, compile_pipelines
from dagfoundry.compiler.diff import (
    PlanComparison,
    compare_paths,
    render_diff_json,
    render_diff_markdown,
    render_diff_text,
)
from dagfoundry.compiler.editor import editor_schemas, render_schema
from dagfoundry.compiler.project import read_project
from dagfoundry.compiler.revision import read_revision
from dagfoundry.compiler.risk import ChangeClass
from dagfoundry.core.diagnostics import render_json, render_text
from dagfoundry.exporters.python import ExportError, export_pipelines
from dagfoundry.migration.dagfactory import DagFactoryReading, read_dag_factory
from dagfoundry.migration.plan import compare_dag_factory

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


class SourceFormat(StrEnum):
    """What the files of a command are written for."""

    DAGFOUNDRY = "dagfoundry"
    DAG_FACTORY = "dag-factory"


FromOption = Annotated[
    SourceFormat, typer.Option("--from", help="The tool that the files are written for.")
]


class PlanFormat(StrEnum):
    """Output format for `dagfoundry plan`."""

    TEXT = "text"
    JSON = "json"
    MARKDOWN = "markdown"


def check_defaults_folder(option: str, folder: Path | None, source: SourceFormat) -> None:
    """Refuse a folder that does not exist, or that nothing would use."""
    if folder is not None and source is not SourceFormat.DAG_FACTORY:
        raise typer.BadParameter("It needs --from dag-factory.", param_hint=option)
    if folder is not None and not folder.is_dir():
        raise typer.BadParameter(f"{folder} is not a folder.", param_hint=option)


def mention_warnings(start: str, count: int, source: SourceFormat) -> None:
    """Say on stderr that there are warnings, so that tools can still read the output."""
    if count:
        noun = "warning" if count == 1 else "warnings"
        typer.echo(
            f"{start} {count} {noun}. Run dagfoundry validate --from {source} to see them.",
            err=True,
        )


@app.command()
def validate(
    paths: Annotated[
        list[Path], typer.Argument(help="Pipeline files, and folders to search for them.")
    ],
    output_format: Annotated[
        OutputFormat, typer.Option("--format", help="Text for people or JSON for tools.")
    ] = OutputFormat.TEXT,
    source_format: FromOption = SourceFormat.DAGFOUNDRY,
    defaults_folder: Annotated[
        Path | None,
        typer.Option(
            help="For dag-factory: its defaults_config_path, where the search for defaults.yml "
            "ends. By default this is the folder that is checked.",
        ),
    ] = None,
) -> None:
    """Check pipeline files without Airflow, and report every error in them."""
    check_defaults_folder("--defaults-folder", defaults_folder, source_format)
    result: Compilation | DagFactoryReading
    if source_format is SourceFormat.DAG_FACTORY:
        result = read_dag_factory(paths, defaults_folder)
    else:
        result = compile_pipelines(paths)
    if output_format is OutputFormat.JSON:
        # Bytes, so that a pipe on Windows gets UTF-8 too.
        typer.echo(render_json(result.diagnostics).encode("utf-8"))
    else:
        note = "Airflow provider checks have not run."
        render_text(result.diagnostics, Console(), note)
    if result.has_errors:
        raise typer.Exit(ExitCode.INPUT_ERRORS)


@app.command()
def init(
    folder: Annotated[Path, typer.Argument(help="The folder to create the project in.")],
) -> None:
    """Create a starter project with one pipeline and a test for it."""
    files = {folder / name: content for name, content in STARTER_FILES.items()}
    # Checked before writing anything, so that a refusal leaves the folder as it was.
    for file in files:
        if file.exists():
            raise typer.BadParameter(f"{file} already exists.", param_hint="FOLDER")
    for file, content in files.items():
        try:
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(content, encoding="utf-8", newline="\n")
        except OSError as error:
            raise typer.BadParameter(
                f"Cannot create {file}: {error.strerror}.", param_hint="FOLDER"
            ) from None
        typer.echo(f"Created {file}")
    typer.echo(f"\nNext: dagfoundry validate {folder / 'pipelines'}")


@app.command()
def schema(
    folder: Annotated[
        Path,
        typer.Argument(
            exists=True,
            file_okay=False,
            help="A folder of the project. Its dagfoundry.yaml, there or in a folder above, gives "
            "the catalogs, callables and operator classes.",
        ),
    ],
    output: Annotated[
        Path, typer.Option("--output", "-o", help="Folder to write the two schemas to.")
    ],
) -> None:
    """Write JSON Schemas, which let an editor complete and check the files of a project."""
    project, diagnostics = read_project(folder)
    if diagnostics:
        render_text(diagnostics, Console(), "No files were written.")
        raise typer.Exit(ExitCode.INPUT_ERRORS)
    for name, content in editor_schemas(project).items():
        file = output / name
        try:
            output.mkdir(parents=True, exist_ok=True)
            file.write_text(render_schema(content), encoding="utf-8", newline="\n")
        except OSError as error:
            raise typer.BadParameter(
                f"Cannot write {file}: {error.strerror}.", param_hint="--output"
            ) from None
        typer.echo(f"Wrote {file}")


@app.command()
def export(
    paths: Annotated[
        list[Path], typer.Argument(help="Pipeline files, and folders to search for them.")
    ],
    output: Annotated[
        Path,
        typer.Option("--output", "-o", help="Folder to write exported DAG files and manifest."),
    ],
    tracking: Annotated[
        bool,
        typer.Option(
            "--tracking/--no-tracking",
            help="Attach container-backed pipeline run tracking via attach_run_tracking(dag).",
        ),
    ] = False,
    require_digest: Annotated[
        bool,
        typer.Option(
            "--require-digest",
            help="Fail unless every container image is pinned to an immutable @sha256 digest.",
        ),
    ] = False,
    output_format: Annotated[
        OutputFormat, typer.Option("--format", help="Text for people or JSON for tools.")
    ] = OutputFormat.TEXT,
) -> None:
    """Export validated pipelines to standalone Python DAG files and a deployment manifest."""
    try:
        result = export_pipelines(
            paths,
            output_dir=output,
            attach_tracking=tracking,
            require_digest=require_digest,
        )
    except ExportError as error:
        typer.echo(f"Export failed: {error}", err=True)
        raise typer.Exit(ExitCode.INPUT_ERRORS) from None

    if result.has_errors:
        if output_format is OutputFormat.JSON:
            typer.echo(render_json(result.diagnostics).encode("utf-8"))
        else:
            render_text(result.diagnostics, Console(), "No files were written.")
        raise typer.Exit(ExitCode.INPUT_ERRORS)

    if output_format is OutputFormat.JSON:
        typer.echo(json.dumps(result.manifest, indent=2, sort_keys=True).encode("utf-8"))
    else:
        count = len(result.exported)
        noun = "pipeline" if count == 1 else "pipelines"
        typer.echo(f"Exported {count} {noun} to {output} (manifest: {output / 'manifest.json'}).")
    mention_warnings("The files have", len(result.diagnostics), SourceFormat.DAGFOUNDRY)


@app.command()
def plan(
    proposed: Annotated[
        list[Path],
        typer.Argument(help="Proposed pipeline files, folders, or canonical plan JSON files."),
    ],
    base: Annotated[
        list[Path] | None,
        typer.Option(
            "--base",
            "-b",
            help="Base pipeline files, folders, or canonical plan JSON files to compare against.",
        ),
    ] = None,
    base_ref: Annotated[
        str | None,
        typer.Option(
            help="Instead of --base: a Git branch, tag or commit to read the same paths from.",
        ),
    ] = None,
    output_format: Annotated[
        PlanFormat,
        typer.Option("--format", help="Text for terminal, JSON for tools, or Markdown for PRs."),
    ] = PlanFormat.TEXT,
    source_format: FromOption = SourceFormat.DAGFOUNDRY,
    defaults_folder: Annotated[
        Path | None,
        typer.Option(
            help="For dag-factory: the defaults_config_path of the proposed files. By default "
            "this is the folder that you give."
        ),
    ] = None,
    base_defaults_folder: Annotated[
        Path | None, typer.Option(help="The same for the base files.")
    ] = None,
    fail_on: Annotated[
        list[ChangeClass] | None,
        typer.Option(
            metavar="CLASS",
            help="Exit with 1 if there is a change of this class, such as removed-dag. "
            "Repeat it for more classes.",
        ),
    ] = None,
) -> None:
    """Compare two pipeline revisions and report direct changes and downstream impact."""
    check_defaults_folder("--defaults-folder", defaults_folder, source_format)
    check_defaults_folder("--base-defaults-folder", base_defaults_folder, source_format)
    if bool(base) == (base_ref is not None):
        raise typer.BadParameter("Give one of the two.", param_hint="--base and --base-ref")
    if base_ref is not None and base_defaults_folder is not None:
        raise typer.BadParameter(
            "With --base-ref, --defaults-folder is for both revisions.",
            param_hint="--base-defaults-folder",
        )
    if base_ref is None and (defaults_folder is None) != (base_defaults_folder is None):
        raise typer.BadParameter(
            "Give the folder of both revisions, or of neither.",
            param_hint="--defaults-folder and --base-defaults-folder",
        )

    def compare(base_paths: list[Path], base_defaults: Path | None) -> PlanComparison:
        if source_format is SourceFormat.DAG_FACTORY:
            return compare_dag_factory(base_paths, proposed, base_defaults, defaults_folder)
        return compare_paths(base_paths, proposed)

    try:
        if base_ref is None:
            comparison = compare(base or [], base_defaults_folder)
        else:
            with read_revision(base_ref, proposed) as revision:
                comparison = compare(
                    [revision.existing_path_of(path) for path in proposed],
                    None if defaults_folder is None else revision.path_of(defaults_folder),
                )
                comparison = revision.label(comparison)
    except (OSError, ValueError) as error:
        typer.echo(f"Plan failed: {error}", err=True)
        raise typer.Exit(ExitCode.INPUT_ERRORS) from None

    if comparison.has_errors or comparison.diff is None:
        if output_format is PlanFormat.JSON:
            typer.echo(render_json(comparison.diagnostics).encode("utf-8"))
        else:
            render_text(comparison.diagnostics, Console(), "Plan could not be computed.")
        raise typer.Exit(ExitCode.INPUT_ERRORS)

    if output_format is PlanFormat.JSON:
        typer.echo(render_diff_json(comparison.diff).encode("utf-8"), nl=False)
    elif output_format is PlanFormat.MARKDOWN:
        typer.echo(render_diff_markdown(comparison.diff).encode("utf-8"), nl=False)
    else:
        typer.echo(render_diff_text(comparison.diff), nl=False)
    mention_warnings("The proposed files have", len(comparison.diagnostics), source_format)
    counts = comparison.diff.class_counts
    if refused := [item for item in counts if item in (fail_on or ())]:
        found = ", ".join(f"{item} ({counts[item]})" for item in refused)
        typer.echo(f"Changes that --fail-on refuses: {found}.", err=True)
        raise typer.Exit(ExitCode.INPUT_ERRORS)
