"""Load pipeline files as DAGs, from a Python file in an Airflow DAG folder."""

import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airflow.sdk import DAG


class DAGFactory:
    """Builds the DAGs of a pipeline file, or of every pipeline file in a folder.

    A relative path starts at the folder of the Python file that creates the factory, because
    Airflow does not run in the DAG folder.
    """

    def __init__(self, path: str | os.PathLike[str]) -> None:
        caller = sys._getframe(1).f_globals.get("__file__")
        folder = Path(os.path.abspath(caller)).parent if caller else Path.cwd()
        self._path = folder / path

    def build_all(self) -> dict[str, "DAG"]:
        """Return the DAGs by DAG ID.

        Raise InvalidPipelineError if any file has an error. Airflow then shows the error, while
        building the other files only would make a DAG disappear without one.
        """
        # Importing dagfoundry must work without Airflow, and stay fast for the command line.
        from dagfoundry.airflow.builder import build_dag
        from dagfoundry.compiler.compiler import compile_pipelines
        from dagfoundry.core.exceptions import InvalidPipelineError

        result = compile_pipelines([self._path])
        if result.has_errors:
            raise InvalidPipelineError(result.diagnostics)
        return {
            pipeline.model.dag_id: build_dag(
                pipeline.model, pipeline.callables, folder=pipeline.file.parent
            )
            for pipeline in result.pipelines
        }
