"""Errors that DagFoundry raises in Python code."""

import io
from collections.abc import Iterable

from rich.console import Console

from dagfoundry.core.diagnostics import Diagnostic, render_text


class InvalidPipelineError(Exception):
    """Pipeline files have errors. The text lists every one, as the validate command does."""

    def __init__(self, diagnostics: Iterable[Diagnostic]) -> None:
        self.diagnostics = tuple(diagnostics)
        output = io.StringIO()
        render_text(self.diagnostics, Console(file=output, color_system=None))
        super().__init__(f"The pipeline files have errors.\n{output.getvalue().rstrip()}")
