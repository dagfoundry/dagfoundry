"""Checks on the example files."""

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parents[1]

# The other files in examples/ show features that later versions add.
EXAMPLES = ("examples/customer.yaml", "examples/orders.yaml")


def test_the_examples_pass_the_validate_command() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "dagfoundry.cli", "validate", *EXAMPLES],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    assert (result.returncode, result.stderr) == (0, ""), result.stdout
    assert result.stdout.startswith("No errors.")
