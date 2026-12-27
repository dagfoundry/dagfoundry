"""Checks on the example files, and on what the README says about them."""

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parents[1]

# The other files in examples/ show features that later versions add.
EXAMPLES = ("examples/customer.yaml", "examples/orders.yaml")


def validate(folder: Path, *files: str) -> tuple[int, str]:
    result = subprocess.run(
        [sys.executable, "-m", "dagfoundry.cli", "validate", *files],
        cwd=folder,
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.stderr == ""
    return result.returncode, result.stdout


def test_the_examples_pass_the_validate_command() -> None:
    code, output = validate(ROOT, *EXAMPLES)
    assert code == 0, output
    assert output.startswith("No errors.")


def test_the_quick_start_shows_the_real_output(tmp_path: Path) -> None:
    command = "$ uv run dagfoundry validate examples/customer.yaml\n"
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    first, second = (part.split("```")[0] for part in readme.split(command)[1:])

    text = (ROOT / "examples/customer.yaml").read_text(encoding="utf-8")
    (tmp_path / "examples").mkdir()
    file = tmp_path / "examples/customer.yaml"
    file.write_text(text, encoding="utf-8")
    assert validate(tmp_path, "examples/customer.yaml") == (0, first)
    file.write_text(text.replace("needs: [extract]", "needs: [extractt]"), encoding="utf-8")
    assert validate(tmp_path, "examples/customer.yaml") == (1, second)
