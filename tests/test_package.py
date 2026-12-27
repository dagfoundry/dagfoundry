"""Checks on the installed package that need no Airflow."""

import subprocess
import sys


def test_import_does_not_load_airflow() -> None:
    code = "import sys, dagfoundry; sys.exit('airflow' in sys.modules)"
    result = subprocess.run(
        [sys.executable, "-c", code], check=False, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
