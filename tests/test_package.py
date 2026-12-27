"""Checks on the package layout that need no Airflow."""

import subprocess
import sys

# Runs in a new interpreter, so modules loaded by other tests cannot hide an import.
IMPORT_OFFLINE_MODULES = """
import importlib
import pkgutil
import sys

sys.modules["airflow"] = None  # Importing Airflow now raises, even where it is installed.

import dagfoundry


def import_all(package):
    for module in pkgutil.iter_modules(package.__path__, package.__name__ + "."):
        if module.name == "dagfoundry.airflow":
            continue
        imported = importlib.import_module(module.name)
        print(module.name)
        if module.ispkg:
            import_all(imported)


import_all(dagfoundry)
"""


def test_only_the_airflow_subpackage_needs_airflow() -> None:
    result = subprocess.run(
        [sys.executable, "-c", IMPORT_OFFLINE_MODULES], check=False, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert set(result.stdout.split()) >= {
        "dagfoundry.cli",
        "dagfoundry.compiler",
        "dagfoundry.core",
        "dagfoundry.parsers",
        "dagfoundry.registry",
        "dagfoundry.testing",
        "dagfoundry.validation",
    }
