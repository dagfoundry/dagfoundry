"""Start the command line, from the dagfoundry script or python -m dagfoundry.cli."""

import sys
import traceback

from dagfoundry.cli.exit_codes import ExitCode


def main() -> None:
    """Run the command line and give an unexpected crash its own exit code."""
    try:
        # Imported here so that a broken installation also counts as a crash.
        from dagfoundry.cli.app import app

        app()
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        sys.exit(ExitCode.INTERNAL_ERROR)


if __name__ == "__main__":
    main()
