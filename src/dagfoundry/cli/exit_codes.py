"""The exit codes that scripts and CI jobs can rely on."""

from enum import IntEnum


class ExitCode(IntEnum):
    """What each exit code of the dagfoundry command means."""

    SUCCESS = 0
    INPUT_ERRORS = 1
    """The command ran and found errors in the user's files."""
    USAGE_ERROR = 2
    """The command line itself is wrong. Typer returns this without our help."""
    INTERNAL_ERROR = 70
    """DagFoundry crashed. This is EX_SOFTWARE from sysexits.h, since Python's own 1 is taken."""
