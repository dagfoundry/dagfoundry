"""Read an earlier version of the files from Git, for `dagfoundry plan --base-ref`."""

import os
import subprocess
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, fields, is_dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, TypeVar

_T = TypeVar("_T")


class RevisionError(ValueError):
    """Raised when Git cannot give the files of a revision."""


@dataclass(frozen=True)
class Revision:
    """The files of a Git revision, in a temporary folder."""

    ref: str
    repository: Path
    folder: Path

    def path_of(self, path: Path) -> Path:
        """Return where the revision has a path of the working tree, even if it is not there."""
        # Compared as files and not as text, because a path can be written in several ways. What
        # is below the repository stays as it is written, so links in it mean the same.
        path = Path(os.path.abspath(path))
        for folder in (path, *path.parents):
            if folder.exists() and folder.samefile(self.repository):
                return self.folder / path.relative_to(folder)
        raise RevisionError(f'"{path}" is not in the Git repository "{self.repository}".')

    def existing_path_of(self, path: Path) -> Path:
        """Return where the revision has a path of the working tree."""
        found = self.path_of(path)
        if not os.path.lexists(found):
            raise RevisionError(f'"{path.as_posix()}" does not exist in "{self.ref}".')
        return found

    def label(self, value: _T) -> _T:
        """Name the files in a report as Git does, such as main:pipelines/orders.yaml.

        The temporary folder has another name each time, and is gone when the report is read.
        """
        result: _T = _replace_text(value, self._names())
        return result

    def _names(self) -> list[tuple[str, str]]:
        native = str(self.folder)
        # The message of an OSError shows a Windows path with each backslash twice.
        spellings = {
            self.folder.as_posix(): "/",
            native: os.sep,
            native.replace("\\", "\\\\"): os.sep.replace("\\", "\\\\"),
        }
        label = f"{self.ref}:"
        return [
            *((folder + separator, label) for folder, separator in spellings.items()),
            *((folder, label) for folder in spellings),
        ]


@contextmanager
def read_revision(ref: str, paths: Iterable[Path]) -> Iterator[Revision]:
    """Write the files of a revision to a temporary folder, and delete it afterwards.

    The repository is the one that holds the first path. Its index, its working tree and its list
    of worktrees stay as they are.
    """
    first = Path(os.path.abspath(next(iter(paths))))
    start = next(folder for folder in (first, *first.parents) if folder.is_dir())
    repository = Path(_git(start, "rev-parse", "--show-toplevel"))
    git_folder = _git(start, "rev-parse", "--absolute-git-dir")
    try:
        commit = _git(
            start, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{ref}^{{commit}}"
        )
    except RevisionError:
        raise RevisionError(
            f'Git does not know the revision "{ref}". '
            "If it is only in the remote repository, run git fetch first."
        ) from None

    with TemporaryDirectory(prefix="dagfoundry-") as temporary:
        folder = Path(temporary, "files")
        folder.mkdir()
        environment = {
            "GIT_DIR": git_folder,
            "GIT_WORK_TREE": str(folder),
            "GIT_INDEX_FILE": str(Path(temporary, "index")),
        }
        # All files, since a project file can name a catalog, and a task a query, at any path.
        # Not git archive, which leaves out what .gitattributes marks as export-ignore.
        everything = ("-c", "core.sparseCheckout=false")
        _git(folder, *everything, "read-tree", commit, environment=environment)
        _git(folder, *everything, "checkout-index", "--all", "--quiet", environment=environment)
        yield Revision(ref, repository, folder)


def _git(folder: Path, *arguments: str, environment: Mapping[str, str] | None = None) -> str:
    try:
        result = subprocess.run(
            ["git", *arguments],
            cwd=folder,
            env={**os.environ, **(environment or {})},
            check=False,
            capture_output=True,
            stdin=subprocess.DEVNULL,
        )
    except FileNotFoundError:
        raise RevisionError("Cannot run git. Install it to compare with a revision.") from None
    if result.returncode != 0:
        reason = result.stderr.decode("utf-8", "replace").strip()
        raise RevisionError(f"Git cannot read the revision: {reason}")
    return os.fsdecode(result.stdout).rstrip("\r\n")


def _replace_text(value: Any, names: list[tuple[str, str]]) -> Any:
    """Copy a value with some text replaced in every string inside it."""
    if isinstance(value, str) and type(value) is str:
        for old, new in names:
            value = value.replace(old, new)
        return value
    if isinstance(value, tuple | list):
        return type(value)(_replace_text(item, names) for item in value)
    if isinstance(value, Mapping):
        return {key: _replace_text(item, names) for key, item in value.items()}
    if is_dataclass(value) and not isinstance(value, type):
        changed = {
            item.name: _replace_text(getattr(value, item.name), names) for item in fields(value)
        }
        return replace(value, **changed)
    return value
