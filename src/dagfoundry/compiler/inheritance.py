"""Fill in the settings that a task takes from the layers of defaults around it."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TypeAlias

from dagfoundry.core.diagnostics import LogicalPath, SourceLocation
from dagfoundry.core.groups import join_id
from dagfoundry.parsers.yaml import ParsedFile
from dagfoundry.validation.schema import GroupSettings, PipelineFile, TaskDefaults, TaskSettings

# Where each inherited setting of a task was written, by task ID and name of the setting.
Origins: TypeAlias = Mapping[tuple[str, str], SourceLocation]
# The value of a setting, and where it was written.
_Inherited: TypeAlias = tuple[object, SourceLocation]


@dataclass(frozen=True)
class DefaultsLayer:
    """A `defaults` block, and the file that it was read from."""

    settings: TaskDefaults
    source: ParsedFile


def apply_defaults(
    content: PipelineFile, source: ParsedFile, project: DefaultsLayer | None = None
) -> tuple[PipelineFile, Origins]:
    """Give each task the settings that it does not write itself.

    They come from the closest group around it, then the next one, the pipeline and the project.
    A closer layer replaces the whole value of a further one. Null is a value here too: it wins
    like any other, and leaves the choice to Airflow. Its origin is the line with the null.
    """
    origins: dict[tuple[str, str], SourceLocation] = {}

    def fill(
        tasks: Mapping[str, TaskSettings | GroupSettings],
        group: str,
        path: LogicalPath,
        inherited: Mapping[str, _Inherited],
    ) -> dict[str, TaskSettings | GroupSettings]:
        """Return the tasks of a group, or those at the top of the file, with all their settings."""
        result: dict[str, TaskSettings | GroupSettings] = {}
        for name, entry in tasks.items():
            full_id, place = join_id(group, name), (*path, "tasks", name)
            if isinstance(entry, GroupSettings):
                layer = {**inherited, **_settings_of(entry.defaults, source, place)}
                update: dict[str, object] = {"tasks": fill(entry.tasks, full_id, place, layer)}
            else:
                names = inherited.keys() - entry.model_fields_set
                update = {setting: inherited[setting][0] for setting in names}
                origins.update({(full_id, setting): inherited[setting][1] for setting in names})
            result[name] = entry.model_copy(update=update)
        return result

    outer = _settings_of(project.settings, project.source) if project else {}
    layer = {**outer, **_settings_of(content.defaults, source)}
    return content.model_copy(update={"tasks": fill(content.tasks, "", (), layer)}), origins


def _settings_of(
    defaults: TaskDefaults, source: ParsedFile, path: LogicalPath = ()
) -> dict[str, _Inherited]:
    """Return each setting that a `defaults` block writes, for the group at a path."""
    return {
        name: (getattr(defaults, name), source.locate((*path, "defaults", name)))
        for name in defaults.model_fields_set
    }
