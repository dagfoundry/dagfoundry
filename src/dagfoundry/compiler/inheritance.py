"""Fill in the settings that a task takes from the layers of defaults around it."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TypeAlias

from dagfoundry.core.diagnostics import SourceLocation
from dagfoundry.parsers.yaml import ParsedFile
from dagfoundry.validation.schema import PipelineFile, TaskDefaults

# Where each inherited setting of a task was written, by task ID and name of the setting.
Origins: TypeAlias = Mapping[tuple[str, str], SourceLocation]


@dataclass(frozen=True)
class DefaultsLayer:
    """A `defaults` block, and the file that it was read from."""

    settings: TaskDefaults
    source: ParsedFile


def apply_defaults(
    content: PipelineFile, layers: Iterable[DefaultsLayer]
) -> tuple[PipelineFile, Origins]:
    """Give each task the settings that it does not write itself. The lowest layer comes first.

    A higher layer replaces the whole value of a lower one. Null is a value here too: it wins like
    any other, and leaves the choice to Airflow. Its origin is the line with the null.
    """
    values: dict[str, object] = {}
    locations: dict[str, SourceLocation] = {}
    for layer in layers:
        for name in layer.settings.model_fields_set:
            values[name] = getattr(layer.settings, name)
            locations[name] = layer.source.locate(("defaults", name))

    tasks = {}
    origins: dict[tuple[str, str], SourceLocation] = {}
    for task_id, task in content.tasks.items():
        inherited = values.keys() - task.model_fields_set
        tasks[task_id] = task.model_copy(update={name: values[name] for name in inherited})
        origins.update({(task_id, name): locations[name] for name in inherited})
    return content.model_copy(update={"tasks": tasks}), origins
