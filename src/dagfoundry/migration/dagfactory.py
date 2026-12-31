"""Read the files of a dag-factory repository without changing them, and find what is wrong.

The merge rules are those of dag-factory at commit 2e2ca5e. Its version is still 1.1.0, but since
the release PR #902 has changed how the tasks of a DAG merge with the default ones. Nothing is
imported, and environment variables, import paths and `__type__` objects stay as they are written.
"""

import os
import re
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from itertools import pairwise
from pathlib import Path
from typing import Any

from dagfoundry.compiler.discovery import discover_files
from dagfoundry.core.diagnostics import (
    Diagnostic,
    DiagnosticCollector,
    LogicalPath,
    RelatedLocation,
    Severity,
    SourceLocation,
)
from dagfoundry.core.graph import find_cycles
from dagfoundry.core.wording import closest, did_you_mean, type_name, with_article
from dagfoundry.parsers.yaml import ParsedFile, TaggedValue, parse_yaml
from dagfoundry.registry.operations import is_class_path
from dagfoundry.validation.dependencies import describe_cycle, suggest_task
from dagfoundry.validation.schema import report_not_a_mapping
from dagfoundry.validation.semantic import describe_duplicate

RULES_COMMIT = "2e2ca5e"
# In a folder dag-factory uses only the first of these that exists.
DEFAULTS_FILES = ("defaults.yml", "defaults.yaml")

# The top-level keys of a file that are not DAGs.
_NOT_DAGS = ("default", "task_groups")
# dag-factory turns a mapping with one of these keys into another value before it merges.
SPECIAL_KEYS = frozenset({"__type__", "__and__", "__or__", "__join__"})
_VARIABLE = re.compile(r"\$(?:\w+|\{[^}]*\})", flags=re.ASCII)
# What Airflow accepts as an ID.
_ID = re.compile(r"[\w.-]{1,250}")

_CALLBACKS = (
    "on_execute_callback",
    "on_success_callback",
    "on_failure_callback",
    "sla_miss_callback",
)
# Every key of a DAG that dag-factory looks at. It ignores the others without a word.
_DAG_FIELDS = (
    "access_control",
    "catchup",
    "concurrency",
    "dag_display_name",
    "dagrun_timeout",
    "default_args",
    "default_view",
    "description",
    "doc_md",
    "doc_md_file_path",
    "doc_md_python_arguments",
    "doc_md_python_callable_file",
    "doc_md_python_callable_name",
    "end_date",
    "is_paused_upon_creation",
    "max_active_runs",
    "max_active_tasks",
    "orientation",
    "params",
    "render_template_as_native_obj",
    "schedule",
    "start_date",
    "tags",
    "task_groups",
    "tasks",
    "template_searchpath",
    "timetable",
    "timezone",
    "user_defined_macros",
    *(f"{name}{part}" for name in _CALLBACKS for part in ("", "_name", "_file")),
)
# The constructs that are read as data only, and what the checks miss because of that.
_UNSUPPORTED_IN_DAG = {
    "doc_md_file_path": "The notes in another file are not read.",
    "doc_md_python_callable_name": "The function that writes the notes is not called.",
}
_UNSUPPORTED_IN_TASK = {
    "decorator": 'TaskFlow tasks are not supported yet. Dependencies in "+task" are not checked.',
    "expand": "Dynamic task mapping is not supported yet. The mapped values are not checked.",
    "variables_as_arguments": "The values of Airflow Variables are not known here.",
}


@dataclass(frozen=True)
class DagFactoryDag:
    """One DAG with every default merged in, as dag-factory would build it.

    `config` has `tasks` and `task_groups` as mappings by ID, also where the file has lists.
    `origins` says where each value in it was written, which can be a file with defaults.
    `location` is where the DAG itself is.
    """

    file: Path
    dag_id: str
    config: Mapping[str, object]
    origins: Mapping[LogicalPath, SourceLocation]
    location: SourceLocation


@dataclass(frozen=True)
class DagFactoryReading:
    """The DAGs that dag-factory could build in order of DAG ID, and every problem in the files.

    A DAG with a repeated key is among them, because dag-factory builds it from the last value.
    """

    dags: tuple[DagFactoryDag, ...]
    diagnostics: tuple[Diagnostic, ...]

    @property
    def has_errors(self) -> bool:
        return any(diagnostic.severity is Severity.ERROR for diagnostic in self.diagnostics)


@dataclass(frozen=True)
class _Node:
    """A value, and the place in a file that it comes from.

    `fields` is None for everything that dag-factory does not merge field by field.
    """

    source: ParsedFile
    path: LogicalPath
    value: object
    fields: Mapping[str, "_Node"] | None = field(default=None)
    # Whether the value was put together from two files, so that no path leads to a part of it.
    is_joined: bool = False

    @property
    def location(self) -> SourceLocation:
        return self.source.locate(self.path)

    @property
    def data(self) -> object:
        if self.fields is None:
            return self.value
        return {name: node.data for name, node in self.fields.items()}

    def item(self, index: int) -> "_Node":
        assert isinstance(self.value, list)
        return _node(self.source, (*self.path, index), self.value[index])


def _node(source: ParsedFile, path: LogicalPath, value: object) -> _Node:
    if not isinstance(value, dict) or value.keys() & SPECIAL_KEYS:
        return _Node(source, path, value)
    fields = {name: _node(source, (*path, name), item) for name, item in value.items()}
    return _Node(source, path, value, fields)


def _merge(node: _Node, default: _Node) -> _Node:
    """Fill in what a mapping leaves out. A value of any other type is never merged."""
    if node.fields is None or default.fields is None:
        return node
    fields = dict(node.fields)
    for name, inherited in default.fields.items():
        fields[name] = _merge(fields[name], inherited) if name in fields else inherited
    return replace(node, fields=fields)


def read_dag_factory(
    inputs: Iterable[Path], defaults_folder: Path | None = None
) -> DagFactoryReading:
    """Read dag-factory files and folders, and report every independent problem in them.

    `defaults_folder` is the `defaults_config_path` of dag-factory: the folder where the search
    for defaults files ends. Without it, the search ends at the input folder that has the file.
    """
    collector = DiagnosticCollector()
    return _Reader(collector, tuple(inputs), defaults_folder).read()


class _Reader:
    def __init__(
        self, collector: DiagnosticCollector, inputs: tuple[Path, ...], defaults_folder: Path | None
    ) -> None:
        self._collector = collector
        self._inputs = inputs
        self._defaults_folder = defaults_folder
        self._defaults: dict[Path, _Node | None] = {}
        # DAGs that inherit the same value also share its problem, which is reported once.
        self._reported: set[tuple[str, SourceLocation, str]] = set()

    def read(self) -> DagFactoryReading:
        found = discover_files(self._inputs, self._collector)
        files = [file for file in found if file.name not in DEFAULTS_FILES]
        if found and not files:
            message = "There are only defaults files here, and no DAGs."
            location = SourceLocation(found[0].parent.as_posix())
            self._collector.add(Diagnostic(code="DF005", location=location, message=message))
        self._report_ignore_files(files)

        dags: list[DagFactoryDag] = []
        definitions: dict[str, list[SourceLocation]] = {}
        for file in files:
            root = self._parse(file, holds_dags=True)
            if root is None:
                continue
            source = root.source
            assert isinstance(source.data, dict)
            for name in source.data:
                if name not in _NOT_DAGS:
                    definitions.setdefault(name, []).append(source.locate((name,)))
            dags += self._read_dags(file, root)

        repeated = {dag_id for dag_id, places in definitions.items() if len(places) > 1}
        for dag_id in sorted(repeated):
            self._collector.add(describe_duplicate(dag_id, definitions[dag_id], (dag_id,)))
        valid = [dag for dag in dags if dag.dag_id not in repeated]
        return DagFactoryReading(
            tuple(sorted(valid, key=lambda dag: dag.dag_id)), self._collector.diagnostics
        )

    def _parse(self, file: Path, *, holds_dags: bool) -> _Node | None:
        source = parse_yaml(file, self._collector, like_pyyaml=True)
        if source is None:
            return None
        if not isinstance(source.data, dict):
            report_not_a_mapping(source, self._collector)
            return None
        for path in source.converted_keys:
            # The check of a DAG reports an ID, because Airflow does not accept these.
            is_id = len(path) == 1 or (len(path) == 3 and path[1] in ("tasks", "task_groups"))
            if not (holds_dags and is_id):
                message = f'Key "{path[-1]}" is not a string. The reader treats it as one.'
                self._report("DF401", source.locate(path), path, message, severity=Severity.WARNING)
        return _node(source, (), source.data)

    def _read_dags(self, file: Path, root: _Node) -> Iterator[DagFactoryDag]:
        """Merge the defaults into each DAG of a file, and yield the DAGs without errors."""
        assert root.fields is not None
        if "task_groups" in root.fields:
            self._unsupported(
                root.fields["task_groups"], "dag-factory ignores task groups outside a DAG."
            )
        shared = self._shared_defaults(file)
        default = root.fields.get("default", _Node(root.source, (), {}, {}))
        if shared is None or not self._is_layer(default):
            return
        assert shared.fields is not None and default.fields is not None
        shared_args = shared.fields["default_args"]
        own_args = default.fields.get("default_args", replace(shared_args, fields={}))
        assert shared_args.fields is not None and own_args.fields is not None
        args = replace(own_args, fields={**shared_args.fields, **own_args.fields})
        default = replace(default, fields={**default.fields, "default_args": args})
        # These go into the DAG itself, so they win over the "default" block of the file.
        above = {name: node for name, node in shared.fields.items() if name != "default_args"}

        warned = False
        for dag_id, dag in root.fields.items():
            if dag_id in _NOT_DAGS or not self._is_layer(dag):
                continue
            assert dag.fields is not None
            dag = replace(dag, fields={**above, **dag.fields})
            if not warned and (node := _merges_by_id(dag, default)) is not None:
                warned = True
                self._report(
                    "DF402",
                    node.location,
                    node.path,
                    f'dag-factory 1.1.0 merges "{node.path[-1]}" with the defaults differently.',
                    f"The result here is that of commit {RULES_COMMIT}, which merges by ID.",
                    severity=Severity.WARNING,
                )
            merged = self._merge_dag(dag, default)
            if merged is not None and self._check_dag(dag_id, merged):
                config: dict[str, object] = {"tasks": {}, "task_groups": {}}
                config |= {name: node.data for name, node in (merged.fields or {}).items()}
                yield DagFactoryDag(file, dag_id, config, dict(_origins(merged)), dag.location)

    # Defaults files

    def _shared_defaults(self, file: Path) -> _Node | None:
        """Merge the defaults files above a file. Return None if one of them has a problem."""
        layers = [self._defaults_in(folder, file) for folder in self._defaults_folders(file)]
        args: dict[str, _Node] = {}
        fields: dict[str, _Node] = {}
        empty = _Node(ParsedFile(file.as_posix(), {}, {}, {}), (), {}, {})
        # The closest folder comes first, and has the last word.
        for layer in reversed(layers):
            if layer is None:
                return None
            for name, node in (layer.fields or {}).items():
                if name == "default_args":
                    args.update(node.fields or {})
                elif name == "tags" and name in fields:
                    fields[name] = _join_tags(fields[name], node)
                else:
                    fields[name] = node
        return replace(empty, fields={**fields, "default_args": replace(empty, fields=args)})

    def _defaults_folders(self, file: Path) -> list[Path]:
        folders = Path(os.path.abspath(file)).parents
        if self._defaults_folder is not None:
            last = Path(os.path.abspath(self._defaults_folder))
        else:
            given = [Path(os.path.abspath(path)) for path in self._inputs if os.path.isdir(path)]
            last = next((folder for folder in reversed(folders) if folder in given), folders[0])
        if last in folders:
            return list(folders)[: list(folders).index(last) + 1]
        return [folders[0], last]

    def _defaults_in(self, folder: Path, file: Path) -> _Node | None:
        """Read the defaults file of a folder once. It is empty if there is none."""
        if folder not in self._defaults:
            path = next(
                (folder / name for name in DEFAULTS_FILES if (folder / name).exists()), None
            )
            if path is None:
                self._defaults[folder] = _Node(ParsedFile("", {}, {}, {}), (), {}, {})
            else:
                # Show the path the way the author wrote the path of the DAG file, where possible.
                if not file.is_absolute() and path.is_relative_to(Path.cwd()):
                    path = path.relative_to(Path.cwd())
                self._defaults[folder] = self._read_defaults(path)
        return self._defaults[folder]

    def _read_defaults(self, path: Path) -> _Node | None:
        node = self._parse(path, holds_dags=False)
        return node if node is not None and self._is_layer(node) else None

    def _report_ignore_files(self, files: Iterable[Path]) -> None:
        given = [Path(path) for path in self._inputs if os.path.isdir(path)]
        folders = {
            folder
            for file in files
            for folder in file.parents
            if any(folder == path or path in folder.parents for path in given)
        }
        for folder in sorted(folders, key=Path.as_posix):
            path = folder / ".airflowignore"
            if path.is_file():
                self._report(
                    "DF401",
                    SourceLocation(path.as_posix()),
                    (),
                    "The reader does not use this file, so it also checks the files that it names.",
                    severity=Severity.WARNING,
                )

    # Merging

    def _is_layer(self, node: _Node) -> bool:
        """Check that a DAG or a set of defaults is a mapping, and its `default_args` too."""
        if node.fields is None:
            self._wrong_type(node, "mapping")
            return False
        args = node.fields.get("default_args")
        if args is not None and args.fields is None:
            self._wrong_type(args, "mapping")
            return False
        return True

    def _merge_dag(self, dag: _Node, default: _Node) -> _Node | None:
        """Apply the defaults of the file to a DAG. Return None if the shape does not allow it."""
        assert dag.fields is not None and default.fields is not None
        fields, inherited = dict(dag.fields), dict(default.fields)
        for name, id_field in (("tasks", "task_id"), ("task_groups", "group_name")):
            own = fields.get(name)
            # An empty value in the DAG means that it has no tasks at all.
            if name == "tasks" and own is not None and not own.value and not own.fields:
                inherited.pop(name, None)
            for layer in (fields, inherited):
                if name in layer:
                    entries = self._by_id(layer[name], id_field)
                    if entries is None:
                        return None
                    layer[name] = entries
            if name == "tasks" and name in fields and name in inherited:
                inherited[name] = _without_other_operators(inherited[name], fields[name])
        return _merge(replace(dag, fields=fields), replace(default, fields=inherited))

    def _by_id(self, node: _Node, id_field: str) -> _Node | None:
        """Turn a list of tasks or groups into a mapping, and check that each is a mapping."""
        if node.fields is not None:
            entries = dict(node.fields)
        elif node.value is None:
            entries = {}
        elif not isinstance(node.value, list):
            self._wrong_type(node, "list or a mapping")
            return None
        else:
            entries = {}
            for index in range(len(node.value)):
                entry = node.item(index)
                if entry.fields is None:
                    self._wrong_type(entry, "mapping")
                    return None
                name = entry.fields.get(id_field)
                if name is None:
                    self._report(
                        "DF007", entry.location, entry.path, f'Missing field "{id_field}".'
                    )
                    return None
                if not isinstance(name.value, str):
                    self._wrong_type(name, "string")
                    return None
                if name.value in entries:
                    what = "Task ID" if id_field == "task_id" else "Group name"
                    self._report(
                        "DF004",
                        name.source.locate_value(name.path),
                        name.path,
                        f'{what} "{name.value}" is repeated.',
                        "Keep only one definition.",
                        related=(
                            RelatedLocation(entries[name.value].location, "first definition"),
                        ),
                    )
                    return None
                rest = {key: item for key, item in entry.fields.items() if key != id_field}
                entries[name.value] = replace(entry, fields=rest)
        for entry in entries.values():
            if entry.fields is None:
                self._wrong_type(entry, "mapping")
                return None
        return replace(node, fields=entries)

    # Checks on a DAG that has its defaults

    def _check_dag(self, dag_id: str, dag: _Node) -> bool:
        """Report what is wrong with a merged DAG. Return whether dag-factory could build it."""
        assert dag.fields is not None
        valid = self._check_id("DAG ID", dag_id, dag)
        for group in _entries(dag, "task_groups").items():
            valid &= self._check_id("task group name", *group)
        for name, node in dag.fields.items():
            if name == "schedule_interval" and node.value is not None:
                message = 'dag-factory no longer accepts "schedule_interval".'
                self._report("DF006", node.location, node.path, message, 'Use "schedule".')
                valid = False
            elif name not in _DAG_FIELDS and name != "schedule_interval":
                self._report(
                    "DF006",
                    node.location,
                    node.path,
                    f'dag-factory ignores the unknown field "{name}".',
                    did_you_mean(closest(name, _DAG_FIELDS)),
                    severity=Severity.WARNING,
                )
            elif name in _UNSUPPORTED_IN_DAG and node.value is not None:
                self._unsupported(node, _UNSUPPORTED_IN_DAG[name])
        schedule = dag.fields.get("schedule")
        if schedule is not None and schedule.fields is not None:
            self._unsupported(schedule, "A schedule that is a mapping is not supported yet.")

        tasks = _entries(dag, "tasks")
        groups = _entries(dag, "task_groups")
        for task_id, task in tasks.items():
            valid &= self._check_task(task_id, task, groups)
        return self._check_references(tasks, groups) and valid

    def _check_task(self, task_id: str, task: _Node, groups: Mapping[str, _Node]) -> bool:
        assert task.fields is not None
        valid = self._check_id("task ID", task_id, task)
        operator = task.fields.get("operator")
        if operator is None and "decorator" not in task.fields:
            self._report(
                "DF007",
                task.location,
                task.path,
                f'Task "{task_id}" has no "operator", and none is inherited.',
            )
            valid = False
        elif operator is not None:
            path = operator.value
            if not isinstance(path, str):
                # A tag has its own warning.
                if not isinstance(path, TaggedValue):
                    self._wrong_type(operator, "string")
                    valid = False
            elif not _VARIABLE.search(path) and not is_class_path(path):
                self._report(
                    "DF008",
                    operator.source.locate_value(operator.path),
                    operator.path,
                    f'"{path}" is not the import path of a class.',
                    'Write it like "package.module.ClassName".',
                )
                valid = False
        for name, message in _UNSUPPORTED_IN_TASK.items():
            # An operator wins over a decorator.
            if name in task.fields and not (name == "decorator" and operator is not None):
                self._unsupported(task.fields[name], message)
        if "partial" in task.fields and "expand" not in task.fields:
            self._unsupported(task.fields["partial"], _UNSUPPORTED_IN_TASK["expand"])
        for name in ("inlets", "outlets"):
            node = task.fields.get(name)
            if node is not None and node.fields is not None and "file" in node.fields:
                self._unsupported(node, "The assets in another file are not read.")
        group = task.fields.get("task_group_name")
        if group is not None and groups and group.value:
            valid &= self._check_name(group, group.value, groups, "task group", sorted(groups))
        return valid

    def _check_references(self, tasks: Mapping[str, _Node], groups: Mapping[str, _Node]) -> bool:
        """Check that dependencies exist, and that no tasks need each other in a loop."""
        valid = True
        known = {**tasks, **groups}
        members = _members(tasks, groups)
        # Where the file makes a task need another one, and the path of that field.
        entries: dict[str, dict[str, tuple[SourceLocation, LogicalPath]]] = {
            name: {} for name in tasks
        }
        for name, node in (*tasks.items(), *groups.items()):
            assert node.fields is not None
            is_group = node is groups.get(name)
            parent = node.fields.get("parent_group_name") if is_group else None
            if parent is not None and parent.value:
                others = sorted(groups.keys() - {name})
                valid &= self._check_name(parent, parent.value, groups, "task group", others)
            dependencies = node.fields.get("dependencies")
            if dependencies is None:
                continue
            value: Any = dependencies.value
            is_list = isinstance(value, list)
            # dag-factory takes whatever it can loop over, so text of one letter works as well.
            if not (
                is_list or isinstance(value, dict) or (isinstance(value, str) and len(value) < 2)
            ):
                self._wrong_type(dependencies, "list")
                valid = False
                continue
            for index, needed in enumerate(value):
                item = dependencies.item(index) if is_list else dependencies
                others = sorted(known.keys() - {name})
                if not self._check_name(item, needed, known, "task", others):
                    valid = False
                else:
                    # Airflow draws these edges between the first and the last tasks of a group.
                    # That gives a loop in the same cases. A name that is a task and a group means
                    # the group to dag-factory.
                    for task_id in members[name] if is_group else (name,):
                        for producer in members.get(needed, (needed,)):
                            if producer in entries:
                                place = (item.location, dependencies.path)
                                entries[task_id].setdefault(producer, place)
        for cycle in find_cycles(entries):
            places = [
                RelatedLocation(entries[task][needed][0], f"{task} needs {needed}")
                for needed, task in pairwise((cycle[-1], *cycle))
            ]
            path = entries[cycle[-1]][cycle[-2] if len(cycle) > 1 else cycle[0]][1]
            self._add(describe_cycle(cycle, places, path))
            valid = False
        return valid

    def _check_name(
        self,
        node: _Node,
        name: object,
        known: Mapping[str, _Node],
        kind: str,
        others: Sequence[str],
    ) -> bool:
        """Check a reference to a task or a group."""
        if not isinstance(name, str):
            self._wrong_type(node, "string")
            return False
        if name in known:
            return True
        if any(_VARIABLE.search(text) for text in (name, *known)):
            message = f'Whether the {kind} "{name}" exists depends on an environment variable.'
            self._unsupported(node, message)
            return True
        location = node.source.locate_value(node.path)
        suggestion = suggest_task(name, list(others)) if kind == "task" else None
        if kind != "task":
            suggestion = did_you_mean(closest(name, others))
        self._report("DF101", location, node.path, f'Unknown {kind} "{name}".', suggestion)
        return False

    def _check_id(self, kind: str, name: str, node: _Node) -> bool:
        if node.path in node.source.converted_keys:
            message = f'The {kind} "{name}" is not a string.'
            self._report("DF008", node.location, node.path, message, "Put quotes around it.")
            return False
        if _VARIABLE.search(name) or _ID.fullmatch(name):
            return True
        self._report(
            "DF008",
            node.location,
            node.path,
            f'"{name}" is not a valid {kind}.',
            'Use up to 250 letters, digits, "_", "-" and ".".',
        )
        return False

    # Reports

    def _wrong_type(self, node: _Node, expected: str) -> None:
        found = with_article(type_name(node.value))
        if isinstance(node.value, TaggedValue):
            found = f'the tag "{node.value.tag}"'
        location = node.source.locate_value(node.path)
        message = f"Expected {with_article(expected)}, found {found}."
        suggestion = None
        if expected == "list" and isinstance(node.value, str):
            suggestion = f"Write [{node.value}]."
        self._report("DF008", location, node.path, message, suggestion)

    def _unsupported(self, node: _Node, message: str) -> None:
        self._report("DF401", node.location, node.path, message, severity=Severity.WARNING)

    def _report(
        self,
        code: str,
        location: SourceLocation,
        path: LogicalPath,
        message: str,
        suggestion: str | None = None,
        *,
        severity: Severity = Severity.ERROR,
        related: tuple[RelatedLocation, ...] = (),
    ) -> None:
        self._add(
            Diagnostic(
                code=code,
                location=location,
                path=path,
                message=message,
                suggestion=suggestion,
                severity=severity,
                related=related,
            )
        )

    def _add(self, diagnostic: Diagnostic) -> None:
        key = (diagnostic.code, diagnostic.location, diagnostic.message)
        if key not in self._reported:
            self._reported.add(key)
            self._collector.add(diagnostic)


def _entries(dag: _Node, name: str) -> Mapping[str, _Node]:
    assert dag.fields is not None
    node = dag.fields.get(name)
    return {} if node is None or node.fields is None else node.fields


def _join_tags(first: _Node, second: _Node) -> _Node:
    """Join the tags of two defaults files. These are the only lists that dag-factory joins."""
    if not isinstance(first.value, list) or not isinstance(second.value, list):
        return second
    unique = {str(tag): tag for tag in (*first.value, *second.value)}
    return replace(second, value=[unique[name] for name in sorted(unique)], is_joined=True)


def _without_other_operators(default: _Node, own: _Node) -> _Node:
    """Leave out the default tasks that a DAG replaces by a task with another operator."""
    assert default.fields is not None and own.fields is not None
    kept = {
        task_id: task
        for task_id, task in default.fields.items()
        if task_id not in own.fields or not _changes_operator(own.fields[task_id], task)
    }
    return replace(default, fields=kept)


def _changes_operator(own: _Node, default: _Node) -> bool:
    if own.fields is None or default.fields is None:
        return False
    for name in ("operator", "decorator"):
        if name in own.fields:
            inherited = default.fields.get(name)
            if inherited is None or inherited.value != own.fields[name].value:
                return True
    return False


def _merges_by_id(dag: _Node, default: _Node) -> _Node | None:
    """Return the tasks or groups that the release 1.1.0 would merge in another way, if any."""
    assert dag.fields is not None and default.fields is not None
    for name in ("tasks", "task_groups"):
        own, inherited = dag.fields.get(name), default.fields.get(name)
        if inherited is None or not (inherited.value or inherited.fields):
            continue
        if own is None:
            # dag-factory always gives a DAG an empty mapping of groups, and 1.1.0 let it win.
            if name == "task_groups" and inherited.fields is None:
                return inherited
            continue
        # The release merged two mappings, and let the DAG win in every other case.
        if own.fields is None or inherited.fields is None:
            if own.value or name == "task_groups":
                return own
        elif name == "tasks" and (
            not own.fields
            or any(
                _changes_operator(own.fields[task_id], inherited.fields[task_id])
                for task_id in own.fields.keys() & inherited.fields.keys()
            )
        ):
            return own
    return None


def _origins(node: _Node, path: LogicalPath = ()) -> Iterator[tuple[LogicalPath, SourceLocation]]:
    for name, item in (node.fields or {}).items():
        yield (*path, name), item.location
        if item.fields is not None:
            yield from _origins(item, (*path, name))
        elif not item.is_joined:
            for part in _parts(item.value):
                yield (*path, name, *part), item.source.locate((*item.path, *part))


def _parts(value: object) -> Iterator[LogicalPath]:
    """Yield the path of everything inside a list or a mapping."""
    if isinstance(value, dict | list):
        for name, item in value.items() if isinstance(value, dict) else enumerate(value):
            yield (name,)
            for path in _parts(item):
                yield (name, *path)


def _members(tasks: Mapping[str, _Node], groups: Mapping[str, _Node]) -> dict[str, list[str]]:
    """Return the tasks in each group, also those in the groups inside it."""

    def text_of(node: _Node, name: str) -> str | None:
        found = (node.fields or {}).get(name)
        return found.value if found is not None and isinstance(found.value, str) else None

    members: dict[str, list[str]] = {name: [] for name in groups}
    for task_id, task in tasks.items():
        group = text_of(task, "task_group_name")
        while group in members and task_id not in members[group]:
            members[group].append(task_id)
            group = text_of(groups[group], "parent_group_name")
    return members
