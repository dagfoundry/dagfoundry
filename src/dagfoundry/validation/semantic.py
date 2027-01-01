"""Check DAG IDs across files, and tasks against the operation catalog."""

from collections import Counter
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import replace
from functools import partial
from typing import Any

from dagfoundry.core.diagnostics import (
    Diagnostic,
    DiagnosticCollector,
    LogicalPath,
    RelatedLocation,
    SourceLocation,
)
from dagfoundry.core.duration import MAX_DURATION
from dagfoundry.core.groups import find_name
from dagfoundry.core.models import AssetSchedule, AssetSpec
from dagfoundry.core.wording import closest, did_you_mean, one_of, with_article
from dagfoundry.parsers.yaml import ParsedFile
from dagfoundry.registry.builtin import DAG_WAIT
from dagfoundry.registry.etl import validate_arguments_against_schema
from dagfoundry.registry.operations import (
    CallableRegistry,
    Operation,
    OperatorClasses,
    ParameterProblem,
    ParameterProblemKind,
    ParameterType,
    PortSpec,
    ReferenceProblem,
    ReferenceProblemKind,
    check_parameters,
    find_operation,
    find_output_references,
    is_class_path,
    is_output_reference,
)
from dagfoundry.registry.redaction import Redaction
from dagfoundry.validation.assets import normalized_uri
from dagfoundry.validation.schema import CheckedFile, TaskSettings, field_names, walk_tasks

# For messages: where an output can come from, and where it can go.
_RETURNS_VALUE = 'an operation such as "python.call@1"'
_ACCEPTS_OUTPUTS = '"arguments" of an operation such as "python.call@1"'
_TASK_FIELDS = frozenset(field_names(TaskSettings)) - {"with"}
# What other tools call the task field "retries".
_RETRIES_NAMES = frozenset({"max_retries", "num_retries", "retry", "retry_count", "retry_limit"})
# The types that YAML reads from plain text, which become a string inside quotes.
_QUOTABLE_TYPES = frozenset({"boolean", "date", "date and time", "integer", "number"})
# The problems that nobody can be sure of while the project file cannot be read.
_PROJECT_PROBLEMS = frozenset(
    {
        ParameterProblemKind.UNREGISTERED_CALLABLE,
        ParameterProblemKind.INVALID_CLASS_PATH,
        ParameterProblemKind.UNLISTED_CLASS,
    }
)


def check_duplicate_dag_ids(files: Iterable[CheckedFile], collector: DiagnosticCollector) -> None:
    """Report each DAG ID that more than one file declares."""
    path = ("pipeline", "name")
    definitions: dict[str, list[SourceLocation]] = {}
    for file in sorted(files, key=lambda file: file.source.file):
        if file.dag_id is not None:
            definitions.setdefault(file.dag_id, []).append(file.source.locate_value(path))
    for dag_id, locations in definitions.items():
        if len(locations) > 1:
            collector.add(describe_duplicate(dag_id, locations, path))


def check_awaited_tasks(files: Iterable[CheckedFile], collector: DiagnosticCollector) -> None:
    """Report each wait for a task that the other DAG does not have, if its file is here too.

    A DAG that no file has can come from elsewhere, such as a Python file.
    """
    files = tuple(files)
    ids = Counter(file.dag_id for file in files)
    # A file with an error can have tasks that were not read.
    dags = {file.dag_id: file for file in files if ids[file.dag_id] == 1 and file.content}
    for file in files:
        for entry in file.tasks.values():
            if entry.uses != DAG_WAIT.reference or entry.parameters is None:
                continue
            dag, task = (entry.parameters.get(name) for name in ("dag", "task"))
            other = dags.get(dag) if isinstance(dag, str) else None
            # A template has its value only in a run.
            if other is None or not isinstance(task, str) or task in other.tasks or "{" in task:
                continue
            path = (*entry.path, "with", "task")
            is_group = task in other.groups
            collector.add(
                Diagnostic(
                    code="DF101",
                    location=file.source.locate_value(path),
                    path=path,
                    message=f'"{task}" is a group of the DAG "{dag}", and not a task.'
                    if is_group
                    else f'The DAG "{dag}" has no task "{task}".',
                    suggestion="Name one of its tasks."
                    if is_group
                    else did_you_mean(closest(task, other.tasks)),
                )
            )


def check_asset_conflicts(files: Iterable[CheckedFile], collector: DiagnosticCollector) -> None:
    """Report an asset whose name or URI already belongs to another one.

    Airflow then only knows the first of the two. An update of the other starts no run.
    """
    by_name: dict[str, tuple[str, SourceLocation]] = {}
    by_uri: dict[str, tuple[str, SourceLocation]] = {}
    for file in sorted(files, key=lambda file: file.source.file):
        for path, asset in _written_assets(file):
            uri, location = normalized_uri(asset.uri), file.source.locate_value(path)
            known_uri, first = by_name.setdefault(asset.name, (uri, location))
            message = f'The asset "{asset.name}" has another URI elsewhere, "{known_uri}".'
            suggestion = "Write the same name and URI everywhere."
            if known_uri == uri:
                known_name, first = by_uri.setdefault(uri, (asset.name, location))
                message = f'The URI "{uri}" already belongs to the asset "{known_name}".'
                if known_name == asset.name:
                    continue
            collector.add(
                Diagnostic(
                    code="DF103",
                    location=location,
                    path=path,
                    message=message,
                    suggestion=suggestion,
                    related=(RelatedLocation(first, "first use"),),
                )
            )


def _written_assets(file: CheckedFile) -> Iterator[tuple[LogicalPath, AssetSpec]]:
    """Yield each asset of a file with its path. A file with a problem in its shape has none."""
    if file.content is None:
        return
    raw: Any = file.source.data
    if isinstance(file.content.pipeline.schedule, AssetSchedule):
        path = ("pipeline", "schedule", "assets")
        yield from _assets_in(raw["pipeline"]["schedule"]["assets"], path)
    for task_id, entry in walk_tasks(file.content):
        if isinstance(entry, TaskSettings):
            for name in ("inlets", "outlets"):
                for index, asset in enumerate(getattr(entry, name)):
                    yield (*file.tasks[task_id].path, name, index), asset


def _assets_in(value: Any, path: LogicalPath) -> Iterator[tuple[LogicalPath, AssetSpec]]:
    """Yield each asset in a checked condition."""
    if isinstance(value, str):
        yield path, AssetSpec(value, value)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _assets_in(item, (*path, index))
    elif "name" in value:
        yield path, AssetSpec(value["name"], value["uri"])
    else:
        ((kind, items),) = value.items()
        yield from _assets_in(items, (*path, kind))


def describe_duplicate(
    dag_id: str, locations: Sequence[SourceLocation], path: LogicalPath
) -> Diagnostic:
    """Describe a DAG ID that has more than one definition, given where they are."""
    first, second, *others = locations
    return Diagnostic(
        code="DF102",
        location=second,
        path=path,
        message=f'DAG ID "{dag_id}" is repeated.',
        suggestion="Give each pipeline its own name.",
        related=(
            RelatedLocation(first, "first definition"),
            *(RelatedLocation(location, "another definition") for location in others),
        ),
    )


def check_operations(
    file: CheckedFile,
    catalog: Collection[Operation],
    callables: CallableRegistry | None,
    collector: DiagnosticCollector,
    *,
    classes: OperatorClasses | None = None,
    redaction: Redaction | None = None,
) -> None:
    """Check the operation and the parameters of every task in a file.

    `callables` is None if the project file could not be read, so that no callable is reported as
    unregistered and no operator class as unlisted. Without `classes`, every class is allowed.
    """
    known = file.tasks.keys() | file.groups.keys()
    resolved_tasks: dict[str, Operation] = {}
    for task_id, task in file.tasks.items():
        if task.uses is None:
            continue
        found = find_operation(task.uses, catalog)
        if isinstance(found, Operation):
            resolved_tasks[task_id] = found

    for task_id, task in file.tasks.items():
        if task.uses is None:
            continue
        operation = find_operation(task.uses, catalog)
        if isinstance(operation, ReferenceProblem):
            path: LogicalPath = (*task.path, "uses")
            message, suggestion = _describe_reference(operation)
            collector.add(
                Diagnostic(
                    code="DF301",
                    location=file.source.locate_value(path),
                    path=path,
                    message=message,
                    suggestion=suggestion,
                )
            )
            continue

        if task.parameters is not None:
            path = (*task.path, "with")
            _check_parameters(
                operation,
                task.parameters,
                callables,
                file.source,
                path,
                collector,
                classes=classes,
                redaction=redaction,
                resolved_tasks=resolved_tasks,
                find_task=partial(find_name, owner=task_id, known=known),
            )
        if task.bindings:
            _check_bindings(
                operation,
                task.bindings,
                file.source,
                (*task.path, "bindings"),
                collector,
            )


def _describe_reference(problem: ReferenceProblem) -> tuple[str, str | None]:
    """Return the message and suggestion for a `uses` value that names no operation."""
    operation_id, _, version = problem.uses.partition("@")
    if problem.kind is ReferenceProblemKind.UNKNOWN_VERSION:
        message = f'Operation "{operation_id}" has no version {version}.'
        return message, _use(problem.known_references)
    option = _closest_reference(problem.uses, problem.known_references)
    if problem.kind is ReferenceProblemKind.MALFORMED:
        message = f'"{problem.uses}" is not a valid operation reference.'
        if option is not None and _operation_id(option) == operation_id:
            return message, f'Write "{option}".'
    else:
        message = f'Unknown operation "{problem.uses}".'
    return message, did_you_mean(option) or _use(problem.known_references)


def _closest_reference(uses: str, references: Collection[str]) -> str | None:
    # The IDs come first, because the same version makes any two references look alike.
    operation_id = closest(_operation_id(uses), map(_operation_id, references))
    versions = [reference for reference in references if _operation_id(reference) == operation_id]
    return closest(uses, versions) or next(iter(versions), None)


def _operation_id(reference: str) -> str:
    return reference.partition("@")[0]


def _check_parameters(
    operation: Operation,
    values: Mapping[str, object],
    callables: CallableRegistry | None,
    source: ParsedFile,
    parent: LogicalPath,
    collector: DiagnosticCollector,
    *,
    classes: OperatorClasses | None = None,
    redaction: Redaction | None = None,
    resolved_tasks: Mapping[str, Operation] = {},
    find_task: Callable[[str], str | None] = lambda name: None,
) -> None:
    """Report every problem in the values at `parent`, the path of a task's `with`."""

    def report(code: str, path: LogicalPath, message: str, suggestion: str | None) -> None:
        full_path = (*parent, *path)
        # An unknown or missing parameter is a problem with the key, and the others with the value.
        locate = source.locate if code in ("DF302", "DF304") else source.locate_value
        collector.add(
            Diagnostic(
                code=code,
                location=locate(full_path),
                path=full_path,
                message=message,
                suggestion=suggestion,
            )
        )

    parameters = operation.parameters
    parameter_types = {item.name: item.type for item in parameters}
    port_names = {port.name for port in operation.input_ports}
    if port_names:
        for port in operation.input_ports:
            _check_input_port(port, values, resolved_tasks, find_task, report)
        argument_values = {key: value for key, value in values.items() if key not in port_names}
    else:
        argument_values = dict(values)

    accepted = dict(find_output_references(operation, argument_values))
    for path, reference in accepted.items():
        _check_output_reference(reference, path, resolved_tasks, find_task, report)
    refused = tuple(_refused_references(operation, argument_values, accepted))
    for path in refused:
        in_arguments = any(item.accepts_outputs and path == (item.name,) for item in parameters)
        report(
            "DF306",
            path,
            f'"{operation.reference}" does not take an output here.',
            "Put it in the list, such as [{from: extract}]."
            if in_arguments and parameter_types[str(path[0])] is ParameterType.STRING_LIST
            else "Give the argument a name, such as records: {from: extract}."
            if in_arguments
            else f"Pass it under {_ACCEPTS_OUTPUTS}, or use a shared table or file.",
        )
    output_references = (*accepted, *refused)

    if operation.arguments_schema is not None:
        raw_problems = validate_arguments_against_schema(
            argument_values, operation.arguments_schema
        )
    else:
        raw_problems = check_parameters(
            operation, argument_values, callables or CallableRegistry(), classes
        )

    problems = [
        problem
        for problem in raw_problems
        if callables is not None or problem.kind not in _PROJECT_PROBLEMS
    ]
    redaction = redaction or Redaction()
    marked = tuple(redaction.find_marked(operation.reference, argument_values))
    # A misspelled required parameter is one mistake, although it is both unknown and missing.
    misspelled = {_intended_parameter(problem) for problem in problems}
    for problem in problems:
        if problem.kind is ParameterProblemKind.MISSING_PARAMETER and problem.path[0] in misspelled:
            continue
        # An output reference also has the wrong type for most parameters.
        if any(problem.path[: len(path)] == path for path in output_references):
            continue
        if problem.hidden_found is not None and (
            any(redaction.hides(name) for name in problem.path)
            or any(problem.path[: len(path)] == path for path in marked)
        ):
            problem = replace(problem, found=problem.hidden_found)
        code, message, suggestion = _describe_parameter(problem, operation)
        report(code, problem.path, message, suggestion)


def _check_input_port(
    port: PortSpec,
    values: Mapping[str, object],
    resolved_tasks: Mapping[str, Operation],
    find_task: Callable[[str], str | None],
    report: object,
) -> None:
    """Validate one declared input port in a task's `with` mapping."""
    assert callable(report)
    if port.name not in values:
        if port.required:
            report(
                "DF302", (port.name,), f'Missing parameter "{port.name}".', 'Add it under "with".'
            )
        return
    value = values[port.name]
    if port.is_list:
        if not isinstance(value, list) or not value:
            report(
                "DF303",
                (port.name,),
                f'Expected a non-empty list of "{port.port_type}" output references.',
                "Write a list of {from: <task>, output: <port>} entries.",
            )
            return
        for index, item in enumerate(value):
            _check_single_port_ref(
                port, item, (port.name, index), resolved_tasks, find_task, report
            )
    else:
        _check_single_port_ref(port, value, (port.name,), resolved_tasks, find_task, report)


def _check_single_port_ref(
    port: PortSpec,
    value: object,
    path: LogicalPath,
    resolved_tasks: Mapping[str, Operation],
    find_task: Callable[[str], str | None],
    report: object,
) -> None:
    assert callable(report)
    if not (
        isinstance(value, dict)
        and value.keys() == {"from", "output"}
        and isinstance(value["from"], str)
        and isinstance(value["output"], str)
    ):
        report(
            "DF303",
            path,
            f'Expected a "{port.port_type}" output reference.',
            "Write {from: <task>, output: <port>}.",
        )
        return
    producer = value["from"]
    output_name = value["output"]
    # check_dependencies reports an unknown task, and a group, as DF101.
    producer_op = resolved_tasks.get(find_task(producer) or "")
    if producer_op is None:
        return
    out_port = producer_op.output_port(output_name)
    if out_port is None:
        available = [p.name for p in producer_op.output_ports]
        suggestion = (
            _use(available)
            if available
            else f'"{producer_op.reference}" declares no named outputs.'
        )
        report(
            "DF303",
            (*path, "output"),
            f'Task "{producer}" has no output "{output_name}".',
            suggestion,
        )
        return
    if out_port.port_type != port.port_type:
        report(
            "DF303",
            path,
            f'Expected a "{port.port_type}" output, found "{out_port.port_type}".',
            f'Connect a task whose output has type "{port.port_type}".',
        )


def _check_output_reference(
    reference: Mapping[str, object],
    path: LogicalPath,
    resolved_tasks: Mapping[str, Operation],
    find_task: Callable[[str], str | None],
    report: Callable[[str, LogicalPath, str, str | None], None],
) -> None:
    """Check a reference to an output in the arguments of a built-in operation."""
    for name in reference:
        if not isinstance(reference[name], str) or not reference[name]:
            message = f"Expected {'a task' if name == 'from' else 'the name of an output'}."
            suggestion = "Write {from: <task>} or {from: <task>, output: <name>}."
            report("DF303", (*path, name), message, suggestion)
            return
    task, output = str(reference["from"]), reference.get("output")
    # check_dependencies reports an unknown task, and a group, as DF101.
    producer = resolved_tasks.get(find_task(task) or "")
    if producer is not None and producer.returns_value and not producer.names_outputs and output:
        message = f'Task "{task}" returns one text, which has no named outputs.'
        report("DF306", (*path, "output"), message, 'Remove "output".')
    if producer is None or producer.returns_value:
        return
    names = [port.name for port in producer.output_ports]
    if not names:
        report(
            "DF306",
            (*path, "from"),
            f'Task "{task}" has no output, because it uses "{producer.reference}".',
            f"Take one from {_RETURNS_VALUE}, or use a shared table or file.",
        )
    elif output is None:
        message = f'Task "{task}" has named outputs, and the reference names none.'
        report("DF303", path, message, f'Add "output". {_use(names)}')
    elif output not in names:
        message = f'Task "{task}" has no output "{output}".'
        report("DF303", (*path, "output"), message, _use(names))


def _refused_references(
    operation: Operation, values: Mapping[str, object], accepted: Collection[LogicalPath]
) -> Iterator[LogicalPath]:
    """Find each reference to an output in a place that does not take one."""
    if operation.kind == "container":
        # `from` can be a field of its own in the arguments schema.
        yield from _output_references(values)
        return
    text_mappings = {
        item.name for item in operation.parameters if item.type is ParameterType.STRING_MAPPING
    }
    for name, value in values.items():
        if is_output_reference(value):
            if (name,) not in accepted:
                yield (name,)
        elif name in text_mappings and isinstance(value, dict):
            # Nothing but a text belongs here, so `{from: extract}` cannot be data.
            for key, item in value.items():
                if is_output_reference(item) and (name, key) not in accepted:
                    yield (name, key)
        else:
            nested = ((name, *path) for path in _output_references(value))
            yield from (path for path in nested if path not in accepted)


def _check_bindings(
    operation: Operation,
    bindings: Mapping[str, str],
    source: ParsedFile,
    parent: LogicalPath,
    collector: DiagnosticCollector,
) -> None:
    """Validate task-level `bindings` keys against an operation's declared binding keys."""
    allowed = set(operation.binding_keys)
    for key in bindings:
        if key not in allowed:
            path = (*parent, key)
            suggestion = (
                did_you_mean(closest(key, allowed))
                or _use(operation.binding_keys)
                or f'"{operation.reference}" takes no bindings.'
            )
            collector.add(
                Diagnostic(
                    code="DF304",
                    location=source.locate(path),
                    path=path,
                    message=f'Unknown binding "{key}".',
                    suggestion=suggestion,
                )
            )


def _output_references(value: object, path: LogicalPath = ()) -> Iterator[LogicalPath]:
    """Find each mapping such as `{from: extract, output: records}` below a value."""
    items: Iterable[tuple[str | int, object]] = ()
    if isinstance(value, Mapping):
        items = value.items()
    elif isinstance(value, list):
        items = enumerate(value)
    for key, item in items:
        if isinstance(item, dict) and item.keys() == {"from", "output"}:
            yield (*path, key)
        else:
            yield from _output_references(item, (*path, key))


def _intended_parameter(problem: ParameterProblem) -> str | None:
    """Return the parameter that an unknown one misspells, if any."""
    name = str(problem.path[0])
    is_unknown = problem.kind is ParameterProblemKind.UNKNOWN_PARAMETER
    if not is_unknown or name in _TASK_FIELDS or name in _RETRIES_NAMES:
        return None
    return closest(name, problem.known_names)


def _describe_parameter(
    problem: ParameterProblem, operation: Operation
) -> tuple[str, str, str | None]:
    """Return the code, message and suggestion for a problem in a task's `with` values."""
    name = problem.path[0]
    suggestion: str | None
    if problem.kind is ParameterProblemKind.MISSING_PARAMETER and problem.known_names:
        names = one_of([f'"{option}"' for option in problem.known_names])
        return "DF302", f"Missing parameter {names}.", 'Add one of them under "with".'
    if problem.kind is ParameterProblemKind.CONFLICTING_PARAMETER:
        message = f'"{name}" and "{problem.found}" cannot be used together.'
        return "DF303", message, "Remove one of them."
    if problem.kind is ParameterProblemKind.EXCLUDED_BY_OPTION:
        message = f'"{name}" is not sent with the {problem.expected} {problem.found}.'
        return "DF303", message, f'Give another "{problem.expected}", such as POST.'
    if problem.kind is ParameterProblemKind.INVALID_OPTION:
        option = closest(str(problem.found), problem.known_names)
        message = f'"{problem.found}" is not a valid {name}.'
        return "DF303", message, did_you_mean(option) or _use(problem.known_names)
    if problem.kind is ParameterProblemKind.INVALID_MOMENT:
        message = f'"{problem.found}" is not a date and time with an offset.'
        return "DF303", message, 'Write it like "2026-01-01T08:00:00+00:00", or use a template.'
    if problem.kind is ParameterProblemKind.MISSING_PARAMETER:
        return "DF302", f'Missing parameter "{name}".', 'Add it under "with".'
    if problem.kind is ParameterProblemKind.UNREGISTERED_CALLABLE:
        option = closest(str(problem.found), problem.known_names)
        return (
            "DF305",
            f'Callable "{problem.found}" is not registered.',
            did_you_mean(option) or "Register it in dagfoundry.yaml.",
        )
    if problem.kind is ParameterProblemKind.UNLISTED_CLASS:
        option = closest(str(problem.found), problem.known_names)
        return (
            "DF307",
            f'Operator class "{problem.found}" is not listed.',
            did_you_mean(option) or 'List it under "operators" in dagfoundry.yaml.',
        )
    if problem.kind is ParameterProblemKind.INVALID_CLASS_PATH:
        dotted = str(problem.found).replace(":", ".")
        example = dotted if is_class_path(dotted) else "package.module.ClassName"
        return (
            "DF303",
            f'"{problem.found}" is not the import path of a class.',
            f'Write "{example}".' if example == dotted else f'Write it like "{example}".',
        )
    if problem.kind is ParameterProblemKind.INVALID_DURATION:
        message = f'"{problem.found}" is not a duration from 1s to {MAX_DURATION.days}d.'
        return "DF303", message, 'Write it like "5m", "1h30m" or "PT1H".'
    if problem.kind is ParameterProblemKind.RESERVED_ARGUMENT:
        argument = problem.path[-1]
        if argument in _TASK_FIELDS:
            suggestion = f'Use task-level "{argument}".'
        elif argument == "task_id":
            suggestion = 'Remove it. The key under "tasks" is the task ID.'
        elif argument == "task_group":
            suggestion = 'Put the task in a group under "tasks".'
        else:
            suggestion = "Remove it."
        return "DF304", f'DagFoundry sets the argument "{argument}" itself.', suggestion
    if problem.kind is ParameterProblemKind.WRONG_TYPE:
        expected, found = str(problem.expected), str(problem.found)
        message = f"Expected {with_article(expected)}, found {with_article(found)}."
        if found == "null":
            return "DF303", message, "Give it a value."
        needs_quotes = expected in ("string", "JSON value") and found in _QUOTABLE_TYPES
        return "DF303", message, "Put quotes around it." if needs_quotes else None
    if name in _TASK_FIELDS:
        suggestion = 'It belongs on the task, not under "with".'
    elif name in _RETRIES_NAMES:
        suggestion = 'Use task-level "retries".'
    else:
        suggestion = (
            did_you_mean(_intended_parameter(problem))
            or _use(problem.known_names)
            or f'"{operation.reference}" takes no parameters.'
        )
    return "DF304", f'Unknown parameter "{name}".', suggestion


def _use(names: Collection[str]) -> str | None:
    """Suggest the names that do exist, if there are any."""
    if not names:
        return None
    quoted = [f'"{name}"' for name in names]
    return f"Use {one_of(quoted)}."
