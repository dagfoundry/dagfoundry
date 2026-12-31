"""The operations that come with DagFoundry. Refer to them by constant, not by name."""

from dagfoundry.core.models import TASK_SETTINGS
from dagfoundry.registry.operations import Operation, Parameter, ParameterType

EMPTY = Operation("empty.run", 1)

SHELL = Operation(
    "shell.run",
    1,
    (
        Parameter(
            "command",
            ParameterType.STRING,
            description="The command to run. It runs in the folder of the pipeline file.",
        ),
    ),
)

SQL = Operation(
    "sql.execute",
    1,
    (
        Parameter("connection", ParameterType.STRING, description="The Airflow connection ID."),
        # Offline checks do not open the file.
        Parameter(
            "query",
            ParameterType.STRING,
            description="SQL text, or the path to a .sql file. The path starts at the folder of "
            "the pipeline file.",
        ),
    ),
)

_CALLABLE = Parameter(
    "callable",
    ParameterType.CALLABLE_NAME,
    description="The name of the callable in dagfoundry.yaml.",
)
_ARGUMENTS = Parameter(
    "arguments",
    ParameterType.JSON_MAPPING,
    required=False,
    accepts_outputs=True,
    description="The arguments to pass, by name. A value can be the output of another task, such "
    "as {from: extract}.",
)

PYTHON_CALLABLE = Operation("python.call", 1, (_CALLABLE, _ARGUMENTS), returns_value=True)

PYTHON_BRANCH = Operation(
    "python.branch",
    1,
    (
        _CALLABLE,
        Parameter(
            "choices",
            ParameterType.TASK_NAMES,
            description="Every task or group that the callable can choose. Each of them needs "
            "this task.",
        ),
        _ARGUMENTS,
    ),
)

PYTHON_SHORT_CIRCUIT = Operation(
    "python.short_circuit", 1, (_CALLABLE, _ARGUMENTS), returns_value=True
)

# The operations that call a callable of the project.
PYTHON_OPERATIONS = (PYTHON_CALLABLE, PYTHON_BRANCH, PYTHON_SHORT_CIRCUIT)

DAG_TRIGGER = Operation(
    "dag.trigger",
    1,
    (
        Parameter("dag", ParameterType.STRING, description="The ID of the DAG to start."),
        Parameter(
            "conf",
            ParameterType.JSON_MAPPING,
            required=False,
            accepts_outputs=True,
            description="The configuration of the new run. A value can be the output of another "
            "task, such as {from: extract}.",
        ),
        Parameter(
            "wait_for_completion",
            ParameterType.BOOLEAN,
            required=False,
            description="Whether to wait for the end of the new run, and to fail if it fails. "
            "The default is false.",
        ),
    ),
)

DAG_WAIT = Operation(
    "dag.wait",
    1,
    (
        Parameter("dag", ParameterType.STRING, description="The ID of the DAG to wait for."),
        Parameter(
            "task",
            ParameterType.STRING,
            required=False,
            description="The ID of one task to wait for, with the names of its groups. Without "
            "it, the whole run has to succeed.",
        ),
        Parameter(
            "offset",
            ParameterType.DURATION,
            required=False,
            description="How much earlier the logical date of the other run is, such as 1h. "
            "Without it, both runs have the same logical date.",
        ),
        Parameter(
            "timeout",
            ParameterType.DURATION,
            required=False,
            description="How long to wait before the task fails, such as 2h. Without it, the "
            "setting of the Airflow deployment applies, which is 7 days by default.",
        ),
    ),
)

# Any operator class, for work that no other operation covers.
AIRFLOW_OPERATOR = Operation(
    "airflow.operator",
    1,
    (
        Parameter(
            "class",
            ParameterType.OPERATOR_CLASS,
            description="The import path of the operator class, or its name in dagfoundry.yaml.",
        ),
        Parameter(
            "arguments",
            ParameterType.JSON_MAPPING,
            required=False,
            # DagFoundry gives these to every operator itself.
            reserved=("dag", "task_group", "task_id", *TASK_SETTINGS),
            accepts_outputs=True,
            description="The arguments of the constructor of the class, by name. A value can be "
            "the output of another task, such as {from: extract}.",
        ),
    ),
    returns_value=True,
)

BUILTIN_OPERATIONS = (
    EMPTY,
    SHELL,
    SQL,
    PYTHON_CALLABLE,
    PYTHON_BRANCH,
    PYTHON_SHORT_CIRCUIT,
    DAG_TRIGGER,
    DAG_WAIT,
    AIRFLOW_OPERATOR,
)
