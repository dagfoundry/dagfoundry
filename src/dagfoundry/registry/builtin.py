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

PYTHON_CALLABLE = Operation(
    "python.call",
    1,
    (
        Parameter(
            "callable",
            ParameterType.CALLABLE_NAME,
            description="The name of the callable in dagfoundry.yaml.",
        ),
        Parameter(
            "arguments",
            ParameterType.JSON_MAPPING,
            required=False,
            accepts_outputs=True,
            description="The arguments to pass, by name. A value can be the output of another "
            "task, such as {from: extract}.",
        ),
    ),
    returns_value=True,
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

BUILTIN_OPERATIONS = (EMPTY, SHELL, SQL, PYTHON_CALLABLE, AIRFLOW_OPERATOR)
