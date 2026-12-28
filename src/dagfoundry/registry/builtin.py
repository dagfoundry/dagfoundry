"""The operations that come with DagFoundry. Refer to them by constant, not by name."""

from dagfoundry.core.models import TASK_SETTINGS
from dagfoundry.registry.operations import Operation, Parameter, ParameterType

EMPTY = Operation("empty.run", 1)

SHELL = Operation("shell.run", 1, (Parameter("command", ParameterType.STRING),))

SQL = Operation(
    "sql.execute",
    1,
    (
        Parameter("connection", ParameterType.STRING),
        # SQL text or a path to a .sql file. Offline checks do not open the file.
        Parameter("query", ParameterType.STRING),
    ),
)

PYTHON_CALLABLE = Operation(
    "python.call",
    1,
    (
        Parameter("callable", ParameterType.CALLABLE_NAME),
        Parameter("arguments", ParameterType.JSON_MAPPING, required=False),
    ),
)

# Any operator class, for work that no other operation covers.
AIRFLOW_OPERATOR = Operation(
    "airflow.operator",
    1,
    (
        Parameter("class", ParameterType.OPERATOR_CLASS),
        Parameter(
            "arguments",
            ParameterType.JSON_MAPPING,
            required=False,
            # DagFoundry gives these to every operator itself.
            reserved=("dag", "task_id", *TASK_SETTINGS),
        ),
    ),
)

BUILTIN_OPERATIONS = (EMPTY, SHELL, SQL, PYTHON_CALLABLE, AIRFLOW_OPERATOR)
