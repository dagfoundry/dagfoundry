"""The operations that come with DagFoundry. Refer to them by constant, not by name."""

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

BUILTIN_OPERATIONS = (EMPTY, SHELL, SQL, PYTHON_CALLABLE)
