"""The operations that come with DagFoundry. Refer to them by constant, not by name."""

from dagfoundry.core.models import TASK_SETTINGS
from dagfoundry.registry.operations import (
    ExcludingOption,
    Operation,
    Parameter,
    ParameterType,
    Provider,
)

# The minimum is the version in the Airflow constraints named in docs/plan.md, which the tests use.
STANDARD = Provider("apache-airflow-providers-standard", "1.22", "2")
COMMON_SQL = Provider("apache-airflow-providers-common-sql", "3.2", "4")
HTTP = Provider("apache-airflow-providers-http", "6.4", "7")
KUBERNETES = Provider("apache-airflow-providers-cncf-kubernetes", "12.0", "13")

EMPTY = Operation("empty.run", 1, provider=STANDARD)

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
    provider=STANDARD,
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
    provider=COMMON_SQL,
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

PYTHON_CALLABLE = Operation(
    "python.call", 1, (_CALLABLE, _ARGUMENTS), returns_value=True, provider=STANDARD
)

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
    provider=STANDARD,
)

PYTHON_SHORT_CIRCUIT = Operation(
    "python.short_circuit", 1, (_CALLABLE, _ARGUMENTS), returns_value=True, provider=STANDARD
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
    provider=STANDARD,
)

_DEFERRABLE = Parameter(
    "deferrable",
    ParameterType.BOOLEAN,
    required=False,
    description="Whether the triggerer of Airflow waits in place of a worker. Without it, the "
    "setting of the deployment applies.",
)
_SENSOR_SETTINGS = (
    Parameter(
        "mode",
        ParameterType.OPTION,
        required=False,
        options=("reschedule", "poke"),
        description="With reschedule, which is the default, the task takes no worker between two "
        "checks. With poke it keeps its worker, which suits a check every few seconds.",
    ),
    Parameter(
        "poke_interval",
        ParameterType.DURATION,
        required=False,
        description="The time between two checks, such as 5m. The default is 1m.",
    ),
    Parameter(
        "timeout",
        ParameterType.DURATION,
        required=False,
        description="How long to wait before the task fails, such as 2h. Without it, the setting "
        "of the Airflow deployment applies, which is 7 days by default.",
    ),
    _DEFERRABLE,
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
        *_SENSOR_SETTINGS,
    ),
    provider=STANDARD,
)

FILE_WAIT = Operation(
    "file.wait",
    1,
    (
        Parameter(
            "path",
            ParameterType.STRING,
            accepts_outputs=True,
            description="The file or folder to wait for, which can have wildcards such as *. A "
            "relative path starts at the folder of the connection.",
        ),
        Parameter(
            "connection",
            ParameterType.STRING,
            required=False,
            description="The Airflow connection ID. The default is fs_default.",
        ),
        Parameter(
            "recursive",
            ParameterType.BOOLEAN,
            required=False,
            description="Whether ** in the path also looks in folders inside folders. The "
            "default is false.",
        ),
        *_SENSOR_SETTINGS,
    ),
    provider=STANDARD,
)

TIME_WAIT = Operation(
    "time.wait",
    1,
    (
        Parameter(
            "until",
            ParameterType.MOMENT,
            required=False,
            accepts_outputs=True,
            description="The date and time to wait for, such as '2026-01-01T08:00:00+00:00', or a "
            "template that gives one.",
        ),
        Parameter(
            "delay",
            ParameterType.DURATION,
            required=False,
            description="How long to wait after the end of the data interval of the run, or "
            "after the time that the run was due if it has none.",
        ),
        *_SENSOR_SETTINGS,
    ),
    provider=STANDARD,
    alternatives=(("until", "delay"), True),
)

HTTP_REQUEST = Operation(
    "http.request",
    1,
    (
        Parameter(
            "endpoint",
            ParameterType.STRING,
            required=False,
            accepts_outputs=True,
            description="The part of the URL after the address in the connection.",
        ),
        Parameter(
            "connection",
            ParameterType.STRING,
            required=False,
            description="The Airflow connection ID. The default is http_default.",
        ),
        Parameter(
            "method",
            ParameterType.OPTION,
            required=False,
            options=("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"),
            description="The HTTP method. The default is GET.",
        ),
        Parameter(
            "headers",
            ParameterType.STRING_MAPPING,
            required=False,
            accepts_outputs=True,
            description="The HTTP headers, by name.",
        ),
        Parameter(
            "data",
            ParameterType.JSON_MAPPING,
            required=False,
            accepts_outputs=True,
            excluded_by=ExcludingOption("method", ("HEAD",), default="GET"),
            description="The values to send, by name. They go in the URL of a GET request, and "
            "in a form otherwise.",
        ),
        Parameter(
            "body",
            ParameterType.STRING,
            required=False,
            accepts_outputs=True,
            excluded_by=ExcludingOption("method", ("GET", "HEAD"), default="GET"),
            description="The text to send, such as JSON. It needs a method such as POST.",
        ),
        Parameter(
            "check",
            ParameterType.CALLABLE_NAME,
            required=False,
            description="The name of a callable in dagfoundry.yaml that takes the response. The "
            "task fails if it returns False.",
        ),
        _DEFERRABLE,
    ),
    returns_value=True,
    names_outputs=False,
    provider=HTTP,
    alternatives=(("data", "body"), False),
)

HTTP_WAIT = Operation(
    "http.wait",
    1,
    (
        Parameter(
            "endpoint",
            ParameterType.STRING,
            accepts_outputs=True,
            description="The part of the URL after the address in the connection.",
        ),
        Parameter(
            "connection",
            ParameterType.STRING,
            required=False,
            description="The Airflow connection ID. The default is http_default.",
        ),
        Parameter(
            "headers",
            ParameterType.STRING_MAPPING,
            required=False,
            accepts_outputs=True,
            description="The HTTP headers, by name.",
        ),
        Parameter(
            "query",
            ParameterType.JSON_MAPPING,
            required=False,
            accepts_outputs=True,
            description="The values to send in the URL, by name.",
        ),
        Parameter(
            "check",
            ParameterType.CALLABLE_NAME,
            required=False,
            description="The name of a callable in dagfoundry.yaml that takes the response. The "
            "task waits until it returns True.",
        ),
        *_SENSOR_SETTINGS,
    ),
    provider=HTTP,
)

KUBERNETES_POD = Operation(
    "kubernetes.pod",
    1,
    (
        Parameter(
            "image",
            ParameterType.STRING,
            description="The container image to run.",
        ),
        Parameter(
            "command",
            ParameterType.STRING_LIST,
            required=False,
            accepts_outputs=True,
            description="The program and its first arguments. Without it, the entrypoint of the "
            "image runs.",
        ),
        Parameter(
            "args",
            ParameterType.STRING_LIST,
            required=False,
            accepts_outputs=True,
            description="The arguments of the program. Without it, those of the image apply.",
        ),
        # The provider turns this into objects that take only text before Airflow fills in outputs.
        Parameter(
            "env",
            ParameterType.STRING_MAPPING,
            required=False,
            description="The environment variables, by name.",
        ),
        Parameter(
            "name",
            ParameterType.STRING,
            required=False,
            description="The start of the name of the pod. The default is the ID of the task.",
        ),
        Parameter(
            "namespace",
            ParameterType.STRING,
            required=False,
            description="The namespace of the pod. Without it, the one of the connection applies.",
        ),
        Parameter(
            "service_account",
            ParameterType.STRING,
            required=False,
            description="The name of the service account of the pod.",
        ),
        Parameter(
            "requests",
            ParameterType.STRING_MAPPING,
            required=False,
            description="The resources that the pod needs, such as {cpu: 500m, memory: 1Gi}.",
        ),
        Parameter(
            "limits",
            ParameterType.STRING_MAPPING,
            required=False,
            description="The most resources that the pod can take, such as {memory: 2Gi}.",
        ),
        Parameter(
            "connection",
            ParameterType.STRING,
            required=False,
            description="The Airflow connection ID. The default is kubernetes_default.",
        ),
        Parameter(
            "startup_timeout",
            ParameterType.DURATION,
            required=False,
            description="How long the pod can take to start, such as 5m. The default is 2m.",
        ),
        _DEFERRABLE,
    ),
    provider=KUBERNETES,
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
            reserved=("dag", "task_group", "task_id", "inlets", "outlets", *TASK_SETTINGS),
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
    FILE_WAIT,
    TIME_WAIT,
    HTTP_REQUEST,
    HTTP_WAIT,
    KUBERNETES_POD,
    AIRFLOW_OPERATOR,
)
