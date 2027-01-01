# Built-in operations

[Project index](../README.md) · [Plan](plan.md) · [Architecture](architecture.md) · [Authoring](authoring.md)

The names `empty.run` and `python.call` can still change before the first release.

A task names its operation in `uses` and passes parameters in `with`. Write `uses` as the operation ID, `@` and the major version, such as `shell.run@1`. The version is always required.

| Operation | What it does | Parameters |
| --- | --- | --- |
| `empty.run@1` | Nothing. Use it to join or split branches. | None |
| `shell.run@1` | Runs a shell command. | `command` |
| `sql.execute@1` | Runs SQL on a connection. | `connection`, `query` |
| `python.call@1` | Calls a registered Python callable. | `callable`, `arguments` |
| `python.branch@1` | Calls a callable that chooses which tasks run next. | `callable`, `choices`, `arguments` |
| `python.short_circuit@1` | Calls a callable that says whether the tasks after it run. | `callable`, `arguments` |
| `dag.trigger@1` | Starts a run of another DAG. | `dag`, `conf`, `wait_for_completion` |
| `dag.wait@1` | Waits for a run of another DAG, or for one task of it. | `dag`, `task`, `offset`, [sensor settings](#sensor-settings) |
| `file.wait@1` | Waits for a file or a folder. | `path`, `connection`, `recursive`, [sensor settings](#sensor-settings) |
| `time.wait@1` | Waits until a time, or for a while. | `until` or `delay`, [sensor settings](#sensor-settings) |
| `http.request@1` | Sends an HTTP request. | `endpoint`, `connection`, `method`, `headers`, `data` or `body`, `check`, `deferrable` |
| `http.wait@1` | Waits until a URL answers. | `endpoint`, `connection`, `headers`, `query`, `check`, [sensor settings](#sensor-settings) |
| `kubernetes.pod@1` | Runs a container image in a Kubernetes pod. | `image`, `command`, `args`, `env` and more |
| `airflow.operator@1` | Runs any Airflow operator or sensor. | `class`, `arguments` |

These checks run offline. They do not open SQL files, look up connections or import your Python code or an operator.

## Parameters

| Operation | Parameter | Type | Required | Meaning |
| --- | --- | --- | --- | --- |
| `shell.run@1` | `command` | String | Yes | The command to run. It runs in the folder of the pipeline file |
| `sql.execute@1` | `connection` | String | Yes | The Airflow connection ID |
| `sql.execute@1` | `query` | String | Yes | SQL text, or the path to a `.sql` file. The path starts at the folder of the pipeline file |
| `python.call@1` | `callable` | String | Yes | The registered name of the callable |
| `python.call@1` | `arguments` | Mapping | No | The arguments to pass, by name |
| `python.branch@1` | `callable` | String | Yes | The registered name of the callable |
| `python.branch@1` | `choices` | List of strings | Yes | Every task or group that the callable can choose |
| `python.branch@1` | `arguments` | Mapping | No | The arguments to pass, by name |
| `python.short_circuit@1` | `callable` | String | Yes | The registered name of the callable |
| `python.short_circuit@1` | `arguments` | Mapping | No | The arguments to pass, by name |
| `dag.trigger@1` | `dag` | String | Yes | The ID of the DAG to start |
| `dag.trigger@1` | `conf` | Mapping | No | The configuration of the new run |
| `dag.trigger@1` | `wait_for_completion` | Boolean | No | Whether to wait for the end of the new run, and to fail if it fails. The default is `false` |
| `dag.wait@1` | `dag` | String | Yes | The ID of the DAG to wait for |
| `dag.wait@1` | `task` | String | No | The ID of one task to wait for, with the names of its groups. Without it, the whole run has to succeed |
| `dag.wait@1` | `offset` | [Duration](schema.md#durations) | No | How much earlier the logical date of the other run is |
| `dag.wait@1` | `mode` | String | No | `reschedule`, which is the default, or `poke`. See [Sensor settings](#sensor-settings) |
| `dag.wait@1` | `poke_interval` | [Duration](schema.md#durations) | No | The time between two checks. The default is `1m` |
| `dag.wait@1` | `timeout` | [Duration](schema.md#durations) | No | How long to wait before the task fails. Without it, the setting of the Airflow deployment applies, which is 7 days by default |
| `dag.wait@1` | `deferrable` | Boolean | No | Whether the triggerer waits in place of a worker. Without it, the setting of the deployment applies |
| `file.wait@1` | `path` | String | Yes | The file or folder to wait for. It can have wildcards such as `*`. A relative path starts at the folder of the connection |
| `file.wait@1` | `connection` | String | No | The Airflow connection ID. The default is `fs_default` |
| `file.wait@1` | `recursive` | Boolean | No | Whether `**` in the path also looks in folders inside folders. The default is `false` |
| `file.wait@1` | `mode` | String | No | `reschedule`, which is the default, or `poke`. See [Sensor settings](#sensor-settings) |
| `file.wait@1` | `poke_interval` | [Duration](schema.md#durations) | No | The time between two checks. The default is `1m` |
| `file.wait@1` | `timeout` | [Duration](schema.md#durations) | No | How long to wait before the task fails. Without it, the setting of the Airflow deployment applies, which is 7 days by default |
| `file.wait@1` | `deferrable` | Boolean | No | Whether the triggerer waits in place of a worker. Without it, the setting of the deployment applies |
| `time.wait@1` | `until` | String | No | The date and time to wait for, with its offset from UTC, or a template that gives one. Give either `until` or `delay` |
| `time.wait@1` | `delay` | [Duration](schema.md#durations) | No | How long to wait after the end of the data interval of the run, or after the time that the run was due if it has none |
| `time.wait@1` | `mode` | String | No | `reschedule`, which is the default, or `poke`. See [Sensor settings](#sensor-settings) |
| `time.wait@1` | `poke_interval` | [Duration](schema.md#durations) | No | The time between two checks. The default is `1m` |
| `time.wait@1` | `timeout` | [Duration](schema.md#durations) | No | How long to wait before the task fails. Without it, the setting of the Airflow deployment applies, which is 7 days by default |
| `time.wait@1` | `deferrable` | Boolean | No | Whether the triggerer waits in place of a worker. Without it, the setting of the deployment applies |
| `http.request@1` | `endpoint` | String | No | The part of the URL after the address in the connection |
| `http.request@1` | `connection` | String | No | The Airflow connection ID. The default is `http_default` |
| `http.request@1` | `method` | String | No | `GET`, which is the default, `POST`, `PUT`, `PATCH`, `DELETE` or `HEAD` |
| `http.request@1` | `headers` | Mapping of strings | No | The HTTP headers, by name |
| `http.request@1` | `data` | Mapping | No | The values to send, by name. They go in the URL of a `GET` request, and in a form otherwise. `HEAD` sends none |
| `http.request@1` | `body` | String | No | The text to send, such as JSON. It cannot be used together with `data`, or with `GET` or `HEAD` |
| `http.request@1` | `check` | String | No | The registered name of a callable that takes the response. The task fails if it returns `False` |
| `http.request@1` | `deferrable` | Boolean | No | Whether the triggerer sends the request in place of a worker. Without it, the setting of the deployment applies |
| `http.wait@1` | `endpoint` | String | Yes | The part of the URL after the address in the connection |
| `http.wait@1` | `connection` | String | No | The Airflow connection ID. The default is `http_default` |
| `http.wait@1` | `headers` | Mapping of strings | No | The HTTP headers, by name |
| `http.wait@1` | `query` | Mapping | No | The values to send in the URL, by name |
| `http.wait@1` | `check` | String | No | The registered name of a callable that takes the response. The task waits until it returns `True` |
| `http.wait@1` | `mode` | String | No | `reschedule`, which is the default, or `poke`. See [Sensor settings](#sensor-settings) |
| `http.wait@1` | `poke_interval` | [Duration](schema.md#durations) | No | The time between two checks. The default is `1m` |
| `http.wait@1` | `timeout` | [Duration](schema.md#durations) | No | How long to wait before the task fails. Without it, the setting of the Airflow deployment applies, which is 7 days by default |
| `http.wait@1` | `deferrable` | Boolean | No | Whether the triggerer waits in place of a worker. Without it, the setting of the deployment applies |
| `kubernetes.pod@1` | `image` | String | Yes | The container image to run |
| `kubernetes.pod@1` | `command` | List of strings | No | The program and its first arguments. Without it, the entrypoint of the image runs |
| `kubernetes.pod@1` | `args` | List of strings | No | The arguments of the program. Without it, those of the image apply |
| `kubernetes.pod@1` | `env` | Mapping of strings | No | The environment variables, by name |
| `kubernetes.pod@1` | `name` | String | No | The start of the name of the pod. The default is the ID of the task |
| `kubernetes.pod@1` | `namespace` | String | No | The namespace of the pod. Without it, the one of the connection applies |
| `kubernetes.pod@1` | `service_account` | String | No | The name of the service account of the pod |
| `kubernetes.pod@1` | `requests` | Mapping of strings | No | The resources that the pod needs, such as `{cpu: 500m, memory: 1Gi}` |
| `kubernetes.pod@1` | `limits` | Mapping of strings | No | The most resources that the pod can take, such as `{memory: 2Gi}` |
| `kubernetes.pod@1` | `connection` | String | No | The Airflow connection ID. The default is `kubernetes_default` |
| `kubernetes.pod@1` | `startup_timeout` | [Duration](schema.md#durations) | No | How long the pod can take to start. The default is `2m` |
| `kubernetes.pod@1` | `deferrable` | Boolean | No | Whether the triggerer waits for the pod in place of a worker. Without it, the setting of the deployment applies |
| `airflow.operator@1` | `class` | String | Yes | The import path of the operator class, or its name in [`dagfoundry.yaml`](#limit-the-operator-classes) |
| `airflow.operator@1` | `arguments` | Mapping | No | The arguments of the class's constructor, by name |

Types are strict. `command: 42` is an error because YAML reads `42` as an integer. Write `command: "42"` instead.

`arguments`, `conf`, `data` and `query` can hold strings, numbers, booleans, null, lists, mappings with string keys and [outputs of other tasks](schema.md#pass-an-output-to-another-task), such as `{from: extract}`. Lists and mappings can be nested. Dates, `.nan` and `.inf` are errors. YAML reads an unquoted `2026-01-01` as a date, so put quotes around it.

## Example

```yaml
tasks:
  start:
    uses: empty.run@1

  extract:
    uses: sql.execute@1
    with:
      connection: postgres_default
      query: sql/extract.sql
    needs: [start]

  clean:
    uses: python.call@1
    with:
      callable: clean_orders
      arguments:
        since: "2026-01-01"
        columns: [id, amount]
    needs: [extract]

  publish:
    uses: shell.run@1
    with:
      command: python publish.py
    needs: [clean]
```

## Register a Python callable

A task can only call a callable that the project has registered. List it in `dagfoundry.yaml`, the [project file](schema.md#project-file), with a name and an import path written as `package.module:function`.

```yaml
version: 1

callables:
  clean_orders: customer_pipeline.tasks:clean_orders
```

Validation checks how the import path is written. It does not import the module, so a wrong module or function name is not found offline. Airflow imports it when it loads the DAG, and the module must be importable there.

## Choose which tasks run

A `python.branch@1` task calls a callable that returns the ID of the task to run next, or a list of IDs. The other tasks right after the branch are skipped. List every task that it can return under `choices`.

```yaml
tasks:
  choose:
    uses: python.branch@1
    with:
      callable: full_or_changes
      choices: [full, changes]

  full:
    uses: shell.run@1
    with: {command: python full.py}
    needs: [choose]

  changes:
    uses: shell.run@1
    with: {command: python changes.py}
    needs: [choose]

  report:
    uses: shell.run@1
    with: {command: python report.py}
    needs: [full, changes]
    trigger_rule: none_failed_min_one_success
```

- Each choice must exist and must have the branch in its `needs`. A task that needs the branch and can never be chosen is an error too.
- A choice can be a [task group](schema.md#task-groups). The callable then returns the ID of the group.
- The callable returns IDs as Airflow shows them. In a group that is `load.full`, although `choices` can say `full` inside the group.
- Give the task that joins the branches the trigger rule `none_failed_min_one_success`. With the default rule it is skipped, because one side always is.
- Offline checks do not run the callable. If it returns the ID of a task that does not exist, the branch fails. If it returns a task that does not come right after the branch, Airflow skips every choice.

A `python.short_circuit@1` task skips everything after it if its callable returns `False`, `None`, zero or something empty. That includes tasks with another trigger rule, except `always`. A task with that rule does not wait for the ones before it.

## Start or wait for another DAG

```yaml
tasks:
  wait_for_orders:
    uses: dag.wait@1
    with: {dag: orders, task: load.items, offset: 1h, timeout: 2h}

  start_export:
    uses: dag.trigger@1
    with:
      dag: export
      conf: {day: "{{ ds }}"}
      wait_for_completion: true
    needs: [wait_for_orders]
```

`dag.wait@1` looks for a run with the same logical date as its own. If the other DAG is scheduled at 05:00 and this one at 06:00, write `offset: 1h`.

- It fails as soon as the other task or run fails. If the other task is skipped, it is skipped too.
- It looks once a minute and takes no worker in between, unless its [sensor settings](#sensor-settings) say otherwise.
- A manual run without a logical date finds no matching run, so the task waits until its timeout.
- If the file of the other DAG is checked in the same command, a wrong `task` is an error. A DAG that is not in any file can be written in Python, so a `dag` that no pipeline has is only a [warning](schema.md#links-between-pipelines). Airflow does not report it, and the task waits until its timeout.

`dag.trigger@1` starts a new run each time the task runs, also when it is retried or cleared. A paused DAG gets the run but does not start it, so `wait_for_completion` then waits.

## Wait for a file, a time or a URL

```yaml
tasks:
  wait_for_file:
    uses: file.wait@1
    with: {path: "orders/{{ ds }}/*.csv", connection: landing, timeout: 2h}

  wait_for_opening:
    uses: time.wait@1
    with: {until: "{{ data_interval_end.replace(hour=8) }}"}

  let_data_settle:
    uses: time.wait@1
    with: {delay: 15m}

  wait_for_api:
    uses: http.wait@1
    with: {endpoint: health, connection: orders_api, poke_interval: 30s}
```

- `file.wait@1` looks in the file system of the worker, or of the triggerer if the task is deferrable. A folder counts once it has a file in it.
- `until` needs an offset, such as `"2026-01-01T08:00:00+00:00"`. Airflow would read a time without one in the time zone of the deployment, and not in that of the pipeline. The times that a template gives, such as `data_interval_end`, are in UTC, so the example waits until 08:00 UTC. Offline checks do not see what a template gives.
- `http.wait@1` sends a `GET` request. It waits while the answer is 404 and fails at once with any other error.

### Sensor settings

The operations that wait share four settings.

| Setting | What it does |
| --- | --- |
| `mode` | With `reschedule` the task gives its worker back between two checks. With `poke` it keeps the worker, which suits a check every few seconds. Airflow's own default is `poke` |
| `poke_interval` | The time between two checks |
| `timeout` | How long the task waits in all. It then fails |
| `deferrable` | With `true` the triggerer waits, and `mode` has no effect. The deployment must run a triggerer |

Two sensors of Airflow differ when they are deferrable. `time.wait@1` with `until` has no timeout then, and it does not follow the setting of the deployment, so write `deferrable: true` to get it. `http.wait@1` with a `check` is never deferred.

## Send an HTTP request

```yaml
tasks:
  fetch:
    uses: http.request@1
    with:
      connection: orders_api
      endpoint: "orders/{{ ds }}"

  report:
    uses: http.request@1
    with:
      connection: orders_api
      endpoint: reports
      method: POST
      headers: {Content-Type: application/json}
      body: {from: fetch}
```

- The address and the login come from the connection. Keep passwords and tokens there and not in `headers`.
- The output of the task is the text of the response. It has no named outputs, so write `{from: fetch}`.
- The task fails if the status is an error. For any other test, register a [callable](#register-a-python-callable) that takes the response and name it under `check`.
- `body` is sent as it is. Add the `Content-Type` that the server expects.
- A deferrable request can be sent twice if the triggerer restarts. Use it only where that does no harm.

## Run a Kubernetes pod

```yaml
tasks:
  transform:
    uses: kubernetes.pod@1
    with:
      image: registry.example.com/transform:1.4.0
      command: [python, -m, transform]
      args: [--day, "{{ ds }}"]
      env: {TARGET: warehouse}
      namespace: data
      requests: {cpu: 500m, memory: 1Gi}
      limits: {memory: 2Gi}
```

- Write a number in quotes, such as `limits: {cpu: "2"}`.
- The pod is deleted when the task ends. Its log stays in Airflow.
- `command` and `args` can hold the [output of another task](schema.md#pass-an-output-to-another-task), such as `args: [--orders, {from: fetch}]`. `env` cannot, because the Airflow operator fails with one.
- The task has no output. Let the program write to a table or a file.
- Do not put a password in `env`, because the pipeline file and Airflow show it. Give the pod a `service_account` that can read the secret.
- Volumes, secrets, tolerations and the other settings of a pod have no parameter. Use the [operator itself](#use-any-airflow-operator) for those that are plain values.

## Use any Airflow operator

`airflow.operator@1` runs an operator or a sensor that has no operation of its own. Name the class by its import path and pass the arguments of its constructor.

```yaml
tasks:
  archive:
    uses: airflow.operator@1
    with:
      class: airflow.providers.amazon.aws.operators.s3.S3CopyObjectOperator
      arguments:
        source_bucket_key: s3://raw/orders/{{ ds }}.csv
        dest_bucket_key: s3://archive/orders/{{ ds }}.csv
    retries: 3
```

Offline, DagFoundry checks that `class` is written like an import path and that `arguments` holds plain values. It does not import the class, so only Airflow can find a wrong class name or argument.

- Set `retries`, `execution_timeout` and the other [task settings](schema.md#task-settings) on the task. They are errors under `arguments`, and so are `inlets` and `outlets`, which list [assets](schema.md#assets) on the task. `task_id`, `task_group` and `dag` are errors too, because DagFoundry sets them.
- The arguments reach the class unchanged. The class decides which of them are templates.
- The [output of another task](schema.md#pass-an-output-to-another-task) works only in an argument that the class lists in its `template_fields`. Airflow fills in no others.
- An argument that must be a Python object, such as a function, cannot be written.
- Some operators load a file when an argument ends like a file name, such as `.sql` or `.sh`. Airflow then looks next to the Python file that defines the DAG, not next to the pipeline file. `plan` does not report a change in such a file. Use `shell.run@1` and `sql.execute@1` for commands and queries.

### Limit the operator classes

By default a task can use every class. To allow only some, list them by name under `operators` in `dagfoundry.yaml`.

```yaml
version: 1

operators:
  s3_copy: airflow.providers.amazon.aws.operators.s3.S3CopyObjectOperator
```

A task can then write `class: s3_copy` or the import path. Any other class is an error.

## What happens in Airflow

| Operation | Airflow operator |
| --- | --- |
| `empty.run@1` | `EmptyOperator` |
| `shell.run@1` | `BashOperator` |
| `sql.execute@1` | `SQLExecuteQueryOperator` |
| `python.call@1` | `PythonOperator` |
| `python.branch@1` | `BranchPythonOperator` |
| `python.short_circuit@1` | `ShortCircuitOperator` |
| `dag.trigger@1` | `TriggerDagRunOperator` |
| `dag.wait@1` | `ExternalTaskSensor` |
| `file.wait@1` | `FileSensor` |
| `time.wait@1` | `DateTimeSensor` or `DateTimeSensorAsync` for `until`, and `TimeDeltaSensor` for `delay` |
| `http.request@1` | `HttpOperator` |
| `http.wait@1` | `HttpSensor` |
| `kubernetes.pod@1` | `KubernetesPodOperator` |
| `airflow.operator@1` | The class that the task names |

The operators come from these packages. An exported manifest lists those that its pipelines need. DagFoundry is tested with the lowest version of each range.

| Package | Operations |
| --- | --- |
| `apache-airflow-providers-standard>=1.22,<2` | `empty.run`, `shell.run`, `time.wait`, `file.wait` and those that start with `python` or `dag` |
| `apache-airflow-providers-common-sql>=3.2,<4` | `sql.execute` |
| `apache-airflow-providers-http>=6.4,<7` | `http.request`, `http.wait` |
| `apache-airflow-providers-cncf-kubernetes>=12.0,<13` | `kubernetes.pod` |

A task whose package is missing stops the DAG from loading, and the message names the package.

Commands, SQL and the strings in `arguments` are Airflow templates. So are `path`, `until`, `endpoint`, `headers`, `data`, `body`, `query`, and all texts of a pod except `service_account`. `{{ ds }}` is the day on which a scheduled run is due, in UTC. For a run at 01:00 in Paris that is the day before.

`{{ ds }}` needs a logical date. A manual run can have none, and then the task fails with `'ds' is undefined`. Either give the run a date, such as `airflow dags trigger my_dag --logical-date 2026-01-01`, or use `{{ (dag_run.logical_date or dag_run.run_after) | ds }}`, which falls back to the day the run is due.

Some mistakes cannot be found offline. These stop the DAG from loading, and Airflow shows the reason as an import error:

- An SQL file that does not exist.
- A callable that cannot be imported.
- A name under `arguments` that the callable does not accept.
- An operator class that cannot be imported, that is not an operator, or that refuses its arguments.
- An output of another task in an operator argument that is not a template field.

An [exported file](authoring.md#export-python-files) does not check that a class is an operator, or that an output goes to a template field. Load the pipeline with `DAGFactory` once to find these mistakes.
