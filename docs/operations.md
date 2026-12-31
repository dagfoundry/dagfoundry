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
| `dag.wait@1` | Waits for a run of another DAG, or for one task of it. | `dag`, `task`, `offset`, `timeout` |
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
| `dag.wait@1` | `timeout` | [Duration](schema.md#durations) | No | How long to wait before the task fails. Without it, the setting of the Airflow deployment applies, which is 7 days by default |
| `airflow.operator@1` | `class` | String | Yes | The import path of the operator class, or its name in [`dagfoundry.yaml`](#limit-the-operator-classes) |
| `airflow.operator@1` | `arguments` | Mapping | No | The arguments of the class's constructor, by name |

Types are strict. `command: 42` is an error because YAML reads `42` as an integer. Write `command: "42"` instead.

`arguments` and `conf` can hold strings, numbers, booleans, null, lists, mappings with string keys and [outputs of other tasks](schema.md#pass-an-output-to-another-task), such as `{from: extract}`. Lists and mappings can be nested. Dates, `.nan` and `.inf` are errors. YAML reads an unquoted `2026-01-01` as a date, so put quotes around it.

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
- It looks once a minute and takes no worker in between.
- A manual run without a logical date finds no matching run, so the task waits until its timeout.
- If the file of the other DAG is checked in the same command, a wrong `task` is an error. A DAG that is not in any file can be written in Python, so a wrong `dag` is not reported. Airflow does not report it either, and the task waits until its timeout.

`dag.trigger@1` starts a new run each time the task runs, also when it is retried or cleared. A paused DAG gets the run but does not start it, so `wait_for_completion` then waits.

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

- Set `retries`, `execution_timeout` and the other [task settings](schema.md#task-settings) on the task. They are errors under `arguments`, and so are `task_id`, `task_group` and `dag`, because DagFoundry sets them.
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
| `airflow.operator@1` | The class that the task names |

Commands, SQL and the strings in `arguments` are Airflow templates. `{{ ds }}` is the day on which a scheduled run is due, in UTC. For a run at 01:00 in Paris that is the day before.

`{{ ds }}` needs a logical date. A manual run can have none, and then the task fails with `'ds' is undefined`. Either give the run a date, such as `airflow dags trigger my_dag --logical-date 2026-01-01`, or use `{{ (dag_run.logical_date or dag_run.run_after) | ds }}`, which falls back to the day the run is due.

Some mistakes cannot be found offline. These stop the DAG from loading, and Airflow shows the reason as an import error:

- An SQL file that does not exist.
- A callable that cannot be imported.
- A name under `arguments` that the callable does not accept.
- An operator class that cannot be imported, that is not an operator, or that refuses its arguments.
- An output of another task in an operator argument that is not a template field.

An [exported file](authoring.md#export-python-files) does not check that a class is an operator, or that an output goes to a template field. Load the pipeline with `DAGFactory` once to find these mistakes.
