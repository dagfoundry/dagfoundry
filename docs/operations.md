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
| `airflow.operator@1` | `class` | String | Yes | The import path of the operator class, or its name in [`dagfoundry.yaml`](#limit-the-operator-classes) |
| `airflow.operator@1` | `arguments` | Mapping | No | The arguments of the class's constructor, by name |

Types are strict. `command: 42` is an error because YAML reads `42` as an integer. Write `command: "42"` instead.

`arguments` can hold strings, numbers, booleans, null, lists, mappings with string keys and [outputs of other tasks](schema.md#pass-an-output-to-another-task), such as `{from: extract}`. Lists and mappings can be nested. Dates, `.nan` and `.inf` are errors. YAML reads an unquoted `2026-01-01` as a date, so put quotes around it.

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
