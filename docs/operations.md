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

These checks run offline. They do not open SQL files, look up connections or import your Python code.

## Parameters

| Operation | Parameter | Type | Required | Meaning |
| --- | --- | --- | --- | --- |
| `shell.run@1` | `command` | String | Yes | The command to run. It runs in the folder of the pipeline file |
| `sql.execute@1` | `connection` | String | Yes | The Airflow connection ID |
| `sql.execute@1` | `query` | String | Yes | SQL text, or the path to a `.sql` file. The path starts at the folder of the pipeline file |
| `python.call@1` | `callable` | String | Yes | The registered name of the callable |
| `python.call@1` | `arguments` | Mapping | No | The arguments to pass, by name |

Types are strict. `command: 42` is an error because YAML reads `42` as an integer. Write `command: "42"` instead.

`arguments` can hold strings, numbers, booleans, null, lists and mappings with string keys. Lists and mappings can be nested. Dates, `.nan` and `.inf` are errors. YAML reads an unquoted `2026-01-01` as a date, so put quotes around it.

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

## What happens in Airflow

| Operation | Airflow operator |
| --- | --- |
| `empty.run@1` | `EmptyOperator` |
| `shell.run@1` | `BashOperator` |
| `sql.execute@1` | `SQLExecuteQueryOperator` |
| `python.call@1` | `PythonOperator` |

Commands, SQL and the strings in `arguments` are Airflow templates. `{{ ds }}` is the day on which a scheduled run is due, in UTC. For a run at 01:00 in Paris that is the day before.

`{{ ds }}` needs a logical date. A manual run can have none, and then the task fails with `'ds' is undefined`. Either give the run a date, such as `airflow dags trigger my_dag --logical-date 2026-01-01`, or use `{{ (dag_run.logical_date or dag_run.run_after) | ds }}`, which falls back to the day the run is due.

Some mistakes cannot be found offline. These stop the DAG from loading, and Airflow shows the reason as an import error:

- An SQL file that does not exist.
- A callable that cannot be imported.
- A name under `arguments` that the callable does not accept.
