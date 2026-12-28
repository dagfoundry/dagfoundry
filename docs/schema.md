# Pipeline schema, version 1

[Project index](../README.md) · [Plan](plan.md) · [Architecture](architecture.md) · [Authoring](authoring.md)

This page lists every field that a pipeline file and the project file can contain in v0.1. Before the 1.0 release the schema can change between minor releases, as described in [Schema stability before 1.0](plan.md#schema-stability-before-10).

## A complete file

One file declares one pipeline. This is the [customer example](../examples/customer.yaml), which uses every field on this page except `retries`.

```yaml
version: 1

pipeline:
  name: customer_pipeline
  owner: data-engineering
  schedule: "0 2 * * *"
  start_date: "2026-01-01"
  timezone: UTC
  catchup: false
  tags: [customers, ingestion]

tasks:
  extract:
    uses: sql.execute@1
    with:
      connection: postgres_default
      query: sql/extract.sql

  transform:
    uses: shell.run@1
    with:
      command: python transform.py
    needs: [extract]
```

## Which files are read

DagFoundry reads each file it is given, and every `.yaml` and `.yml` file inside each folder it is given, at any depth. In a folder it leaves out [project files](#project-file), names that start with a dot, such as `.github`, and links to other folders. A folder with no pipeline files is an error, so a wrong path cannot pass as a successful check.

Each file is read once, even if it is reached in more than one way. Files are always taken in the same order, whatever the operating system or the order in which they were given.

## Top level

| Field | Type | Required | Default | Example | Meaning |
| --- | --- | --- | --- | --- | --- |
| `version` | integer | Yes | | `1` | Selects the schema. Only `1` exists |
| `pipeline` | mapping | Yes | | See [Pipeline](#pipeline) | Settings for the whole DAG |
| `tasks` | mapping of task ID to task | Yes | | See [Tasks](#tasks) | The tasks in the DAG. At least one is required |

## Pipeline

| Field | Type | Required | Default | Example | Meaning |
| --- | --- | --- | --- | --- | --- |
| `name` | string | Yes | | `customer_pipeline` | The Airflow DAG ID. It must be unique across all the files checked together |
| `schedule` | string, mapping or null | Yes | | `"0 2 * * *"` | When the DAG runs. See [Schedule](#schedule) |
| `start_date` | date | Yes | | `"2026-01-01"` | The first day the DAG can run, written as `YYYY-MM-DD`. It means midnight in `timezone` |
| `timezone` | string | No | `UTC` | `Europe/Paris` | An IANA time zone name. It applies to `schedule` and `start_date` |
| `catchup` | boolean | No | `false` | `true` | Whether Airflow creates the runs missed since `start_date` |
| `owner` | string | No | None | `data-engineering` | The team or person responsible for the DAG |
| `tags` | list of strings | No | `[]` | `[customers, ingestion]` | Labels for finding the DAG in Airflow. Each can have up to 100 characters. Their order has no meaning |

`name` can contain ASCII letters, digits, underscores, hyphens and dots, up to 250 characters.

The defaults for `timezone` and `catchup` are fixed here. Airflow can change its own defaults per installation, which would let the same file behave differently in two environments.

### Schedule

| Value | Example | Meaning |
| --- | --- | --- |
| Cron expression with five fields | `"0 2 * * *"` | Minute, hour, day of month, month and day of week. Numbers are checked offline. Names such as `MON` are left for Airflow to check |
| Preset | `"@daily"` | One of `@once`, `@hourly`, `@daily`, `@weekly`, `@monthly`, `@quarterly` and `@yearly` |
| Exchange timetable | `{uses: exchange.nyse@1, with: {delay_minutes: 15}}` | `exchange.nyse@1` (`NYSETimetable`) or `exchange.nse@1` (`NSETimetable`). Uses the pipeline's `timezone` |
| Null | `null` | Never runs on its own. Someone or something has to trigger it |

`schedule` is required so that a pipeline never stops running because a line was left out. Write `schedule: null` for a pipeline that is only triggered manually.

Airflow's `@continuous` preset is not supported. It also needs a limit of one active run, and this version has no field for that.

## Tasks

Each key under `tasks` is a task ID. It can contain ASCII letters, digits, underscores and hyphens, up to 250 characters. Dots are not allowed, because a later version needs them to separate a task group from its tasks.

| Field | Type | Required | Default | Example | Meaning |
| --- | --- | --- | --- | --- | --- |
| `uses` | string | Yes | | `shell.run@1` | The operation to run, written as `<operation>@<major version>` |
| `with` | mapping of parameter name to value | No | `{}` | `{command: python transform.py}` | Parameters for the operation. Each operation defines its own, and some are required |
| `needs` | list of task IDs | No | `[]` | `[extract]` | Tasks that must finish successfully first. Their order has no meaning |
| `retries` | integer | No | Airflow's own default | `3` | How many times Airflow tries the task again after a failure. 0 or more |
| `bindings` | mapping of string to string | No | `{}` | `{source: customers_read}` | Logical resource aliases for container operations |

The order of tasks in the file has no meaning, and a task can name one that appears later. `needs` only sets the order. It does not pass data between tasks.

### Pass an output to another task

The inputs of a container operation take the output of an earlier task. This also makes the task wait for that one, so it needs no `needs` entry.

```yaml
tasks:
  extract:
    uses: database.extract@1
    bindings: {source: customers_read}
    with: {table: customers}

  validate:
    uses: quality.validate@1
    with:
      records: {from: extract, output: records}
```

The operations and their inputs come from the files listed under [`catalogs`](#project-file). Built-in operations such as `shell.run@1` have no inputs, so a reference there is an error.

A task cannot need itself, and tasks cannot need each other in a loop.

## Project file

A project can have one more file, named `dagfoundry.yaml`. It holds what the pipelines share. That is the Python callables that a [`python.call@1`](operations.md) task can name, the operator classes that an [`airflow.operator@1`](operations.md#use-any-airflow-operator) task can use, and the catalogs and runtime settings for container operations.

```yaml
version: 1

callables:
  clean_orders: customer_pipeline.tasks:clean_orders
```

| Field | Type | Required | Default | Example | Meaning |
| --- | --- | --- | --- | --- | --- |
| `version` | integer | Yes | | `1` | Selects the schema. Only `1` exists |
| `callables` | mapping of name to import path | No | `{}` | `{clean_orders: customer_pipeline.tasks:clean_orders}` | The callables that tasks can use, written as `package.module:function` |
| `operators` | mapping of name to import path | No | Every class is allowed | `{s3_copy: airflow.providers.amazon.aws.operators.s3.S3CopyObjectOperator}` | The operator classes that `airflow.operator@1` tasks can use, written as `package.module.ClassName`. `{}` allows none |
| `catalogs` | list of strings | No | `[]` | `[catalog.json]` | Paths to container ETL operation catalog files exported by `dagfoundry-container catalog`, relative to `dagfoundry.yaml` |
| `container_runtime` | mapping | No | None | `{image: dagfoundry-container:dev, environment: pilot, release: rel-001}` | Deployment runtime settings passed to `DagFoundryDockerOperator` |

DagFoundry uses the closest `dagfoundry.yaml` in the folder of the pipeline file or in a folder above it. The folder you run the command from makes no difference. A project without callables, container operations or a limit on operator classes needs no such file.

## Rules for every field

- An unknown field is an error. The message suggests the closest valid name.
- A repeated key in the same mapping is an error, even when both values are equal.
- Values are not converted. `catchup: "false"` is an error because the value is a string, and `version: "1"` is an error for the same reason.
- `start_date` can be written with or without quotes. Both forms mean the same day.
- Only `schedule` accepts null. Leave out any other optional field to get its default.

## Not in this version

These appear in the design documents and examples. Version 1 files reject them until the milestone that adds them.

| Feature | Milestone |
| --- | --- |
| Templates, `extends`, `parameters`, profiles and several pipelines in one file | [v0.3](plan.md#v03--reuse-definitions-across-teams) |
| Task groups, sensors, assets, callbacks and mapped tasks | [v0.5](plan.md#v05--broaden-airflow-coverage-in-increments) |
| Timeouts on a task | Not assigned to a milestone yet |
