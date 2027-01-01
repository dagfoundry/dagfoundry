# Pipeline schema, version 1

[Project index](../README.md) · [Plan](plan.md) · [Architecture](architecture.md) · [Authoring](authoring.md)

This page lists every field that a pipeline file and the project file can contain in v0.1. An editor can [complete and check them](authoring.md#complete-and-check-files-in-an-editor) while you type. Before the 1.0 release the schema can change between minor releases, as described in [Schema stability before 1.0](plan.md#schema-stability-before-10).

## A complete file

One file declares one pipeline. This is the [customer example](../examples/customer.yaml), which leaves out most of the optional fields.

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
| `defaults` | mapping | No | `{}` | See [Defaults](#defaults) | Settings for every task in the file that does not set them itself |
| `tasks` | mapping of task ID to task | Yes | | See [Tasks](#tasks) | The tasks in the DAG. At least one is required |

## Pipeline

| Field | Type | Required | Default | Example | Meaning |
| --- | --- | --- | --- | --- | --- |
| `name` | string | Yes | | `customer_pipeline` | The Airflow DAG ID. It must be unique across all the files checked together |
| `schedule` | string, mapping or null | Yes | | `"0 2 * * *"` | When the DAG runs. See [Schedule](#schedule) |
| `start_date` | date | Yes | | `"2026-01-01"` | The first day the DAG can run, written as `YYYY-MM-DD`. It means midnight in `timezone` |
| `timezone` | string | No | `UTC` | `Europe/Paris` | An IANA time zone name. It applies to `schedule`, `start_date` and `end_date` |
| `catchup` | boolean | No | `false` | `true` | Whether Airflow creates the runs missed since `start_date` |
| `owner` | string | No | None | `data-engineering` | The team or person responsible for the DAG |
| `tags` | list of strings | No | `[]` | `[customers, ingestion]` | Labels for finding the DAG in Airflow. Each can have up to 100 characters. Their order has no meaning |
| `description` | string | No | None | `Loads the orders of the day.` | A short text that Airflow shows next to the DAG |
| `doc_md` | string | No | None | `Ask the sales team before a rerun.` | Notes on the DAG in Markdown, which Airflow shows. It is always text, never the path of a file |
| `end_date` | date | No | None | `"2026-12-31"` | When the DAG stops, written like `start_date` and not before it. It means midnight at the start of that day in `timezone`, as in Airflow, so a run due later that day does not start |
| `max_active_runs` | integer | No | `16`, or `1` with `@continuous` | `1` | How many runs of the DAG can be active at once. 1 or more |
| `max_active_tasks` | integer | No | `16` | `4` | How many tasks can run at once in each run of the DAG. 1 or more |
| `dagrun_timeout` | [duration](#durations) | No | None | `2h` | How long a run can take before Airflow fails it. Longer than zero |
| `is_paused_upon_creation` | boolean | No | `true` | `false` | Whether the DAG is paused when Airflow first sees it. A later change has no effect on a DAG that Airflow already knows |
| `params` | mapping of param name to param | No | `{}` | `{region: {type: string, default: eu}}` | Values that a person can set when triggering the DAG. See [Params](#params) |

`name` can contain ASCII letters, digits, underscores, hyphens and dots, up to 250 characters.

The defaults for `timezone`, `catchup`, `max_active_runs`, `max_active_tasks` and `is_paused_upon_creation` are fixed here. Airflow can change its own defaults per installation, which would let the same file behave differently in two environments. The last three are the values that Airflow ships with. If your installation uses other ones, set the fields in the file.

### Schedule

| Value | Example | Meaning |
| --- | --- | --- |
| Cron expression with five fields | `"0 2 * * *"` | Minute, hour, day of month, month and day of week. Numbers are checked offline. Names such as `MON` are left for Airflow to check |
| Preset | `"@daily"` | One of `@once`, `@continuous`, `@hourly`, `@daily`, `@weekly`, `@monthly`, `@quarterly` and `@yearly` |
| Exchange timetable | `{uses: exchange.nyse@1, with: {delay_minutes: 15}}` | `exchange.nyse@1` (`NYSETimetable`) or `exchange.nse@1` (`NSETimetable`). Uses the pipeline's `timezone` |
| [Assets](#assets) | `{assets: [orders, stock]}` | Runs when tasks of other pipelines have updated the assets, also combined with a time |
| Null | `null` | Never runs on its own. Someone or something has to trigger it |

`schedule` is required so that a pipeline never stops running because a line was left out. Write `schedule: null` for a pipeline that is only triggered manually.

`@continuous` starts a new run as soon as the previous one ends. It allows one active run, so `max_active_runs` is 1 and any other number is an error.

### Assets

An asset is a name for data that a task produces, such as a table or a folder. A pipeline can run when its assets have been updated, instead of at a time that is a guess of when they are ready. The task that updates an asset lists it under `outlets`, and Airflow counts the asset as updated when that task succeeds.

```yaml
# orders.yaml
tasks:
  load:
    uses: shell.run@1
    with: {command: python load.py}
    outlets: [orders]
```

```yaml
# report.yaml
pipeline:
  name: report
  schedule:
    assets: [orders, stock]
  start_date: "2026-01-01"
```

| Field of `schedule` | Example | Meaning |
| --- | --- | --- |
| `assets` | `[orders, stock]` | Required. The assets to run after |
| `or_time` | `"@daily"` | Also runs at this time, whether or not the assets were updated |
| `and_time` | `"@daily"` | Runs once this time has passed and the assets were updated |

`assets` is one of these:

| Value | Example | Runs after an update of |
| --- | --- | --- |
| Asset | `orders` | That asset |
| List | `[orders, stock]` | All of them, since the last run |
| `all` | `{all: [orders, stock]}` | All of them, like a list |
| `any` | `{any: [orders, stock]}` | Any of them |

The entries of a list can be conditions too, as in `{any: [stock, {all: [orders, prices]}]}`. Their order has no meaning. A time is a cron expression, a preset other than `@once` and `@continuous`, or an exchange timetable, and it uses the `timezone` of the pipeline. A pipeline has `or_time` or `and_time`, not both.

An asset is written in one of three ways:

| Value | Name | URI |
| --- | --- | --- |
| `orders` | `orders` | `orders` |
| `s3://lake/orders` | `s3://lake/orders` | `s3://lake/orders` |
| `{name: orders, uri: s3://lake/orders}` | `orders` | `s3://lake/orders` |

The URI only identifies the data. Airflow does not open it, and does not look whether the data changed. These are errors offline:

- A name or URI that is empty, longer than 1500 characters or has a template in it, and the names `self` and `context`.
- A `uri` without a scheme, with a space, or with the scheme `airflow`. The same goes for a text with `://` in it.
- A password in a URI. Keep it in an Airflow connection.
- A URI that lacks a part its scheme needs. This is checked for `bigquery`, `file`, `ftp`, `mariadb`, `mysql`, `postgres`, `postgresql`, `s3`, `sftp` and `snowflake`. For example, `postgres` needs `postgres://host/database/schema/table`.
- One name with two URIs, or one URI with two names, in the pipelines that are checked together. Airflow would use only one of the two, and an update of the other would start no run. Two ways to write the same URI, such as with and without a slash at the end, are no conflict.

### Links between pipelines

`dagfoundry validate` also compares what the pipelines need from each other. These are warnings, so the exit code stays 0.

| Warning | Code |
| --- | --- |
| A pipeline is scheduled on an asset, or a task has it under `inlets`, and no pipeline has it under `outlets` | DF104 |
| `dag` of `dag.trigger@1` or `dag.wait@1` is the ID of no pipeline | DF101 |
| Pipelines start each other without end, through assets and `dag.trigger@1` | DF205 |
| Tasks with `dag.wait@1` wait for each other, so that none of them can go on | DF205 |

- The first two need the whole set of pipelines. They are left out if you give single files instead of a folder, and while any file has an error.
- A system outside these files can update an asset, and a DAG can be written in Python. The warning is then expected.
- A pipeline that starts another one and then waits for it is not a loop. Neither is a wait with an `offset`, which is for an earlier run.
- Only `dag.trigger@1` and `dag.wait@1` are followed. An `airflow.operator@1` task that starts or waits for a DAG is not.

[`dagfoundry plan`](authoring.md#pipelines-that-depend-on-a-change) lists the pipelines that depend on a changed one.

### Params

Each key under `params` is the name of a param. It can contain ASCII letters, digits, underscores and hyphens. Airflow shows the params in its trigger form, in the order of the file. Tasks read them in templates, such as `{{ params.region }}`.

```yaml
pipeline:
  name: orders
  schedule: "@daily"
  start_date: "2026-01-01"
  params:
    region:
      type: string
      enum: [eu, us]
      default: eu
      description: Which orders to load.
    batch_size:
      type: integer
      minimum: 1
      maximum: 5000
      default: 500
```

| Field | Type | Required | Default | Example | Meaning |
| --- | --- | --- | --- | --- | --- |
| `type` | string | Yes | | `integer` | One of `string`, `integer`, `number`, `boolean`, `array` and `object` |
| `enum` | list of values | No | Every value is allowed | `[10, 20]` | The values to choose from. Only for `string`, `integer` and `number` |
| `minimum` | number | No | No limit | `1` | The lowest value. Only for `integer` and `number` |
| `maximum` | number | No | No limit | `100` | The highest value. Only for `integer` and `number` |
| `default` | value of the type, or null | No | A person has to give a value | `10` | The value of a scheduled run, and the first value in the form. Null makes the param optional |
| `description` | string | No | None | `Rows in each batch.` | A help text for the form |

A param without a `default` is only possible with `schedule: null`, because nobody can fill in the form of a scheduled run. The default has to satisfy the other fields. The types are strict, so an `integer` cannot be `5.0`.

## Tasks

Each key under `tasks` is a task ID. It can contain ASCII letters, digits, underscores and hyphens, up to 250 characters. Dots are not allowed, because they separate a [task group](#task-groups) from its tasks. An entry that has `tasks` of its own is a group.

| Field | Type | Required | Default | Example | Meaning |
| --- | --- | --- | --- | --- | --- |
| `uses` | string | Yes | | `shell.run@1` | The operation to run, written as `<operation>@<major version>` |
| `with` | mapping of parameter name to value | No | `{}` | `{command: python transform.py}` | Parameters for the operation. Each operation defines its own, and some are required |
| `needs` | list of task and group names | No | `[]` | `[extract]` | Tasks and [groups](#task-groups) that must finish first, and succeed unless `trigger_rule` says otherwise. Their order has no meaning |
| `bindings` | mapping of string to string | No | `{}` | `{source: customers_read}` | Logical resource aliases for container operations |
| `inlets` | list of [assets](#assets) | No | `[]` | `[orders]` | The assets that the task reads. Airflow shows them, and they do not delay the task |
| `outlets` | list of [assets](#assets) | No | `[]` | `[orders]` | The assets that the task updates when it succeeds. That starts the pipelines that are scheduled on them |
| `retries` | integer | No | Airflow's own default | `3` | How many times Airflow tries the task again after a failure. 0 or more |
| `retry_delay` | [duration](#durations) | No | Airflow's own default | `5m` | How long Airflow waits before it tries the task again |
| `retry_exponential_backoff` | number | No | Airflow's own default | `2` | What the delay is multiplied by after each retry. 0 or more. `0` and `1` keep it the same |
| `execution_timeout` | [duration](#durations) | No | Airflow's own default | `1h30m` | How long one try can run before Airflow fails it. Longer than zero |
| `trigger_rule` | string | No | Airflow's own default | `all_done` | Which results of the tasks in `needs` let this one start. See [Trigger rules](#trigger-rules) |
| `pool` | string | No | Airflow's own default | `warehouse` | The Airflow pool that limits how many tasks run at once. Up to 256 characters |
| `pool_slots` | integer | No | Airflow's own default | `2` | How many slots of the pool the task takes. 1 or more |
| `queue` | string | No | Airflow's own default | `large_workers` | The queue of the workers that run the task. Not every executor has queues. Up to 256 characters |
| `priority_weight` | integer | No | Airflow's own default | `10` | Tasks with a higher weight start first when slots are short. From -2147483648 to 2147483647 |
| `depends_on_past` | boolean | No | Airflow's own default | `true` | Whether the task waits for its own success in the previous DAG run |
| `max_active_tis_per_dag` | integer | No | Airflow's own default | `1` | How many runs of this task can be active at once, across all DAG runs. 1 or more |
| `doc_md` | string | No | None | `Loads the orders.` | Notes on the task in Markdown, which Airflow shows |

The order of tasks in the file has no meaning, and a task can name one that appears later. `needs` only sets the order. It does not pass data between tasks.

### Task settings

The fields from `retries` to `doc_md` work with every operation. Airflow gets them under the same names.

```yaml
tasks:
  load:
    uses: shell.run@1
    with: {command: python load.py}
    retries: 3
    retry_delay: 5m
    retry_exponential_backoff: 2
    execution_timeout: 1h30m
    pool: warehouse
```

A setting that is not in the task or in any [defaults](#defaults) that apply to it keeps the default of the operator or of the Airflow installation, which can differ between environments. Offline checks cannot tell whether a pool or a queue exists.

### Defaults

A `defaults` block holds [task settings](#task-settings), the fields from `retries` to `doc_md`. It can be in the [project file](#project-file), for every task of the project, in a pipeline file, for every task of that pipeline, and in a [task group](#task-groups), for every task in that group.

```yaml
# dagfoundry.yaml
version: 1
defaults:
  retries: 2
  retry_delay: 5m
  pool: warehouse
```

```yaml
# pipelines/orders.yaml
version: 1
pipeline: {name: orders, schedule: "@daily", start_date: "2026-01-01"}
defaults:
  retries: 3
tasks:
  extract:
    uses: shell.run@1
    with: {command: python extract.py}
  load:
    uses: shell.run@1
    with: {command: python load.py}
    needs: [extract]
    retries: 5
    pool: null
```

| Task | `retries` | `retry_delay` | `pool` |
| --- | --- | --- | --- |
| `extract` | 3, from the pipeline | 5 minutes, from the project | `warehouse`, from the project |
| `load` | 5, from the task | 5 minutes, from the project | Airflow's own default |

- **Precedence:** a task wins over the groups around it, the closest group first. A group wins over the pipeline, and a pipeline wins over the project. Each setting is decided on its own.
- **Removal:** null removes an inherited value and leaves the choice to Airflow. A task and the `defaults` of a group or a pipeline can use it. In the project file null is an error, because there is nothing to remove.
- **Replacement:** a value replaces the inherited one as a whole, and nothing is merged. The same will hold for lists. No task setting is a list today, and `needs` cannot have a default.

Only the closest project file counts, so the defaults of two project files are never combined. `plan` compares the resolved tasks. A change of a default is therefore a change of each task that inherits it, and of no other task.

### Task groups

A group holds tasks that belong together. Airflow shows it as one box that can be opened. An entry under `tasks` is a group if it has `tasks` itself, and a group can contain other groups.

```yaml
tasks:
  start:
    uses: empty.run@1

  load:
    needs: [start]
    defaults:
      retries: 3
    tasks:
      orders:
        uses: shell.run@1
        with: {command: ./load.sh orders}
      items:
        uses: shell.run@1
        with: {command: ./load.sh items}
        needs: [orders]
      checks:
        needs: [items]
        tasks:
          count: {uses: empty.run@1}
          total: {uses: empty.run@1}

  publish:
    uses: empty.run@1
    needs: [load]
```

| Field | Type | Required | Default | Example | Meaning |
| --- | --- | --- | --- | --- | --- |
| `tasks` | mapping of name to task or group | Yes | | | The content of the group. At least one entry |
| `needs` | list of task and group names | No | `[]` | `[start]` | Tasks and groups that come before the group |
| `defaults` | mapping of [task settings](#task-settings) | No | `{}` | `{retries: 3}` | Settings for every task in the group that does not set them itself. See [Defaults](#defaults) |

**IDs.** The ID of a task starts with the names of its groups, as in Airflow. The tasks above are `start`, `load.orders`, `load.items`, `load.checks.count`, `load.checks.total` and `publish`. Reports, the plan and Airflow all use these IDs. The whole ID can have up to 250 characters, and the name of a group up to 200. Moving a task to another group gives it another ID, so Airflow no longer connects it to its earlier runs. `plan` reports that as a [renamed task](authoring.md#refuse-risky-changes).

**Names in `needs`.** DagFoundry looks for a name among the neighbours first, then in the group around them, and so on to the top of the file. `items` can therefore write `orders`, and `publish` has to write `load.orders` to name the same task. If two tasks have the name, the closest one is meant, so a task cannot name one at the top of the file when a closer one has the same name. Rename one of them then. The same holds for `from` in a [reference to an output](#pass-an-output-to-another-task), which has to name a task.

**Dependencies of a group.** A group that needs something makes its first tasks wait, which are those that need no other task in the group. A task that needs a group waits for its last tasks, which no other task in the group needs. Above, `load.orders` waits for `start`, and `publish` waits for `load.checks.count` and `load.checks.total`. The plan shows these dependencies between tasks.

**Cycles.** A task cannot need a group that it is in. It also cannot come between two tasks of a group, because the group would then have to run both before and after it. Airflow 3.4 warns about such a DAG, and Airflow 3.5 will refuse it.

### Durations

A duration has whole numbers in one of the two forms that [Airflow's own YAML format](https://airflow.apache.org/docs/apache-airflow/3.4.1/authoring-and-scheduling/yaml-dags.html) accepts.

- The short form has weeks, days, hours, minutes and seconds, in that order: `5m`, `1h30m`, `2d`.
- The ISO 8601 form is the same without years and months: `PT5M`, `PT1H30M`, `P2D`.

The longest is 36500 days. A number without a unit is an error. `60m`, `1h` and `PT1H` mean the same, so `plan` reports no change between them.

### Trigger rules

`trigger_rule` is one of `all_success`, `all_failed`, `all_done`, `all_done_min_one_success`, `all_done_setup_success`, `all_skipped`, `one_success`, `one_failed`, `one_done`, `none_failed`, `none_failed_min_one_success`, `none_skipped` and `always`. The [Airflow documentation](https://airflow.apache.org/docs/apache-airflow/3.4.1/core-concepts/dags.html#trigger-rules) explains them.

### Pass an output to another task

A task can take the output of an earlier task. This also makes the task wait for that one, so it needs no `needs` entry.

Under `arguments` of `python.call@1`, `python.branch@1`, `python.short_circuit@1` and `airflow.operator@1`, and under `conf` of `dag.trigger@1`, any value can be an output. It can also be inside a list or a mapping. The same holds for `data` and `query` of the [HTTP operations](operations.md#send-an-http-request), and for each text in their `headers`, and in `command` and `args` of `kubernetes.pod@1`. The `path` of `file.wait@1`, `until` of `time.wait@1`, and `endpoint` and `body` can be an output themselves.

```yaml
tasks:
  extract:
    uses: python.call@1
    with: {callable: extract_orders}

  load:
    uses: python.call@1
    with:
      callable: load_orders
      arguments:
        result: {from: extract}
        rows: {from: extract, output: rows}
```

- `{from: extract}` is everything that the task returns.
- `{from: extract, output: rows}` is one named output. A Python callable must then return a mapping, and `rows` is a key of it. For another operator it is the key of an XCom that the operator writes.
- `python.call@1`, `python.short_circuit@1`, `http.request@1`, `airflow.operator@1` and container operations have outputs. That of `http.request@1` is one text, without named outputs. The other built-in operations have none.
- A mapping with only `from`, or only `from` and `output`, is always a reference. With any other key, such as `{from: a, to: b}`, it is ordinary data.
- A text such as `extract.output` is only a text.
- The value keeps its type. An operator that takes only text, such as `env` of the `BashOperator`, needs a task that returns text.

Offline checks find an unknown task. They cannot know the keys that a callable returns. Airflow does not report a wrong name there either, and the task receives null. Airflow keeps outputs as XComs, which suit small values. Pass the name of a table or a file for large data.

The inputs of a container operation take only outputs, and always by name.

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

The operations and their inputs come from the files listed under [`catalogs`](#project-file). A reference anywhere else, such as in the `command` of `shell.run@1`, is an error.

A task cannot need itself, and tasks cannot need each other in a loop.

## Project file

A project can have one more file, named `dagfoundry.yaml`. It holds what the pipelines share. That is the [defaults](#defaults) for task settings, the Python callables that a [`python.call@1`](operations.md) task can name, the operator classes that an [`airflow.operator@1`](operations.md#use-any-airflow-operator) task can use, the catalogs and runtime settings for container operations, and the names of [values to hide](authoring.md#hidden-values) in reports.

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
| `defaults` | mapping | No | `{}` | `{retries: 2, retry_delay: 5m}` | Settings for every task of the project that neither the task nor its pipeline sets. See [Defaults](#defaults) |
| `sensitive_names` | list of strings | No | `[]` | `[customer_ref, "*_db"]` | More names whose values no report shows. See [Hidden values](authoring.md#hidden-values) |

DagFoundry uses the closest `dagfoundry.yaml` in the folder of the pipeline file or in a folder above it. The folder you run the command from makes no difference. A project without defaults, callables, container operations, a limit on operator classes or names of its own to hide needs no such file.

## Rules for every field

- An unknown field is an error. The message suggests the closest valid name.
- A repeated key in the same mapping is an error, even when both values are equal.
- Values are not converted. `catchup: "false"` is an error because the value is a string, and `version: "1"` is an error for the same reason.
- `start_date` can be written with or without quotes. Both forms mean the same day.
- Null has a meaning in three places: `schedule`, the `default` of a param, and a task setting that [removes an inherited value](#defaults). Leave out any other optional field to get its default. YAML reads a field with nothing after the colon as null, so `retries:` is the same as `retries: null`.

## Not in this version

These appear in the design documents and examples. Version 1 files reject them until the milestone that adds them.

| Feature | Milestone |
| --- | --- |
| Templates, `extends`, `parameters`, profiles and several pipelines in one file | [v0.3](plan.md#v03--reuse-definitions-across-teams) |
| Callbacks and mapped tasks | [v0.5](plan.md#v05--broaden-airflow-coverage-in-increments) |
