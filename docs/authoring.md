# Authoring and reviewing a DagFoundry pipeline

[Project index](../README.md) · [Plan](plan.md) · [Architecture](architecture.md) · [Comparison](comparison.md)

Sections marked **Planned** describe later versions. Everything else works in v0.1. The scripts and connections that the examples name are illustrative.

## From a file to a review

The [customer pipeline](../examples/customer.yaml) describes a daily SQL operation followed by a shell command. The [operation catalog](operations.md) maps `sql.execute@1` to Airflow's SQL operator and `shell.run@1` to its Bash operator. The [schema](schema.md) lists every field.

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

The trigger is 02:00 UTC. An explicit start date avoids a moving boundary. The `needs` list orders the tasks. If the second task consumes a result from the first, the operation contract must make that transfer explicit.

### Pass data and reuse templates

**Planned** for v0.3. Passing data between tasks [already works](schema.md#pass-an-output-to-another-task).

See [database ingestion](../examples/templates/database_ingestion.yaml) and its [customer and order instances](../examples/ingestion.yaml). Each instance supplies a source and target table. The template declares the steps once.

```text
customer_ingestion   customers → extract → validate → load → dim_customers
order_ingestion      orders    → extract → validate → load → fact_orders
```

The table names are parameters, not additional tasks. Only the three middle steps become Airflow tasks. In this example, `database.extract@1` and `quality.validate@1` must both declare a named `records` output. The binding `{from: extract, output: records}` transfers a reference and adds a dependency.

[Defaults for task settings](schema.md#defaults) already work in the project file and in a pipeline file. With templates, the proposed precedence from lowest to highest is project defaults, template defaults, pipeline values and the selected environment profile. Resolve required template arguments before applying overrides. Merge task mappings by ID and replace lists unless a field explicitly defines a different rule. An explicit empty list clears that list. A change in operation must not inherit incompatible fields from the previous operation. Recheck the final result against policy after all overrides.

### Validate before importing Airflow

```console
$ dagfoundry validate pipelines/
DF101  pipelines/customer.yaml:21  tasks.transform.needs[0]
       Unknown task "extractt". Did you mean "extract"?
DF203  pipelines/orders.yaml:48  tasks.load.needs
       Dependency cycle: extract → transform → load → extract
       pipelines/orders.yaml:12  extract needs load
       pipelines/orders.yaml:30  transform needs extract
DF304  pipelines/payment.yaml:21  tasks.pay.with.retry_count
       Unknown parameter "retry_count". Use task-level "retries".
3 errors in 3 files. Airflow provider checks have not run.
```

Each [diagnostic](diagnostics.md) has a code, a place in a file, the path of the field and, where possible, a correction. Add `--format json` for tools. The command exits with 1 if there is an error, so it can stop a CI job.

Validation never imports Airflow. The last line says so, because only Airflow can tell whether a connection, a script or a provider works.

### Complete and check files in an editor

An editor that reads JSON Schema can complete field names, offer the parameters of the operation in `uses`, explain a field and underline a mistake while you type. In VS Code this needs the [YAML extension](https://marketplace.visualstudio.com/items?itemName=redhat.vscode-yaml) by Red Hat. Write the schemas of your project first:

```console
$ dagfoundry schema pipelines/ --output .vscode/dagfoundry
Wrote .vscode/dagfoundry/pipeline.schema.json
Wrote .vscode/dagfoundry/project.schema.json
```

Then name them in `.vscode/settings.json`:

```json
{
  "yaml.schemas": {
    "./.vscode/dagfoundry/pipeline.schema.json": ["pipelines/**/*.yaml", "!**/dagfoundry.yaml"],
    "./.vscode/dagfoundry/project.schema.json": "**/dagfoundry.yaml"
  }
}
```

The schema of a pipeline file has the operations of the [catalogs](schema.md#project-file) in your project file, the names of its callables and the operator classes that it lists. Run the command again after you change one of them, or upgrade DagFoundry.

Without the command, a comment in the first line of a pipeline file selects the schema that comes with DagFoundry. It completes the built-in operations only, and does not mark a name that a project could define.

```yaml
# yaml-language-server: $schema=https://raw.githubusercontent.com/dagfoundry/dagfoundry/main/src/dagfoundry/schemas/pipeline.schema.json
```

**An editor finds fewer mistakes than `validate`.** It does not see an unknown task in `needs`, a cycle, a repeated DAG ID, a number out of range in a cron expression or a time zone that does not exist. It never marks something that `validate` accepts. Keep running `validate` in CI.

### Load the DAGs in Airflow

Install DagFoundry where Airflow runs, and put this file in the DAG folder. It exposes the DAGs at module scope.

```python
# Airflow only reads files that contain the word "airflow", so keep this comment.
from dagfoundry import DAGFactory

factory = DAGFactory("pipelines/")
globals().update(factory.build_all())
```

A relative path starts at the folder of this file. If any pipeline file has an error, no DAG is built and Airflow shows the errors as an import error of this file. Run `dagfoundry validate` in CI to find them before deployment.

When Airflow loads this file to run a task, `build_all()` returns only the DAG of that task. DagFoundry skips the pipeline files that do not contain its DAG ID, and an error in another file does not stop the task. So do not look up a particular DAG in the result, as in `factory.build_all()["orders_pipeline"]`: it is missing while a task of another DAG runs.

To load one pipeline, give the path of its file: `DAGFactory("pipelines/orders.yaml")`. DagFoundry then reads only that file and the project file that applies to it, with its catalogs. An error in another pipeline file does not affect this DAG. With one Python file per pipeline, a DAG ID used in two pipeline files is not detected in Airflow, so still run `dagfoundry validate` on the whole folder.

### Load the DAGs without a Python file

Airflow 3.4 and later can read pipeline files itself, through its [Dag importer interface](https://airflow.apache.org/docs/apache-airflow/3.4.1/administration-and-deployment/dag-importers.html). Airflow calls this interface experimental and can change it in a minor release. DagFoundry tests it with Airflow 3.4.1. For any other version, the Python file above is the safe choice.

Install DagFoundry where Airflow runs, and add this to `airflow.cfg`. The DAG processor, the workers and every place that runs `airflow dags` commands need the same setting.

```ini
[dag_processor]
dag_importer_configs = ["dagfoundry.airflow.importer.PipelineImporter"]
```

Then put the pipeline files in the DAG folder, with `dagfoundry.yaml` and the SQL files they use.

- Each file is loaded on its own. A file with an error is an import error that lists every problem in it, with its DF code, and the other files still load. An error in `dagfoundry.yaml` is shown for each pipeline of the project.
- The Code tab in Airflow shows the YAML file, including the [values that reports hide](#hidden-values).
- A DAG ID that two files use is not reported, because Airflow reads one file at a time. Run `dagfoundry validate` on the folder in CI.
- The importer reads `.yaml` and `.yml` files, except project files, names that start with a dot, and what `.airflowignore` names. It skips a file with neither a `pipeline` nor a `tasks` key, such as a Compose file. That check is part of Airflow's `dag_discovery_safe_mode`, which is on by default.
- A file in [Airflow's own YAML format](comparison.md#airflows-own-yaml-format), which names its `$schema`, goes on to Airflow's importer. Both kinds can be in one folder, so do not configure `YamlDagImporter` for these extensions as well.
- Do not load the same pipeline file through `DAGFactory` too. Its DAG would then come from two files.

To use it for one DAG bundle only, put the same list under `importers` in the entry of that bundle in `dag_bundle_config_list`.

### Test a pipeline without Airflow

```python
from dagfoundry.testing import PipelineTest

def test_customer_schedule():
    pipeline = PipelineTest.load("examples/customer.yaml")
    pipeline.assert_task_exists("extract")
    pipeline.assert_task_exists("transform")
    pipeline.assert_dependency("extract", "transform")
    pipeline.assert_no_cycles()
    pipeline.assert_schedule("0 2 * * *")
```

`load` fails with every diagnostic if the file has an error. `assert_dependency` checks a direct dependency. A task in a [group](schema.md#task-groups) has the ID that Airflow shows, such as `load.orders`.

### Review the resolved configuration

`plan` compares two versions of the pipelines. `--base-ref` takes a Git branch, tag or commit, and reads the same paths from it.

```console
$ dagfoundry plan --base-ref main pipelines
~ DAG customer_pipeline (modified)
    ~ task transform
        parameters: {"command": "python transform.py"} -> {"command": "python transform_v2.py"}
          main:pipelines/customer.yaml:23 -> pipelines/customer.yaml:23
Plan: 0 added, 1 modified, 0 removed, 0 unchanged (1 changed task(s), 0 downstream to review).
```

Under each change are the places that introduced it, in the base and in the proposed version. For an inherited value that is the line in the `defaults` block, which can be in `dagfoundry.yaml`. `(not set)` means that no file of that version writes the field. An added or removed DAG or task has its place behind its name. The tasks of a [task group](schema.md#task-groups) are listed together under the group. A saved plan has no places.

The base version of every file in the repository goes to a temporary folder, which is deleted afterwards. The report names these files as Git does, such as `main:pipelines/customer.yaml`. Your working tree and the Git index are not changed.

- Git must have the commit. Many CI systems fetch only the newest one, so fetch the base first, for example with `git fetch --depth 1 origin main` and `--base-ref FETCH_HEAD`.
- The comparison is with the revision as it is. If `main` has moved on since you created your branch, its new changes appear in reverse. To leave them out, give the commit that `git merge-base origin/main HEAD` prints.
- Each path must exist in the base too. If you renamed or added the folder, use `--base`.

`--base` takes files, folders or a saved plan instead, for a base that is not in Git or is at another path.

Add `--format markdown` for a pull request comment or `--format json` for tools. A base that is missing or has errors stops the command with exit code 1.

`plan` also compares what a DAG takes from outside its pipeline file.

| Outside the pipeline file | Reported as |
| --- | --- |
| The content of a `.sql` file that `query` names | `query_file` on the task, with a short hash of each version |
| The import path of a callable in `dagfoundry.yaml` | `callable_path` on the task |
| The import path of an operator class that the task names by its name in `dagfoundry.yaml` | `class_path` on the task |
| The outputs that a catalog declares for a container operation | `expected_outputs` on the task |
| The `container_runtime` settings in `dagfoundry.yaml` | `container_image` and `container_runtime.<setting>` on the pipeline, and one `container_runtime` change on each container task |

Settings given to `DAGFactory(container_runtime=...)` in Python are not compared, because `plan` reads only the files.

#### Pipelines that depend on a change

A pipeline can depend on another one through an [asset](schema.md#assets), `dag.trigger@1` or `dag.wait@1`. `plan` lists the unchanged pipelines that depend on a changed one, also through others. Here `orders` gives its asset another name, and `report` still uses the old one.

```console
$ dagfoundry plan --base-ref main pipelines
~ DAG orders (modified)
    ~ task load
        outlets: ["orders"] -> ["orders_v2"]
          main:pipelines/orders.yaml:10 -> pipelines/orders.yaml:10
Downstream pipelines to review:
  * report (upstream changed: orders)
      runs after asset orders of orders  [link lost]
Plan: 0 added, 1 modified, 0 removed, 1 unchanged (1 changed task(s), 0 downstream to review).
The proposed files have 1 warning. Run dagfoundry validate --from dagfoundry to see them.
```

`[link lost]` means that the base version has the link and the proposed version does not. Any change of a pipeline counts, also one in a task that has nothing to do with the link. The links in dag-factory files are not read.

#### Hidden values

A report is often pasted into a pull request or a chat, so `plan` does not show a value that can be a secret. It says `(hidden)`, and `(hidden, changed)` if the value differs. The place of the change is still there. This holds for the text, Markdown and JSON formats, and the error messages of `validate` leave the same values out.

```text
parameters: {"token": "(hidden)", "url": "https://example.com"} -> {"token": "(hidden, changed)", "url": "https://example.com"}
```

These values are hidden, in either version of the files.

- **By name:** the names that Airflow 3.4.1 hides in its own UI, such as `password`, `secret`, `token`, `api_key` and `dsn`. A longer name counts too, such as `DB_PASSWORD` or `X-Api-Key`, and so does `max_tokens`. The names count at any depth under `with`, for the default and the limits of a param, and in `container_runtime`. In a list such as `env_vars: [{name: DB_PASSWORD, value: ...}]` the value is hidden.
- **By a name of your own:** list it under `sensitive_names` in `dagfoundry.yaml`. A name must match as a whole, and `*` stands for any text. Upper and lower case are the same, and so are `-` and `_`.
- **By the catalog:** a container operation marks an argument with `writeOnly: true` or `format: password` in its JSON Schema. Pydantic writes both for a field of type `SecretStr`.
- **Environment variables** under `container_runtime.environment_vars`, whatever their names are.

```yaml
# dagfoundry.yaml
version: 1
sensitive_names: [customer_ref, "*_db"]
```

A secret inside another text is not found, such as a password in a shell command or in a URL. Keep secrets in Airflow connections and variables, and not in pipeline files.

Two kinds of files hold every value, because they are not reports. An [exported Python file](#export-python-files) needs them to run, and a saved plan needs them for the next comparison. `plan` takes the names for a saved plan from the closest `dagfoundry.yaml`, as it does for a pipeline file.

#### Refuse risky changes

Every change has a class. `--fail-on` names a class that makes the command exit with 1, so that a CI job can require a look at it. Repeat the option for more classes. The report is written in any case.

```console
$ dagfoundry plan --base-ref main pipelines --fail-on removed-dag --fail-on fewer-retries
~ DAG customer_pipeline (modified)
    ~ task transform
        retries: 3 -> 1  [fewer-retries]
          main:pipelines/customer.yaml:25 -> pipelines/customer.yaml:25
Plan: 0 added, 1 modified, 0 removed, 0 unchanged (1 changed task(s), 0 downstream to review).
Risks: fewer-retries (1).
Changes that --fail-on refuses: fewer-retries (1).
```

The text and Markdown reports mark the risks. The JSON report has the class of every change, and counts them under `summary.classes`. The names do not change between versions.

| Class | The change | Marked as a risk |
| --- | --- | --- |
| `removed-dag` | A DAG is gone | Yes |
| `renamed-dag` | A DAG has another ID and is otherwise the same. Airflow starts a new history for it | Yes |
| `renamed-task` | The same for a task | Yes |
| `changed-schedule` | Another `schedule` or `timezone` | Yes |
| `catchup-enabled` | `catchup` is now true, so Airflow creates the missed runs | Yes |
| `earlier-start-date` | An earlier `start_date` | Yes |
| `changed-operator` | A task has another operation or operator class | Yes |
| `fewer-retries` | Fewer `retries`. No value counts as 0, which is Airflow's default | Yes |
| `removed-timeout` | `execution_timeout` or `dagrun_timeout` is gone | Yes |
| `removed-task` | A task is gone | No |
| `added-dag` | A new DAG | No |
| `added-task` | A new task | No |
| `other` | Everything else | No |

A renamed DAG or task is found only if nothing else in it changed and no other one is equal to it. Otherwise it is one that was removed and one that was added. To refuse every DAG ID that disappears, name both `removed-dag` and `renamed-dag`.

To compare two versions of a dag-factory repository, see [Check dag-factory files](dag-factory.md#review-a-change).

### Export Python files

```console
$ dagfoundry export pipelines --output dist
Exported 1 pipeline to dist (manifest: dist/manifest.json).
```

This writes one DAG file per pipeline and a manifest with checksums, container images and runtime dependencies. Add `--require-digest` to fail unless every container image is pinned to a digest.

An exported file gives the same DAG as `DAGFactory` builds from the same pipeline file. To load it, Airflow needs the packages that the manifest lists under `runtime_dependencies`, and those that provide the classes under `operator_classes`. DagFoundry cannot tell offline which package provides a class. The file still needs these parts of your project.

| What a task uses | Where the exported file gets it |
| --- | --- |
| A shell command | The command runs in the folder of the pipeline file. The exported file finds that folder by the path from its own folder, such as `../pipelines`. Deploy the two folders at the same places relative to each other. The manifest gives the path as `pipeline_folder` |
| A `.sql` file | The exported file holds a copy of the query. Export again after you change the `.sql` file |
| A callable | The exported file imports it, so Airflow must be able to import its module |
| An operator class | The exported file imports it, so Airflow must be able to import its module |

If the folder of the pipeline file is missing where Airflow runs, the DAG still loads, and each shell task fails with an error that names the folder.

Like `DAGFactory`, an exported file refuses an argument that a callable does not accept, and Airflow shows the same message as an import error of the file. Without this check, Airflow leaves the argument out and runs the task.

Each file names the hash of the plan of its own pipeline, and the manifest gives the same hash as `plan_sha256` of the pipeline. A change in one pipeline therefore changes its own file and the manifest only. The files do not depend on the machine or on the folder you run the command from.

## Commands

| Command | What it does |
| --- | --- |
| `dagfoundry init customer-platform` | Create a starter project with a pipeline and matching test |
| `dagfoundry validate pipelines/` | Report syntax, schema and dependency errors together |
| `dagfoundry validate --from dag-factory dags/` | Check the files of a [dag-factory repository](dag-factory.md) as they are |
| `dagfoundry schema pipelines/ --output .vscode/dagfoundry` | Write [JSON Schemas for an editor](#complete-and-check-files-in-an-editor) |
| `dagfoundry plan --base-ref main pipelines/` | Show changed DAGs and tasks, and the downstream tasks and pipelines to review |
| `dagfoundry plan --from dag-factory --base-ref main dags/` | The same for a [dag-factory repository](dag-factory.md#review-a-change) |
| `dagfoundry plan --base-ref main pipelines/ --fail-on removed-dag` | The same, and exit with 1 if a DAG was removed |
| `dagfoundry export pipelines/ --output dist/` | Write Python DAG files and a manifest |

These are planned.

| Command | Expected result |
| --- | --- |
| `dagfoundry explain customer_pipeline` | Show effective settings and which layer set each field |
| `dagfoundry graph customer_pipeline` | Render the task graph in Mermaid |
| `dagfoundry test` | Run offline checks and project assertions |
| `dagfoundry policy check` | Apply the selected team's rules |
| `dagfoundry compile pipelines/ --output dist/` | Write the target deployment bundle |
| `dagfoundry docs build` | Generate a searchable catalog of DAGs, owners and dependencies |
| `dagfoundry migrate --from dag-factory` | Report conversion coverage and produce reviewable candidate files separately from the originals |

## Policies and deployment

**Planned** for later versions.

The [policy example](../examples/policies.yaml) illustrates one production team's rules. If applied to the customer example, it should flag the unapproved shell operation and missing timeout settings. These examples intentionally demonstrate review decisions. Require approval outside the YAML file for protected changes.

A compiled deployment of three pipelines might produce the following files.

```text
dist/
├── manifest.json
├── customer_pipeline.py
├── orders_pipeline.py
├── payments_pipeline.py
└── metadata/
    ├── checksums.json
    └── dependencies.json
```

The manifest should record resolved versions and runtime requirements. Export native Python without DagFoundry runtime dependencies only where the selected adapters support it. Import every generated file in the target environment, check the resulting DAGs against the plan and publish the verified bundle together.
