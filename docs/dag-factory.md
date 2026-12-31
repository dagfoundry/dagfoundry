# Check dag-factory files

[Project index](../README.md) · [Plan](plan.md) · [Comparison](comparison.md) · [Diagnostics](diagnostics.md)

`dagfoundry validate` and `dagfoundry plan` can read the files of an existing [dag-factory](https://github.com/astronomer/dag-factory) repository. Nothing has to be converted, and nothing has to be installed in Airflow.

```console
$ dagfoundry validate --from dag-factory dags/
DF101  dags/sales.yml:16  default.tasks[1].dependencies[0]
       Unknown task "extrct". Did you mean "extract"?
DF401  dags/sales.yml:31  sales.tasks[0].expand
       Warning: Dynamic task mapping is not supported yet. The mapped values are not checked.
1 error and 1 warning in 1 file. Airflow provider checks have not run.
```

The reader never changes a file and never imports anything that a file names. It keeps these as they are written:

- import paths, such as that of an operator
- environment variables, such as `$HOME`
- objects with `__type__`, and lists with `__and__`, `__or__` or `__join__`
- dates in words, such as `2 days`

## What it finds

| Problem | Code |
| --- | --- |
| A dependency on a task or task group that does not exist | DF101 |
| Tasks that depend on each other in a loop | DF203 |
| A repeated key, or two tasks in a list with the same `task_id` | DF004 |
| Two DAGs with the same ID, also in different files | DF102 |
| A task without an `operator`, or an operator that is not an import path | DF007, DF008 |
| A field of a DAG that dag-factory ignores, such as `dagrun_timeot` | DF006, a warning |
| A value of a type that dag-factory cannot use | DF008 |

dag-factory itself accepts a repeated key and uses the last value. The reader reports an error, because the first value is lost without a word. It then goes on with the last value.

A mistake in the `default` block or in a defaults file is reported once, at the place where it is written, and not once for each DAG that inherits it.

## Review a change

One line in a shared default can change many DAGs. `plan` compares two versions of the repository after the defaults are applied, and shows every DAG that changes. `--base-ref` takes a Git branch, tag or commit, and reads the same paths from it. [Review the resolved configuration](authoring.md#review-the-resolved-configuration) has the details.

```console
$ dagfoundry plan --from dag-factory --base-ref main dags
~ DAG data_science (modified)
    ~ task transform
        bash_command: "echo transform" -> "echo transform --v2"
          main:dags/etl.yml:14 -> dags/etl.yml:14
    downstream tasks to review:
      * load (upstream changed: transform)
~ DAG machine_learning (modified)
    ~ task transform
        bash_command: "echo transform" -> "echo transform --v2"
          main:dags/etl.yml:14 -> dags/etl.yml:14
    downstream tasks to review:
      * load (upstream changed: transform)
Plan: 0 added, 2 modified, 0 removed, 0 unchanged (2 changed task(s), 2 downstream to review).
```

- Under each change are the places that introduced it in both versions, also when that is the `default` block or a `defaults.yml` file.
- Layout, comments, quotes around a start date and the order of tasks, tags and dependencies are not changes.
- Downstream tasks are found through `dependencies`, through task groups, and through outputs such as `+extract` or `extract.output`.
- A change in `default_args` or in a task group is shown once for the DAG, and not on each task. Which arguments a task takes from `default_args` depends on its operator.
- Import paths, environment variables and `__type__` objects are compared as they are written. The content of the files that they name, such as Python and SQL files, is not compared.
- Every change has a [class](authoring.md#refuse-risky-changes), and `--fail-on` works here too. A task that moves to another task group is a `renamed-task`, because its ID in Airflow starts with the names of its groups. The retries and the timeout of a task are compared after `default_args`. A start date such as `2 days` is never an `earlier-start-date`.
- An error in either version stops the command with exit code 1. Warnings do not.

Add `--format markdown` for a pull request comment or `--format json` for tools. The report hides [values with a sensitive name](authoring.md#hidden-values), such as `password` or `token`. To hide more names, put a `dagfoundry.yaml` with `sensitive_names` in the folder of the files or above it. A secret inside another text, such as a `bash_command`, is not found, so check the report before you post it.

## Defaults

The reader applies `defaults.yml` files, the `default` block and the changes of each DAG in the way dag-factory does. The values of a DAG win, then the DAG-level fields of the defaults files, then the `default` block. For `default_args` the `default` block wins over the defaults files.

dag-factory looks for `defaults.yml` or `defaults.yaml` in the folder of a file and in the folders above it, up to its `defaults_config_path`. The reader stops at the folder you give to `validate`. If your `defaults_config_path` is another folder, name it.

```console
$ dagfoundry validate --from dag-factory dags/sales --defaults-folder dags
```

With `plan --base-ref`, `--defaults-folder` counts for both versions. With `plan --base`, name the folder of each version: `--defaults-folder` for the proposed one and `--base-defaults-folder` for the base.

If you give only a file, the reader looks for defaults next to it.

## The version of the rules

The merge rules are those of dag-factory at commit [`2e2ca5e`](https://github.com/astronomer/dag-factory/tree/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232). That commit still calls itself 1.1.0, but it is newer than the release 1.1.0. After the release, [PR #902](https://github.com/astronomer/dag-factory/pull/902) changed how the tasks and task groups of a DAG merge with the default ones.

| In the DAG and in `default` | Release 1.1.0 | Commit `2e2ca5e`, and this reader |
| --- | --- | --- |
| Both have `tasks` as a mapping | Merged by ID | Merged by ID |
| One or both have `tasks` as a list | The tasks of the DAG replace the default ones | Merged by ID |
| The DAG has `tasks: {}`, and the default is a mapping | The default tasks are inherited | No tasks |
| A task has another `operator` than the default task | The two are merged | The task of the DAG replaces the default one |

Where the release could give another DAG, the reader adds the warning DF402. There is at most one for each file.

## How the reader is compared with dag-factory

A plan is only useful if the reader resolves a file as dag-factory does. With each change to DagFoundry, a test builds 24 files with dag-factory at commit `2e2ca5e` in Airflow 3.4.1: its own Airflow 3 examples, and files for the merge rules that the examples do not reach. It compares the real DAGs with what the reader resolved.

- DAG IDs and task IDs
- What runs before each task, also through task groups and outputs
- Operator classes and their arguments, with those from `default_args`
- Schedules and every other DAG-level field

No difference is left. A weekly job repeats the comparison with the newest release of dag-factory. It skips the files with a DF402 warning while the release still has the older rules, and a file with a DAG that Airflow refuses, because release 1.1.0 then builds no DAG of that file.

The reader leaves these values as they are written, because working them out needs the environment, your code or Airflow. The test does that step itself before it compares.

| Value | In the reader |
| --- | --- |
| Environment variables | `$NAME` or `${NAME}` |
| Operators, decorators, callables, callbacks and macros | The import path |
| A callable from a file | The `_name` and `_file` fields |
| `__type__` objects and `__join__` | The mapping |
| `start_date` and `end_date` | The date or a text such as `2 days`, without the time zone |
| The output of another task | A text such as `+extract` or `extract.output` |
| The ID of a task in a group | The short ID, without the names of the groups |

## What the reader does not check

The reader lists each of these with file and line as a DF401 warning, and checks the rest of the file.

| Construct | What is missing |
| --- | --- |
| `task_groups` | References to groups are checked, but cycles through a group are not found |
| `decorator` | References such as `+task` in the arguments |
| `expand` and `partial` | The mapped values |
| `schedule` as a mapping | The assets and timetables in it |
| `inlets` and `outlets` with a `file` | The assets in that file |
| `variables_as_arguments` | The values, which are in Airflow |
| `doc_md_file_path` and `doc_md_python_callable_name` | The notes |
| A tag such as `!!python/name:` | The value |
| A key that is not a string, such as `1:` | It is treated as a string. As the ID of a DAG or task it is an error |
| An ID with an environment variable | Whether a reference to it is right |
| `.airflowignore` | The files it names are checked as well |

The arguments of an operator are not checked at all, because that needs the operator. Neither are the values of DAG-level fields, such as whether `max_active_runs` is a number.

Only `validate` and `plan` read dag-factory files today. `export` needs DagFoundry files.
