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

One line in a shared default can change many DAGs. `plan` compares two versions of the repository after the defaults are applied, and shows every DAG that changes. `--base` takes files or folders, so check out the old version in another folder first.

```console
$ git worktree add ../base main
$ dagfoundry plan --from dag-factory --base ../base/dags dags
~ DAG data_science (modified)
    ~ task transform
        bash_command: "echo transform" -> "echo transform --v2"
          ../base/dags/etl.yml:14 -> dags/etl.yml:14
    downstream tasks to review:
      * load (upstream changed: transform)
~ DAG machine_learning (modified)
    ~ task transform
        bash_command: "echo transform" -> "echo transform --v2"
          ../base/dags/etl.yml:14 -> dags/etl.yml:14
    downstream tasks to review:
      * load (upstream changed: transform)
Plan: 0 added, 2 modified, 0 removed, 0 unchanged (2 changed task(s), 2 downstream to review).
```

- Under each change are the places that introduced it in both versions, also when that is the `default` block or a `defaults.yml` file.
- Layout, comments, quotes around a start date and the order of tasks, tags and dependencies are not changes.
- Downstream tasks are found through `dependencies`, through task groups, and through outputs such as `+extract` or `extract.output`.
- A change in `default_args` or in a task group is shown once for the DAG, and not on each task. Which arguments a task takes from `default_args` depends on its operator.
- Import paths, environment variables and `__type__` objects are compared as they are written. The content of the files that they name, such as Python and SQL files, is not compared.
- An error in either version stops the command with exit code 1. Warnings do not.

Add `--format markdown` for a pull request comment or `--format json` for tools. The report shows values from your files, so check it before you post it if a file can hold a password.

## Defaults

The reader applies `defaults.yml` files, the `default` block and the changes of each DAG in the way dag-factory does. The values of a DAG win, then the DAG-level fields of the defaults files, then the `default` block. For `default_args` the `default` block wins over the defaults files.

dag-factory looks for `defaults.yml` or `defaults.yaml` in the folder of a file and in the folders above it, up to its `defaults_config_path`. The reader stops at the folder you give to `validate`. If your `defaults_config_path` is another folder, name it.

```console
$ dagfoundry validate --from dag-factory dags/sales --defaults-folder dags
```

`plan` needs the folder of each version: `--defaults-folder` for the proposed one and `--base-defaults-folder` for the base.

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
