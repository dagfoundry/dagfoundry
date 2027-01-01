# Diagnostics

[Project index](../README.md) · [Plan](plan.md) · [Architecture](architecture.md) · [Authoring](authoring.md)

A diagnostic describes one problem in a configuration file. It has a code, a severity, a place in a file and a message. It can also suggest a fix. One run reports every problem it can find, not only the first.

`dagfoundry validate` prints diagnostics as text, or as JSON with `--format json`. It exits with 0 if there are no errors, 1 if there are, 2 if the command line is wrong and 70 if DagFoundry itself crashed.

## Codes

A code is `DF` and three digits. Its meaning never changes once released, so scripts can rely on it. The first digit gives the kind of problem.

| Range | Kind of problem |
| --- | --- |
| DF0xx | Reading files and the shape of the input |
| DF1xx | Names and references |
| DF2xx | The task graph |
| DF3xx | Operations and their parameters |
| DF4xx | Files that are written for [dag-factory](dag-factory.md) |

| Code | Title | Example | How to fix it |
| --- | --- | --- | --- |
| DF001 | Unreadable file or folder | The file does not exist, or it is not UTF-8 text | Check the path and the permissions, or save the file as UTF-8 |
| DF002 | Invalid YAML | `schedule: @daily`, because plain text cannot start with `@` | Correct the text at that place. Quotes often help, as in `"@daily"` |
| DF003 | Unsupported YAML | A tag such as `!include`, or a key that is not a string, such as `2026:` | Remove the tag, or put quotes around the key |
| DF004 | Repeated key | `extract` defined twice under `tasks` | Keep one definition, or rename one of them |
| DF005 | Empty folder | `dagfoundry validate pipelines/` when `pipelines` has no pipeline files | Check the path. The project file and names that start with a dot are left out |
| DF006 | Unknown field | `scheduel: "@daily"` | Correct the name. The [schema](schema.md) lists every field |
| DF007 | Missing field | A pipeline without `start_date` | Add the field |
| DF008 | Invalid value | `catchup: "false"`, or `timezone: Paris` | Use a value that the [schema](schema.md) allows |
| DF009 | Unsupported schema version | `version: 2` | Use `version: 1`, or a DagFoundry release that knows the version |
| DF101 | Unknown reference | `needs: [extractt]` when the task is called `extract`. A `dag` that no pipeline has is a warning | Correct the name, or add the missing task |
| DF102 | Duplicate DAG ID | Two files with `name: customer_pipeline` | Rename one of the pipelines |
| DF103 | Conflicting asset | `{name: orders, uri: s3://lake/orders}` in one pipeline and `orders` alone in another, which has the URI `orders` | Write the same name and URI [everywhere](schema.md#assets) |
| DF104 | Asset that no pipeline produces | `assets: [orders]` when the producer lists `orders_v2` under `outlets`. This is a warning | Correct the name. If a system outside these files updates the asset, nothing is wrong. See [Links between pipelines](schema.md#links-between-pipelines) |
| DF203 | Dependency cycle | `extract` needs `load`, and `load` already depends on `extract`, also through a [task group](schema.md#task-groups) | Remove one of the listed dependencies |
| DF204 | Branch that does not match its choices | `choices: [full]` when `full` has no `needs` entry for the branch, or a task that needs the branch and is not one of its choices | Add the missing `needs` entry or [choice](operations.md#choose-which-tasks-run) |
| DF205 | Loop between pipelines | `orders` runs after an asset of `report`, and `report` runs after one of `orders`. This is a warning | Remove one of the listed [links](schema.md#links-between-pipelines) |
| DF301 | Unknown operation | `uses: shell.rum@1`, or `uses: shell.run` without a version | Use an operation from the [list](operations.md), with its version |
| DF302 | Missing parameter | `shell.run@1` without a `command` | Add the parameter under `with` |
| DF303 | Invalid parameter value | `command: 42`, or `until` and `delay` in one `time.wait@1` | Use a value of the type that the [operation](operations.md#parameters) expects |
| DF304 | Unknown parameter | `retry_count` under `with` when the operation has no such parameter | Correct the name, or move the setting to where it belongs |
| DF305 | Unregistered callable | `callable: clean_ordrs` when the project registered `clean_orders` | Correct the name, or [register](operations.md#register-a-python-callable) the callable |
| DF306 | Unsupported output reference | `command: {from: extract}`, or `{from: start}` when `start` uses `empty.run@1` | Use an operation that [takes or has an output](schema.md#pass-an-output-to-another-task), or share a table or file |
| DF307 | Unlisted operator class | `class: s3_cpy` when the project lists `s3_copy` | Correct the name, or [list](operations.md#limit-the-operator-classes) the class |
| DF401 | Unsupported dag-factory construct | `expand` in a dag-factory file. This is a warning | Nothing, but the [reader](dag-factory.md#what-the-reader-does-not-check) does not check this part |
| DF402 | Merge rule that depends on the version | `tasks` as a list in a DAG and in `default`. This is a warning | Compare the dag-factory version you run with the [rules](dag-factory.md#the-version-of-the-rules) |

To add a code, add it to `CODES` in `src/dagfoundry/core/diagnostics.py` and to the table above. A diagnostic with an unregistered code cannot be created. The tests fail if the source uses an unregistered code, or if this page and `CODES` disagree.

## Text output

```text
DF101  customer.yaml:21  tasks.transform.needs[0]
       Unknown task "extractt". Did you mean "extract"?
DF203  orders.yaml:48  tasks.load.needs
       Dependency cycle: extract → transform → load → extract
       orders.yaml:12  extract needs load
       orders.yaml:30  transform needs extract
2 errors in 2 files. Airflow provider checks have not run.
```

- The first line has the code, the file and line, and the path of the field. A problem with a whole file has no line.
- The message and the suggestion follow. The message of a warning starts with `Warning:`.
- Related places come last, each with a label. A repeated definition or a cycle needs more than one place.
- A key with anything other than letters, digits, `_` and `-` is quoted in the path, as in `tasks["a.b"].needs[0]`.
- Control characters are shown as escapes such as `\n`. So are characters that the output encoding does not have.

## JSON output

```json
{
  "summary": {
    "errors": 1,
    "warnings": 0,
    "files": 1,
    "airflow_checked": false
  },
  "diagnostics": [
    {
      "code": "DF101",
      "severity": "error",
      "file": "customer.yaml",
      "line": 21,
      "column": 13,
      "path": [
        "tasks",
        "transform",
        "needs",
        0
      ],
      "message": "Unknown task \"extractt\".",
      "suggestion": "Did you mean \"extract\"?",
      "related": []
    }
  ]
}
```

- `severity` is `error` or `warning`.
- `summary.files` counts the files that have a problem, not the files that were checked.
- `summary.airflow_checked` is always `false` in this release. `validate` never imports Airflow, so it cannot tell whether the providers accept a pipeline.
- `line` and `column` count from 1.
- `path` is a list. A string is a key and a number is a position in a list, counted from 0.
- Every key is always present. `line`, `column` and `suggestion` are `null` when there is no value.
- Each entry in `related` has `file`, `line`, `column` and `label`.

## Order

Both formats list diagnostics by file, line, column and code. A problem with a whole file comes before the others in that file. The same diagnostics always give the same output.
