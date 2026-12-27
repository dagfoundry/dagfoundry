# DagFoundry and Astronomer DAG Factory

[Project overview](../README.md) · [Reviewed source tree](https://github.com/astronomer/dag-factory/tree/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232)

**Recommendation.** Start with three questions a reviewer needs answered before deploying a DAG. Is the graph valid? Where did this setting come from? Which other pipelines will this edit change?

The comparison uses the local `dag-factory` checkout at commit `2e2ca5e`, which [declares version 1.1.0](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/__init__.py#L1-L8). It describes that revision only. DagFoundry features, examples and test targets on this page are design proposals.

## One shared edit, three DAGs

In the [Airflow 3 defaults example](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/examples/dags/airflow3/example_dag_factory_default_config.yml#L1-L36), three DAGs inherit `extract → transform → load`. Each DAG overrides its own load command. The repository's normalization and merge helpers produced these results for two independent in-memory edits.

| Edit | Changed task configurations | Downstream tasks to review |
|---|---|---|
| Change the shared `transform.bash_command` at line 14 | Three transforms, one each in `machine_learning`, `data_science` and `artificial_intelligence` | Three loads, each retaining its own command |
| Change the `machine_learning` load override at line 26 | Only `machine_learning.load` | None |

A text diff shows one line in either case. A proposed `dagfoundry plan` would compare **resolved** configurations across both revisions using the same deployment profile. It would identify the source line of every change, list downstream tasks separately and flag deletions or schedule changes. A dependency alone says nothing about whether a task will rerun or produce different data.

## Capability comparison

| Area | DAG Factory at the reviewed commit | Proposed DagFoundry behavior |
|---|---|---|
| Inputs and discovery | [Public loader](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagfactory.py#L516-L596) accepts YAML files, a folder or a Python dictionary. Folder discovery respects ignore rules. | Support versioned YAML, JSON and Python inputs. Record exactly which files and defaults contributed to each DAG. |
| Inheritance | [Shared defaults](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagfactory.py#L128-L166) and [task merging](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L836-L881) support overrides by ID. Changing the operator drops incompatible inherited arguments. | Preserve explicit overrides. Add reusable templates with typed parameters and an explanation of the winning value and its source. |
| CLI | [Lint](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/__main__.py#L139-L173) checks YAML syntax. [Convert](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/__main__.py#L186-L211) assists with Airflow 2 to 3 configuration changes. | Validate schemas, graph references and policies offline. Provide a separate provider-aware check in a matching Airflow environment. |
| Operator creation | [Builder](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L329-L412) imports classes and handles operator-specific arguments. [TaskFlow decorators](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L1161-L1223) have their own path. | Resolve names such as `shell.run@1` through versioned operation definitions. Pin the compatible provider and validate arguments in CI. Keep an explicit extension point for custom operators. |
| Graphs | [Nested TaskGroups](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L480-L528), [task sorting](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L1040-L1084), [dependency binding and mapping](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L529-L583) already exist. | Resolve task IDs, qualified group names, ordering edges and output references in one graph before constructing operators. Preserve mapping semantics. |
| Scheduling | [Schedule handling](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L661-L756) accounts for Airflow versions, datasets and timetables. | Target Airflow 3 first. Validate schedules and asset expressions. Compare upcoming run intervals during migration. Airflow 2 users should retain their current deployment until compatibility is demonstrated. |
| Parse-time work | [YAML loading](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/_yaml.py#L47-L53) expands environment variables and [typed values](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/utils.py#L395-L423) can instantiate Python objects. Optional [variable arguments](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L1125-L1135) read Airflow Variables during task construction. | Keep runtime references symbolic in offline validation. Compile a reproducible deployment artifact. Defer runtime lookups to supported templated fields or task execution. |
| Failed builds | [Generation](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagfactory.py#L221-L293) logs individual failures and registers successful DAGs. [Strict mode](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/tests/test_dagfactory.py#L1495-L1508) also raises after registration. | Collect independent errors in one report. In production CI, reject an invalid release as a unit and retain the last successful bundle. |
| Documentation and testing | The builder [renders YAML in DAG documentation](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L974-L995). Integration tests [load and run example DAGs](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/tests/test_example_dags.py#L80-L98). | Generate redacted documentation, diagrams and reviewable Python. Add offline graph assertions while retaining Airflow import and execution tests. |

## A proposed configuration change

A two-task DAG Factory example using the [Airflow 3 Bash pattern](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/examples/dags/airflow3/example_dag_factory_default_args.yml#L1-L23) might look like this.

```yaml
daily_orders:
  schedule: "0 2 * * *"
  catchup: false
  start_date: "2026-01-01"
  tasks:
    extract:
      operator: airflow.providers.standard.operators.bash.BashOperator
      bash_command: "python /opt/jobs/extract_orders.py"
    verify:
      operator: airflow.providers.standard.operators.bash.BashOperator
      bash_command: "python /opt/jobs/check_orders.py"
      dependencies: [extract]
```

The proposed DagFoundry equivalent keeps the same DAG ID, task IDs, commands, dates and ordering.

```yaml
version: 1
pipeline:
  name: daily_orders
  schedule: "0 2 * * *"
  catchup: false
  start_date: "2026-01-01"
tasks:
  extract:
    uses: shell.run@1
    with:
      command: "python /opt/jobs/extract_orders.py"
  verify:
    uses: shell.run@1
    with:
      command: "python /opt/jobs/check_orders.py"
    needs: [extract]
```

Here `shell.run@1` would resolve to the same Bash operator. Both scripts must be available to the workers. The deployment profile must preserve the original timezone. A plan should show the resolved operator class and arguments so the shorter form stays auditable.

## What the isolated source checks showed

The earlier review exercised selected Python functions from this checkout with small inputs. It used PyYAML 6.0.2 and did not run the full CLI, scheduler, provider constructors or Airflow integration suite. These results describe the individual functions.

| Input | Observed result | Acceptance criterion for DagFoundry |
|---|---|---|
| A task lists `extractt` as a dependency | The [syntax check](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/__main__.py#L32-L39) returned no error. The sorter skips names outside the task set to accommodate groups. Dependency binding raised `KeyError`. | Check both task and group namespaces. Show file, line, offending field and a suggestion such as `extract`. |
| Two tasks depend on each other | The sorter raised a generic cycle error. | Return a concrete cycle and the location of each edge. |
| A repeated YAML mapping key | The loader kept the later value. The [list normalizer](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dagfactory/dagbuilder.py#L776-L795) separately checks duplicate list task IDs. | Reject repeated keys before conversion to a dictionary. Distinguish duplicates from valid template overrides. |
| Two registrations of the same DAG ID in one globals dictionary | The second registration replaced the first value. | Report both source files before publishing any part of the bundle. |
| Remove `dependencies: [request]` from the [mapping example](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/examples/dags/airflow3/example_dynamic_task_mapping.yml#L7-L24) | Sorting moved `process` before `request`. The expansion helper left `request.output` as text when no upstream instance existed. | A typed reference such as `{from: request, output: records}` should infer an edge, validate the declared output and preserve the mapped input. |

## Adoption and verification

1. **Inventory.** Capture effective defaults, include paths, ignore rules, owners, schedules, custom code, Airflow version and provider versions. Keep runtime secrets outside snapshots.
2. **Convert into a separate directory.** Start with plain operators and inherited tasks. Flag each unsupported callback, typed object, timetable or mapped expression with its original location. Require review before enabling the converted DAG.
3. **Compare in isolation.** Load old and new bundles separately against the same pinned Airflow installation. Compare DAG IDs, qualified task IDs, edges, operator classes, arguments, pools, retries, timeouts, trigger rules, schedules and assets. Track expected metadata differences such as the automatic `dagfactory` tag.
4. **Run a staging pilot.** Use controlled inputs and test destinations. Check outputs, failures and retries. Keep the two versions out of the same scheduler namespace. Switch one low-risk DAG at a time and keep its previous deployment ready for rollback.

| Release check | Proposed passing result |
|---|---|
| Supported fixtures | Zero unexplained differences in the compared fields and zero Airflow import errors |
| Unsupported features | Every unsupported field blocks conversion or receives an explicit reviewed mapping |
| Shared-default example | Exactly three direct changes for the shared edit and one for the local override |
| Reproducibility | Two builds of identical resolved inputs and pinned dependencies produce identical artifact hashes |
| Performance | Compare clean and incremental compilation, full imports, single-DAG imports and peak memory for 10, 100, 1,000 and 5,000 DAGs on the same hardware. Report median and p95 timings before claiming an improvement. |

**When to stay with DAG Factory.** Teams already relying on its Airflow 2 compatibility, custom operators or existing integration coverage should continue using it while evaluating DagFoundry in parallel. A useful first deliverable is a read-only validation and impact report for the supported subset of existing configurations. Teams could assess its value before changing any running DAG.
