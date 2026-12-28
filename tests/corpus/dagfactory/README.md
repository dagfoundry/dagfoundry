# dag-factory files

- `airflow3` has the Airflow 3 examples of [dag-factory](https://github.com/astronomer/dag-factory/tree/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/dev/dags/airflow3) at commit `2e2ca5e`, unmodified.
- `seeded` has copies of some of them, changed to contain mistakes. Each `# expect:` comment records a diagnostic, and a `# seeded` comment marks the change.
- `rules` and `mistakes` are our own. `rules` has the cases of the merge rules that the examples do not reach.
- `expected.json` holds the merged configuration of `airflow3` and `rules` as dag-factory's own code gives it, at that commit and in release 1.1.0. `tests/migration/record_dag_factory.py` writes it.

The examples are copyright Astronomer, Inc. and used under the Apache License 2.0 in [LICENSE](LICENSE).
