# DagFoundry

**A compiler for Apache Airflow pipelines.** Define a workflow in YAML, check it without Airflow, see which DAGs a change affects, and load it as a DAG.

**Status: before the first release.** Version 0.1 works from a source checkout: YAML files, offline validation, change review, Python export, a test helper and DAGs for Airflow 3. Nothing has been published yet. Templates and policies are planned, as the [plan](docs/plan.md) describes. The file format can change between minor versions until 1.0.

## Quick start

You need [uv](https://docs.astral.sh/uv/) and a copy of this repository. Airflow is not needed. In the project folder, install the project and check an example.

```console
$ uv sync
$ uv run dagfoundry validate examples/customer.yaml
No errors. Airflow provider checks have not run.
```

Now make a mistake. Change `needs: [extract]` to `needs: [extractt]` in that file and run the command again.

```console
$ uv run dagfoundry validate examples/customer.yaml
DF101  examples/customer.yaml:24  tasks.transform.needs[0]
       Unknown task "extractt". Did you mean "extract"?
1 error in 1 file. Airflow provider checks have not run.
```

To start your own project, create one with a pipeline and a test for it.

```console
$ uv run dagfoundry init my-project
$ uv run dagfoundry validate my-project/pipelines
$ uv run pytest my-project/tests
```

To run the pipelines, [load them in Airflow](docs/authoring.md#load-the-dags-in-airflow).

| To find | Read |
| --- | --- |
| Every field of a pipeline file and of the project file | [Schema](docs/schema.md) |
| The operations a task can use | [Operations](docs/operations.md) |
| What an error code means and how to fix it | [Diagnostics](docs/diagnostics.md) |
| How to check an existing dag-factory repository | [Check dag-factory files](docs/dag-factory.md) |

## Start here

| Question | Where to look |
| --- | --- |
| What are we building and in what order? | [Product plan, milestones and release criteria](docs/plan.md) |
| Why use it alongside or instead of dag-factory? | [Source comparison and migration strategy](docs/comparison.md) |
| How would a reviewer spot an inherited change? | [Interactive change-impact demo](docs/change-impact.html) — open the file in a browser |
| How would the compiler work? | [Architecture and proposed package structure](docs/architecture.md) |
| How can teams share Airflow operators, timetables and other extensions? | [dagfoundry-plugins design and rollout](../dagfoundry-plugins/docs/dagfoundry-plugins.md) |
| How would ETL tasks run in Docker? | [dagfoundry-container framework and implementation plan](../dagfoundry-container/docs/dagfoundry-container.md) |
| How do I use it, and what comes later? | [Authoring guide, CLI and Python API](docs/authoring.md) |

The two companion plan links work locally when `dagfoundry`, `dagfoundry-plugins` and `dagfoundry-container` share a parent folder.

## The first use case

A platform team edits a shared transformation. Three DAGs inherit the task. A reviewer should see all three resolved changes, the line that introduced them, and which downstream tasks deserve a closer look. Editing a single pipeline's override should produce a one-DAG review.

The [demo](docs/change-impact.html) shows both scenarios with data from an existing dag-factory example. It runs entirely in the browser and uses recorded examples. It does not run workflows.

## Repository contents

- The [customer](examples/customer.yaml) and [orders](examples/orders.yaml) pipelines are valid today. The [ingestion template](examples/templates/database_ingestion.yaml), [template instances](examples/ingestion.yaml) and [policy example](examples/policies.yaml) show planned features, and `validate` rejects them.
- The package is in `src/dagfoundry`. Only `dagfoundry.airflow` imports Airflow.
- `tests/corpus` has invalid pipeline files, each with the diagnostics it must give. Its `dagfactory` folder has examples from dag-factory under their [own license notice](tests/corpus/dagfactory/README.md).
- The [comparison](docs/comparison.md) is pinned to [Astronomer dag-factory 1.1.0, commit 2e2ca5e](https://github.com/astronomer/dag-factory/tree/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232). It describes that checkout, not every subsequent release.

## Run the checks

These are the checks that CI runs without Airflow. They work on Windows, macOS and Linux.

```console
$ uv run ruff check .
$ uv run ruff format --check .
$ uv run mypy
$ uv run pytest
```

The integration tests are skipped unless Airflow is installed. Airflow does not run on Windows itself, so use Linux, macOS or WSL with Python 3.13.

```console
$ uv sync --group airflow
$ uv run --group airflow pytest
```

DagFoundry is an independent project. Apache Airflow schedules and executes the generated DAGs. FlowMesh remains a separate framework.
