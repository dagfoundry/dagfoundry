# DagFoundry

**A proposed compiler for Apache Airflow pipelines.** Define a workflow in YAML, check its dependencies locally, and see which DAGs a change affects before deploying it.

**Status — planning and Python package scaffold.** This repository includes the design, source review, example configurations and an offline demonstration. The compiler, CLI, Airflow adapter and Python API are planned. No release has been published from this project.

## Start here

| Question | Where to look |
| --- | --- |
| What are we building and in what order? | [Product plan, milestones and release criteria](docs/plan.md) |
| Why use it alongside or instead of dag-factory? | [Source comparison and migration strategy](docs/comparison.md) |
| How would a reviewer spot an inherited change? | [Interactive change-impact demo](docs/change-impact.html) — open the file in a browser |
| How would the compiler work? | [Architecture and proposed package structure](docs/architecture.md) |
| What would it look like to use? | [Authoring guide, proposed CLI and Python API](docs/authoring.md) |

## The first use case

A platform team edits a shared transformation. Three DAGs inherit the task. A reviewer should see all three resolved changes, the line that introduced them, and which downstream tasks deserve a closer look. Editing a single pipeline's override should produce a one-DAG review.

The [demo](docs/change-impact.html) shows both scenarios with data from an existing dag-factory example. It runs entirely in the browser and uses recorded examples. It does not run workflows.

## Repository contents

- [Example pipeline](examples/customer.yaml), [ingestion template](examples/templates/database_ingestion.yaml), [template instances](examples/ingestion.yaml) and [policy example](examples/policies.yaml) illustrate the proposed format.
- [Python project metadata](pyproject.toml) and [package namespace](src/dagfoundry/__init__.py) reserve the local structure for implementation. No Airflow installation is needed to read the design.
- The [comparison](docs/comparison.md) is pinned to [Astronomer dag-factory 1.1.0, commit 2e2ca5e](https://github.com/astronomer/dag-factory/tree/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232). It describes that checkout, not every subsequent release.

## Local check

From the project root with Python 3.11 or later, verify that the package namespace imports without Airflow.

```powershell
python -B -c "import sys; sys.path.insert(0, 'src'); import dagfoundry; print(dagfoundry.__file__)"
```

DagFoundry is planned as an independent project. Apache Airflow would schedule and execute the generated DAGs. FlowMesh remains a separate framework.
