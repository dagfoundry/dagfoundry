# DagFoundry product and delivery plan

[Project index](../README.md) · [Source comparison](comparison.md) · [Architecture](architecture.md) · [Authoring](authoring.md)

**Proposed positioning** — Declarative pipeline engineering for Apache Airflow.

*Define. Validate. Plan. Deploy.*

This is a design proposal. The project currently contains planning materials, examples and a Python package scaffold. Version numbers below are milestones, not shipped capabilities.

## Product decision

Start with the problem a team has when it changes a shared definition. A perfectly valid YAML edit can alter schedules, task inputs or dependencies in many DAGs. A reviewer needs to know **what changes, why, and which workflows are affected** before deployment. DagFoundry should answer those questions locally and in continuous integration.

| User | Job | Evidence of success |
| --- | --- | --- |
| Data engineer | Write or reuse a pipeline without memorizing provider import paths | Autocomplete, a validated example and a useful correction for an invalid input |
| Platform engineer | Upgrade a shared operation across a fleet | A versioned operation catalog, exact environment pins and a list of affected DAGs |
| Pull-request reviewer | Identify risky changes in a large configuration diff | A resolved plan grouped by DAG with links back to definitions |
| Existing dag-factory user | Evaluate adoption without replacing every DAG | A read-only migration report and a graph comparison for each supported DAG |
| Airflow operator | Keep repeated file processing predictable | Reproducible builds, deployment artifacts and import measurements on a matching Airflow installation |

### Five priorities

1. **Offline validation.** Detect invalid structure, duplicate identifiers, missing inputs, references, cycles and policy violations before building Airflow objects. Report multiple independent errors with source locations.
2. **Change review.** Compare effective pipeline definitions, including inherited values, typed inputs, schedules and removals. Show downstream impact separately from actual configuration changes.
3. **Reusable operations.** Provide small, typed operation contracts with versioned adapters for providers. Keep centrally registered custom operators possible.
4. **Readable deployment artifacts.** Offer dynamic DAG construction during development and deterministic Python export for production. Identify all required providers and runtime dependencies.
5. **A migration path.** Start by reading common dag-factory configurations. Show unsupported features explicitly and require equivalence checks before switching scheduling responsibility.

## First acceptance scenario

Use the [shared defaults fixture](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/examples/dags/airflow3/example_dag_factory_default_config.yml) as the reference case. The three DAGs are `machine_learning`, `data_science` and `artificial_intelligence`. Each resolves to `extract → transform → load`. The shared task definition supplies the transformation. Each DAG supplies its own load command.

| Edit | Required plan result |
| --- | --- |
| Change the shared transform command | Three modified DAGs, three changed tasks, three separate downstream loads to review |
| Change only the machine-learning load command | One modified DAG, one changed task, no downstream task |
| Reformat YAML or move an unchanged source line | No behavioral changes. Updated source locations remain available |
| Remove a DAG | Show the removed DAG and its former source. Apply the production approval policy |
| Misspell a dependency or introduce a cycle | Return a failing status and actionable diagnostics. Do not publish an incomplete bundle |

The [offline demo](change-impact.html) covers the first two cases. Its data comes from isolated source-function checks. Changes to a task's settings do not prove changes in downstream output or imply that historical runs should be repeated.

## Delivery sequence

### v0.1 · Prove the compiler end to end

- Define a versioned YAML schema for a named DAG, schedule, explicit start date, tags, task IDs, operation parameters and dependencies. Support mapping-style tasks first.
- Preserve source marks, reject repeated keys, report unknown fields and identify duplicate DAG IDs across all selected files.
- Separate the parser, schema checks, dependency resolution and normalized immutable model from the Airflow adapter.
- Implement a small built-in operation set. Start with empty and shell tasks, then SQL and registered Python callables. Keep arbitrary imports out of offline validation.
- Provide `init`, `validate` and a basic in-memory builder. Make the canonical plan serializable immediately so that later comparison work needs no redesign.
- Build a three-task pipeline under a pinned Airflow 3 environment. Verify the same graph without Airflow through static tests.

**Exit criterion.** A contributor can validate an example offline, fix an unknown reference from the diagnostic, and load the resulting DAG with the expected IDs and edges in Airflow. No scheduler or database is needed for the offline path.

### v0.2 · Reuse definitions across teams

- Introduce parameterized templates, explicit inheritance, profiles for development and production, typed variables, and an operation registry with stable names and versions.
- Track where every inherited field came from. Document precedence, removal and list replacement rules, including the difference between an absent value and an explicit empty collection.
- Generate JSON Schema for editors and provide an initial `explain` command.
- Prototype a normalized diff in CI using the two scenarios in the interactive demo. Start a read-only reader for the corresponding dag-factory subset.

**Exit criterion.** Two [instances](../examples/ingestion.yaml) share one [template](../examples/templates/database_ingestion.yaml). The first acceptance scenario passes and an unrelated template edit leaves the other plans unchanged.

### v0.3 · Broaden Airflow coverage

- Add nested TaskGroups, TaskFlow decorators, dynamic mapping with partial arguments, callbacks, schedules, sensors, assets and provider adapters.
- Model explicit control dependencies and output references separately. Qualify group IDs consistently and keep mapped expansion symbolic until execution.
- Add runtime tests for representative providers. Build against the public Airflow 3 SDK and document supported combinations.

**Exit criterion.** Golden fixtures and real Airflow integration checks agree on DAG IDs, fully qualified task IDs, mapped inputs, graph edges and effective scheduling settings. Reject unsupported constructs with their original locations.

### v0.4 · Make changes reviewable

- Release `plan`, `explain`, Mermaid graphs, generated documentation and readable Python export.
- Compare the base and proposed revisions under the same target profile. Include changes to defaults, dependencies, schedules, typed inputs, provider bindings and task deletion.
- Produce human-readable output, structured JSON for CI and Markdown suitable for pull requests. Include the reason for each change and its source.
- Validate exported Python in a clean target environment with an explicit runtime dependency list.

**Exit criterion.** Compilation is repeatable, unrelated formatting creates no behavioral diff, and both dynamic and exported DAGs produce equivalent supported graphs.

### v0.5 · Support production review and scale

- Introduce policy checks, operation allowlists, retry and timeout limits, redacted reports and approval rules for destructive changes.
- Index template and operation dependencies for incremental compilation. Invalidate changes to code, compiler version, configuration, profiles and provider locks.
- Produce CI examples and publish measured import and compilation benchmarks. Retain the last successful bundle if a new build fails.

**Exit criterion.** Clean and incremental builds agree byte for byte for the same deterministic inputs. A shared edit invalidates the right consumers and a failed build cannot replace a working deployment.

### v1.0 · Stable adoption

- Freeze the public schema and Python API with documented versioning and deprecation rules.
- Ship the supported dag-factory migration subset, incompatibility report, migration guide and parity checks. Include rollback instructions.
- Publish the tested Python, Airflow and provider matrix, examples, benchmark method, packaging documentation and release process.

**Exit criterion.** A team can migrate one workflow in isolation, verify behavior, and revert without running two schedulers for the same work. Every advertised feature has a test and example.

### Longer term

Evaluate a visual designer, GitHub integration, shared template catalog and optional AI-assisted authoring after the compiler and review format stabilize. All authoring tools should produce the same validated format. Keep orchestration, retries, task execution, persistence and run monitoring with Airflow. FlowMesh can remain a separate authoring or execution project. AirflowHub could host examples and learning materials separately.

## How to decide whether DagFoundry is better

| Dimension | Proposed measurement |
| --- | --- |
| Diagnostics | Test misspellings, duplicate keys and IDs, incompatible operation arguments, and cycles. Verify stable error codes, source paths, positions and corrective guidance |
| Compatibility | Compare task and DAG identities, graph structure, schedules, time zones, catchup, retries, timeouts, templates, mappings and callable bindings. Record unsupported paths explicitly |
| Change accuracy | Compare expected versus reported changed DAGs, direct task changes and downstream review sets. Include edits with no semantic effect |
| Performance | At 10, 100, 1,000 and 5,000 DAGs, measure cold and warm builds, full DAG imports, one-DAG import, peak memory and a single-template edit |
| Reproducibility | Rebuild in a clean checkout with the same inputs and dependency pins. Compare canonical plans and artifact hashes |
| Adoption | Measure how many existing configurations convert without manual work and how many need a documented change |

Benchmark matched workloads on the same hardware with the same Airflow, Python and provider versions. Publish the fixtures, run counts, medians, tail latency and failures. Separate build time from Airflow import time and task runtime. No speedup has been established.

## Decisions still open

- Test Python 3.11+ with selected Airflow 3 releases first. Decide whether demand justifies a separate Airflow 2 compatibility target.
- Choose a license before distribution. Apache 2.0 was proposed. Keep the implementation independent and review attribution if reusing any upstream code.
- Confirm the availability of the DagFoundry name, GitHub organization, PyPI project and domain before public launch. Local project creation reserves none of them.
- Decide which providers warrant first-party adapters based on pilot workloads. Publish separate coverage for offline schema checks, real operator construction and export.
