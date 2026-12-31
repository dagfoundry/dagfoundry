# DagFoundry product and delivery plan

[Project index](../README.md) · [Source comparison](comparison.md) · [Architecture](architecture.md) · [Authoring](authoring.md)

**Proposed positioning** — Declarative pipeline engineering for Apache Airflow.

*Define. Validate. Plan. Deploy.*

The features of v0.1 are built and not released yet. Everything after v0.1 is a proposal. Version numbers below are milestones, not releases. Milestones are ordered by dependency and carry no dates.

## Product decision

Start with the problem a team has when it changes a shared definition. A perfectly valid YAML edit can alter schedules, task inputs or dependencies in many DAGs. A reviewer needs to know **what changes, why, and which workflows are affected** before deployment. DagFoundry should answer those questions locally and in continuous integration.

**Adoption starts read-only.** The first usable release reads an existing dag-factory repository and reports validation errors and change impact. A team converts nothing and installs nothing in Airflow to try it. Native authoring, export and migration follow.

| User | Job | Evidence of success |
| --- | --- | --- |
| Data engineer | Write or reuse a pipeline without memorizing provider import paths | Autocomplete, a validated example and a useful correction for an invalid input |
| Platform engineer | Upgrade a shared operation across a fleet | A versioned operation catalog, exact environment pins and a list of affected DAGs |
| Pull-request reviewer | Identify risky changes in a large configuration diff | A resolved plan grouped by DAG with links back to definitions |
| Existing dag-factory user | Get value before replacing any DAG | A read-only validation and change-impact report on the existing repository, then a migration report and a graph comparison for each supported DAG |
| Airflow operator | Keep repeated file processing predictable | Reproducible builds, deployment artifacts and import measurements on a matching Airflow installation |

### Five priorities

1. **Offline validation.** Detect invalid structure, duplicate identifiers, missing inputs, references, cycles and policy violations before building Airflow objects. Report multiple independent errors with source locations.
2. **Change review.** Compare effective pipeline definitions, including inherited values, typed inputs, schedules and removals. Show downstream impact separately from actual configuration changes.
3. **Reusable operations.** Provide small, typed operation contracts with versioned adapters for providers. Keep centrally registered custom operators possible.
4. **Readable deployment artifacts.** Offer dynamic DAG construction during development and deterministic Python export for production. Identify all required providers and runtime dependencies.
5. **A migration path that starts read-only.** Read common dag-factory configurations first, so a team gets validation and change review before converting anything. Show unsupported features explicitly and require equivalence checks before switching scheduling responsibility.

### Not in scope before 1.0

- **Airflow 2.** Teams on Airflow 2 should stay on dag-factory. Revisit after 1.0 if demand justifies a separate compatibility target.
- **Airflow's runtime.** Scheduling, retries, task execution, persistence and run monitoring stay with Airflow.
- **Running user code offline.** Offline validation never imports user callables or provider classes.
- **Other authoring tools.** A visual designer, GitHub integration, a shared template catalog and AI-assisted authoring wait until the compiler is stable. See [Longer term](#longer-term).

### Airflow's own YAML format

Airflow 3.4.0, released on 6 November 2026, reads YAML itself. Its [YAML Dag format](https://airflow.apache.org/docs/apache-airflow/3.4.1/authoring-and-scheduling/yaml-dags.html) uses the same `uses`, `with` and `needs` keys as the DagFoundry schema. The same release added a [Dag importer interface](https://airflow.apache.org/docs/apache-airflow/3.4.1/administration-and-deployment/dag-importers.html), which lets Airflow load another format without a Python entry file. Both are marked experimental, and the YAML importer is off by default. The [comparison](comparison.md#airflows-own-yaml-format) records what was checked on Airflow 3.4.1.

**A YAML format alone is no longer a reason to adopt DagFoundry.** A DAG of plain operators in one file needs no extra package. The product decision above still holds, because it is about review and not about the file format.

- **Checks need Airflow.** The importer checks a file by building the DAG, in an installation that has every operator the file names. In the recorded checks it reported one of two independent mistakes and gave a line number only for a repeated key. DagFoundry's offline checks need no Airflow and reported both mistakes with their lines.
- **No change review.** The format's documentation describes no comparison of two revisions. That stays the main reason to use DagFoundry.
- **No task settings shared across files.** A template belongs to one document. Teams that share defaults across DAGs still need a layer above the format.
- **Coverage is not a lasting advantage.** The documentation lists assets, task groups, dynamic mapping and callbacks as current limitations that later releases may remove.

Two decisions follow, and both are [still open](#decisions-still-open): whether DagFoundry loads through the importer interface, and whether it reads and writes Airflow's format.

## First acceptance scenario

Use the [shared defaults fixture](https://github.com/astronomer/dag-factory/blob/2e2ca5ef312bd2e6615e4f65a073d7d1418d0232/examples/dags/airflow3/example_dag_factory_default_config.yml) as the reference case. The three DAGs are `machine_learning`, `data_science` and `artificial_intelligence`. Each resolves to `extract → transform → load`. The shared task definition supplies the transformation. Each DAG supplies its own load command.

The fixture is in dag-factory format and stays unmodified, so every row depends on the v0.2 reader. Each row names the milestone that must satisfy it.

| Edit | Required plan result | Required by |
| --- | --- | --- |
| Change the shared transform command | Three modified DAGs, three changed tasks, three separate downstream loads to review | v0.2 |
| Change only the machine-learning load command | One modified DAG, one changed task, no downstream task | v0.2 |
| Reformat YAML or move an unchanged source line | No behavioral changes. Updated source locations remain available | v0.2 |
| Remove a DAG | Show the removed DAG and its former source. Apply the production approval policy | v0.2 for the report, v0.6 for the approval policy |
| Misspell a dependency or introduce a cycle | Return a failing status and actionable diagnostics. Do not publish an incomplete bundle | v0.2 for the diagnostics, v0.4 for the bundle guard |

The [offline demo](change-impact.html) covers the first two cases. Its data comes from isolated source-function checks. Changes to a task's settings do not prove changes in downstream output or imply that historical runs should be repeated.

## Delivery sequence

Change review comes before breadth. A team should be able to run `plan` on a repository it already has before DagFoundry asks it to write anything in a new format.

### v0.1 · Prove the compiler end to end

- Define a versioned YAML schema for a named DAG, schedule, explicit start date, tags, task IDs, operation parameters and dependencies. Support mapping-style tasks first.
- Preserve source marks, reject repeated keys, report unknown fields and identify duplicate DAG IDs across all selected files.
- Separate the parser, schema checks, dependency resolution and normalized immutable model from the Airflow adapter.
- Implement a small built-in operation set. Start with empty and shell tasks, then SQL and registered Python callables. Keep arbitrary imports out of offline validation.
- Provide `init`, `validate` and a basic in-memory builder. Make the canonical plan serializable immediately so that later comparison work needs no redesign.
- Give every diagnostic a stable code from the first release. Start the corpus of invalid edits used to measure diagnostics.
- Build a three-task pipeline under a pinned Airflow 3 environment. Verify the same graph without Airflow through static tests.
- Start recruiting one or two pilot teams with real dag-factory repositories.

**Exit criterion.** A contributor can validate an example offline, fix an unknown reference from the diagnostic, and load the resulting DAG with the expected IDs and edges in Airflow. No scheduler or database is needed for the offline path.

### v0.2 · Review changes in an existing dag-factory repository

- Ship a read-only reader for a documented dag-factory subset: plain operators, shared defaults and task overrides by ID. Report every unsupported construct with its location. Never modify the source files.
- Keep operator import paths and arguments symbolic. Do not import operator classes, expand environment variables or construct Python objects while reading.
- Track where every resolved field came from, including the defaults file and the override that won. Store origins in the source map, outside the canonical plan.
- Release a minimal `plan`. Compare two revisions of the resolved model under the same target settings. Report added, removed and modified DAGs and tasks, the origin of each change and the downstream tasks to review. Produce human-readable output and structured JSON, with a failing status for invalid input.
- Check the reader against dag-factory itself. For every supported fixture, the resolved model must match the DAGs that the pinned dag-factory release builds in a pinned Airflow environment, apart from values the reader deliberately keeps symbolic.
- Run the report on at least one real repository: a pilot's, or a public one until a pilot is available. Start the adoption corpus from those configurations.

**Exit criterion.** The v0.2 rows of the first acceptance scenario pass on the unmodified fixture. The reader agrees with dag-factory on every supported fixture. A team can run `plan` on its existing repository without converting a file or installing DagFoundry in Airflow.

### v0.3 · Reuse definitions across teams

- Introduce parameterized templates, explicit inheritance, profiles for development and production, typed variables, and an operation registry with stable names and versions.
- Define the lock manifest that pins each operation major version to an exact implementation and provider version.
- Reuse the v0.2 origin tracking for native layers. Document precedence, removal and list replacement rules, including the difference between an absent value and an explicit empty collection.
- Generate JSON Schema for editors and provide an initial `explain` command.
- Extend `plan` to the native format. Compare both revisions under the same profile.

**Exit criterion.** Two [instances](../examples/ingestion.yaml) share one [template](../examples/templates/database_ingestion.yaml). An edit to the shared template shows both instances in the plan, and an unrelated template edit leaves both plans unchanged.

### v0.4 · Make changes reviewable in pull requests

- Complete `plan` and `explain`. Include changes to defaults, dependencies, schedules, typed inputs, provider bindings and task deletion, with the reason for each change and its source.
- Add Markdown output suitable for pull requests alongside the human-readable and JSON formats.
- Redact fields that the operation catalog or project policy marks as sensitive, in every report format. Redaction ships with the pull-request output, not after it.
- Release Mermaid graphs, generated documentation and readable Python export.
- Validate exported Python in a clean target environment with an explicit runtime dependency list. Refuse to write a bundle when validation fails.

**Exit criterion.** Compilation is repeatable, unrelated formatting creates no behavioral diff, and both dynamic and exported DAGs produce equivalent supported graphs. A report built from a fixture with sensitive fields contains none of their values.

### v0.5 · Broaden Airflow coverage in increments

Deliver this milestone as a series of point releases, one construct at a time, in the order the pilot workloads need them.

- The constructs are nested TaskGroups, sensors, schedules and assets, callbacks, TaskFlow decorators, dynamic mapping with partial arguments, and provider adapters.
- Each increment ships the schema, the Airflow adapter, `plan` and export support, a golden fixture and a real Airflow integration check together.
- Model explicit control dependencies and output references separately. Qualify group IDs consistently and keep mapped expansion symbolic until execution.
- Build against the public Airflow 3 SDK and document supported combinations.
- Publish the support list with each release. Until a construct ships, reject it with a diagnostic at its original location.

**Exit criterion.** The support list covers every construct the pilot workloads use. For each listed construct, golden fixtures and real Airflow integration checks agree on DAG IDs, fully qualified task IDs, mapped inputs, graph edges and effective scheduling settings. Unlisted constructs are rejected with their original locations.

### v0.6 · Support production review and scale

- Introduce policy checks, operation allowlists, retry and timeout limits and approval rules for destructive changes.
- Index template and operation dependencies for incremental compilation. Invalidate changes to code, compiler version, configuration, profiles and provider locks.
- Produce CI examples and publish measured import and compilation benchmarks. Retain the last successful bundle if a new build fails.

**Exit criterion.** Clean and incremental builds agree byte for byte for the same deterministic inputs. A shared edit invalidates the right consumers and a failed build cannot replace a working deployment.

### v1.0 · Stable adoption

- Freeze the public schema and Python API with documented versioning and deprecation rules.
- Ship conversion for the supported dag-factory subset, built on the v0.2 reader. Include the incompatibility report, migration guide, parity checks and rollback instructions.
- Publish the tested Python, Airflow and provider matrix, examples, benchmark method, packaging documentation and release process.

**Exit criterion.** A team can migrate one workflow in isolation, verify behavior, and revert without running two schedulers for the same work. Every advertised feature has a test and example.

### Longer term

Evaluate a visual designer, GitHub integration, shared template catalog and optional AI-assisted authoring after the compiler and review format stabilize. All authoring tools should produce the same validated format. Keep orchestration, retries, task execution, persistence and run monitoring with Airflow. FlowMesh can remain a separate authoring or execution project. AirflowHub could host examples and learning materials separately.

## How to decide whether DagFoundry is better

Each dimension has a proposed target and a milestone from which it is reported. The targets are proposals until the first results exist.

| Dimension | Proposed measurement | Proposed target | Reported from |
| --- | --- | --- | --- |
| Diagnostics | Test misspellings, duplicate keys and IDs, incompatible operation arguments, and cycles. Verify stable error codes, source paths, positions and corrective guidance | Every case in the invalid-edit corpus returns the expected code and source location, with no derivative errors | v0.1 |
| Compatibility | Compare task and DAG identities, graph structure, schedules, time zones, catchup, retries, timeouts, templates, mappings and callable bindings. Record unsupported paths explicitly | Zero unexplained differences in the compared fields for supported fixtures | v0.2 for the reader, v0.5 for native constructs |
| Change accuracy | Compare expected versus reported changed DAGs, direct task changes and downstream review sets. Include edits with no semantic effect | On the seeded edit corpus: no missed direct change, no change reported for an edit with no semantic effect, and downstream review sets that match exactly | v0.2 |
| Performance | At 10, 100, 1,000 and 5,000 DAGs, measure cold and warm builds, full DAG imports, one-DAG import, peak memory and a single-template edit | No speedup target. In dynamic mode, each entry file imports within the target environment's `dagbag_import_timeout` at every fleet size, or the documentation states the size at which compiled mode is required | v0.6 |
| Reproducibility | Rebuild in a clean checkout with the same inputs and dependency pins. Compare canonical plans and artifact hashes | Identical canonical plans and artifact hashes | v0.4, and v0.6 for clean versus incremental builds |
| Adoption | Measure how many existing configurations convert without manual work and how many need a documented change | No threshold yet. Set the v1.0 threshold from the v0.2 corpus results | v0.2 |

Benchmark matched workloads on the same hardware with the same Airflow, Python and provider versions. Publish the fixtures, run counts, medians, tail latency and failures. Separate build time from Airflow import time and task runtime. No speedup has been established.

The import limit is `dagbag_import_timeout` in the `[core]` section, 30 seconds by default in the [Airflow 3.4.1 configuration reference](https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html). Measure against the value the target environment actually sets.

## Schema stability before 1.0

This is the proposed rule for schema changes while milestones are still landing.

- `version: 1` names the schema family. Before the 1.0 release it can change incompatibly between minor releases.
- Each breaking change gets a changelog entry and a diagnostic that names the old field and its replacement.
- `plan` builds the base and proposed revisions with the same compiler version, so a schema change never appears as a pipeline change.
- From 1.0, `version: 1` is frozen. A later breaking change requires `version: 2` and a documented deprecation period.

## Risks

| Risk | Response |
| --- | --- |
| The reader resolves a dag-factory configuration differently from dag-factory, so a plan is wrong | Check parity against the pinned dag-factory release from v0.2. Report unsupported constructs instead of guessing |
| Airflow 3 public interfaces change between releases | Use only the public SDK. Run the integration job for each supported release and publish the tested matrix |
| dag-factory adds its own validation or change review | Re-check the pinned comparison at each milestone. The read-only reader keeps DagFoundry useful alongside dag-factory. On 28 December 2026 two pull requests were open: [#904](https://github.com/astronomer/dag-factory/pull/904) makes `lint` check keys, types, operators, dependencies and cycles, and [#869](https://github.com/astronomer/dag-factory/pull/869) adds a `generate` command that writes static Python files. Neither describes a comparison of two revisions |
| Airflow's own YAML format becomes the usual choice for new YAML pipelines and loses its current limitations | Do not compete on the file format. Keep the product on offline checks, change review and task settings shared across files, which the format does not have. Re-check the format and the importer interface at each Airflow minor release, because both are experimental. See [Airflow's own YAML format](#airflows-own-yaml-format) |
| Versioned provider adapters cost more to maintain than expected | Keep the first-party set small and chosen from pilot workloads. Publish coverage per adapter and keep custom registration available |
| The coverage milestone grows without limit | Ship it in increments with a published support list and reject everything else explicitly |
| No pilot team is available | Use public dag-factory repositories for the corpus and state that the results come from public examples |

## Decisions made

| Decision | Decided | Result |
| --- | --- | --- |
| Project name | 27 December 2026 | **DagFoundry.** The package and CLI are `dagfoundry`, and diagnostics use the `DF` prefix. The project owns the [`dagfoundry` GitHub organization](https://github.com/dagfoundry). On that date PyPI had no project named `dagfoundry` or `dag-foundry`, and `dagfoundry` was unregistered under `.com`, `.org`, `.net`, `.dev`, `.io`, `.app` and `.ai`. A web search found no other product with the name. The PyPI project and domains are unclaimed, but nothing reserves them. No trademark search has been done |
| License | 27 December 2026 | **Apache 2.0**, declared as `Apache-2.0` in `pyproject.toml` with the full text in [LICENSE](../LICENSE). Keep the implementation independent and review attribution if reusing any upstream code |
| Repository layout | 27 December 2026 | Keep the compiler in `dagfoundry/dagfoundry`. Plan two separate repositories in the same GitHub organization, `dagfoundry/dagfoundry-plugins` for shared Airflow extensions and `dagfoundry/dagfoundry-container` for the ETL runtime. Each project versions and releases independently. See [repository boundaries](architecture.md#repository-boundaries). |
| First test matrix | 27 December 2026 | Offline tests run on **Python 3.11.18, 3.12.16, 3.13.18 and 3.14.10** without Airflow. Integration tests run on Linux with **Airflow 3.4.1 and Python 3.13.18**. 3.4 was the only supported Airflow 3 line on that date, and 3.13 is the default in its official image. Take the provider versions from the [Airflow 3.4.1 constraints for Python 3.13](https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.13.txt), which pin the standard provider to 1.22.1, the common SQL provider to 3.2.0, the HTTP provider to 6.4.1 and the Kubernetes provider to 12.0.0 |

## Decisions still open

| Decision | Needed by | Current proposal |
| --- | --- | --- |
| First-party provider adapters | After the v0.2 pilot results and before v0.5 | Choose from pilot workloads. Publish separate coverage for offline schema checks, real operator construction and export |
| Airflow 2 support | After 1.0 | Out of scope until then. Decide whether demand justifies a separate compatibility target |
| Loading through Airflow's Dag importer interface | Before the Python API freezes at v1.0 | Keep the Python entry file as the default while the interface is experimental. Add an importer as a second way to load, so a deployment needs no entry file. Its [error type](https://github.com/apache/airflow/blob/3.4.1/task-sdk/src/airflow/sdk/importers/base.py#L173-L200) has fields for a line, a column and a suggestion, which a diagnostic can fill. Each file extension goes to one importer. The DagFoundry importer passes a file with Airflow's `$schema` on to Airflow's own importer, so one bundle can hold both. **Built** for Airflow 3.4.1: see [Load the DAGs without a Python file](authoring.md#load-the-dags-without-a-python-file). An importer is bounded by `dag_file_processor_timeout`, not by `dagbag_import_timeout`, so the performance target above would name that limit for this mode |
| Airflow's own YAML as an output and an input | v0.4 for the output, with the export work. After the v0.2 reader for the input | Export a pipeline to Airflow's format when it uses only what the format supports, and refuse the rest with a diagnostic. Mark each templated value with `$t`, because the format treats every other value as literal. Read the format for `validate` and `plan` if pilot teams use it. Pin the `$schema` version, which is `2026-10-30` in Airflow 3.4.1 |
