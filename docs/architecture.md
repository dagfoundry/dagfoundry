# DagFoundry compiler architecture

[Project overview](../README.md) · [Comparison with dag-factory](comparison.md)

**Design proposal.** A developer should be able to inspect the exact graph a change would deploy, even on a machine without Airflow. The compiler resolves author input into a versioned, immutable pipeline model. The Airflow adapter constructs DAGs from that model. Airflow owns scheduling and execution.

## One model, several consumers

```mermaid
flowchart TD
    Y[YAML or JSON] --> P[Parse and retain locations]
    S[Python SDK] --> V[Validate input shape]
    P --> V
    V --> T[Resolve templates, defaults and profile]
    T --> O[Validate operation parameters and outputs]
    R[Versioned operation catalog] --> O
    O --> G[Resolve dependencies and check cycles]
    G --> I[Immutable pipeline model]
    I --> A[Airflow 3 adapter]
    I --> E[Python exporter]
    I --> D[Plan, diff and explain]
    I --> M[Mermaid and documentation]
    I --> Q[Policy checks]
    A --> B[Validate in target Airflow environment]
    E --> B
    Q --> H[Release checks]
    B --> H
```

The model is the contract between the compiler and each consumer. Both compilation modes use the same graph, defaults and operation versions. A failed validation can still produce diagnostics and a partial explanation for a developer. Only a successfully validated package is eligible for publication.

## Compilation sequence

| Step | Responsibility | Failure example |
| --- | --- | --- |
| 1. Discover and parse | Walk declared input roots in stable order. Retain file, line, column and logical path. Reject duplicate YAML and JSON mapping keys before converting to a dictionary. | Two declarations of `tasks.extract` in one mapping |
| 2. Check input shape | Use `version: 1` to select a schema. Check fields, types and required parameters. Keep operations and runtime values symbolic. | Misspelled `scheduel` |
| 3. Resolve configuration | Expand versioned templates. Apply the documented precedence for each layer and preserve the origin and override history of each resolved field. | A template inherits from itself |
| 4. Resolve operations | Resolve aliases against a pinned catalog and check parameters, port types and mapping support. | The producer has no output named `records` |
| 5. Resolve the graph | Index all task and group IDs first. Resolve forward references, validate group nesting, compute dependency edges and sort deterministically. | `extract → clean → extract` |
| 6. Freeze and inspect | Produce the canonical model and a separate source map. Evaluate project policies and compare the model to a baseline. | Two files resolve to the same deployed DAG ID |
| 7. Materialize | Use a target adapter to build a DAG or emit Python. Import the result under the pinned Airflow and provider versions. | A provider removed a constructor keyword |

Handle errors in independent pipelines together. Suppress derivative errors caused by a failed upstream definition. A diagnostic should include a stable code, severity, source range, pipeline or task path, explanation and a correction where possible. For duplicates, show both definitions. Names from separate template layers may intentionally override one another.

## Author input and graph semantics

```yaml
version: 1
pipeline:
  name: customer_pipeline
  schedule: "@daily"
  start_date: "2026-01-01"
  owner: data-engineering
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

Here `needs` imposes order only. It does not copy rows into the shell process. If the SQL writes a shared table, the transform must explicitly read that table.

A typed value such as `{from: extract}` or `{from: extract, output: records}` in a field that accepts one binds data and implies a dependency. For an operation that declares named outputs, validate that the producer declares that output and the consumer accepts its type. The compiler must never infer a data binding from an arbitrary string such as a query or file path.

- Retain both the ordering and data origins when two references imply the same edge. Emit one scheduling dependency.
- Use stable qualified IDs for nested groups. Resolve group boundaries before checking for cycles. Report the cycle path and the source of each participating edge.
- Break ties between ready tasks by stable ID. Preserve semantically ordered lists, including positional arguments.
- Keep runtime mapping expressions symbolic. For a mapped task, the plan can describe the producer and the mapping expression even when the execution-time task count is unknown.
- Transfer small serializable results with XCom. Represent large results with explicit references to shared artifacts or tables. Keep task-local file paths out of cross-worker contracts. See [Airflow XComs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html).

## Intermediate representation

The intermediate representation (IR) is a snapshot of resolved configuration. A simplified internal type sketch illustrates the boundary. Full models will also need schedules based on assets, groups, mapping expressions, callbacks, timeouts, time zones and richer retry policies.

```python
from __future__ import annotations
from dataclasses import dataclass
from typing import TypeAlias


@dataclass(frozen=True)
class OutputRef:
    producer: str
    output: str | None = None


@dataclass(frozen=True)
class ObjectValue:
    fields: tuple[tuple[str, Value], ...]


Value: TypeAlias = (
    str | int | float | bool | None | OutputRef | ObjectValue | tuple["Value", ...]
)


@dataclass(frozen=True)
class TaskSpec:
    task_id: str
    operation: str
    operation_version: str
    parameters: ObjectValue
    dependencies: tuple[str, ...]
    retries: int
    timeout_seconds: int | None


@dataclass(frozen=True)
class PipelineSpec:
    dag_id: str
    schedule: str | None
    tasks: tuple[TaskSpec, ...]
    tags: tuple[str, ...]
```

Freezing the outer dataclass alone leaves nested dictionaries mutable. Recursively convert objects into sorted tuples of unique field pairs and lists into ordered tuples. Preserve the distinction between empty objects and empty lists. Encode typed references with an explicit tag in the serialized model. Keep runtime object instances, credentials and Airflow imports outside the IR.

Store source locations and override chains separately, keyed by the pipeline, task and field path. A file rename can update that source map without generating a behavioral diff. For example, `explain` should identify the template that supplied a retry count, any profile override and the final value.

## Operations and adapters

A catalog entry describes the stable public contract of an operation. An adapter handles one target environment. For example, the proposed `sql.execute@1` operation can map a connection identifier and query field to the appropriate SQL provider operator.

| Catalog field | Purpose |
| --- | --- |
| Operation ID and version | Resolve a requested major version to one exact compatible implementation in a lock manifest. |
| Parameter schema | Define required fields, defaults, allowed types and template support. Generate editor completion from this schema. |
| Input and output contracts | Define port names, types, storage representation and support for runtime mapping. |
| Adapter and provider requirements | Identify the registered adapter, supported Airflow versions and tested provider constraints. |
| Operational behavior | Declare side effects, retry guidance, connection requirements and documentation. |

Read declarative catalog metadata during offline validation. Import provider classes and trusted custom adapters only during target verification or DAG creation. Use explicit registration for custom operators. The offline parser must avoid importing user callables or constructing user-defined Python objects. Unknown operations should generate actionable diagnostics.

The [dagfoundry-plugins proposal](../../dagfoundry-plugins/docs/dagfoundry-plugins.md) gives teams a shared Python package for reusable Airflow classes. A hand-written DAG can import those classes directly. DagFoundry adapters translate validated task and schedule definitions into calls to the same classes.

For container tasks, the compiler and operator pass the versioned operation ID. The [container dispatcher](../../dagfoundry-container/docs/dagfoundry-container.md#dynamic-module-loading) uses Python's `importlib` to load the selected handler and connector factories from the image's registry at execution time.

The Airflow adapter maps canonical task IDs, schedules, task groups and trigger rules to public Airflow APIs. Create tasks in stable order, resolve data references to upstream outputs, then bind remaining ordering edges. Use the [Airflow 3 public SDK](https://airflow.apache.org/docs/apache-airflow/stable/public-airflow-interface.html). Keep provider-specific behavior in individual adapters.

## Repository boundaries

The [DagFoundry organization](https://github.com/dagfoundry) will house three independently released projects. The two companion repositories are planned. Each project's design document lives in its own `docs/` folder. The links below assume the three project folders are side by side.

| GitHub repository | Owns | Release artifacts |
| --- | --- | --- |
| `dagfoundry/dagfoundry` | Compiler, CLI, Airflow adapters and verification of generated DAGs | Compiler package and CLI |
| `dagfoundry/dagfoundry-plugins` | [Shared Airflow components](../../dagfoundry-plugins/docs/dagfoundry-plugins.md), registration and operator integration tests | Python wheel, extension catalog and supported protocol versions |
| `dagfoundry/dagfoundry-container` | [ETL runtime](../../dagfoundry-container/docs/dagfoundry-container.md), connectors and the operation request and result schemas | Container image by digest, ETL schemas, operation catalog and compatibility fixtures |

Each repository owns its dependencies, CI, tags and release notes. A clean checkout builds using pinned artifacts, with no assumption about the location of another checkout. The compiler validates local copies of the catalogs offline. In compiler CI, only the Airflow integration job needs the plugins wheel and ETL image for end-to-end checks.

For a new operation, the container project publishes its schema and image together. The plugins project tests the operator against that release. The compiler project checks that a generated DAG behaves like the hand-written pilot. Record the tested versions, artifact hashes and image digest in the deployment manifest. Reuse compatible releases of unchanged projects. Reject incompatible combinations before deployment and keep the previous verified set for rollback.

## Deployment modes

| Mode | Build path | Good fit |
| --- | --- | --- |
| Dynamic | An Airflow entry file loads the DagFoundry model and constructs DAGs with the adapter. | Rapid iteration and teams comfortable installing DagFoundry in Airflow |
| Compiled | CI emits Python, a manifest and referenced resources. Import and verify the generated bundle before deployment. | Teams that require reviewable deployment artifacts and minimal work during DAG parsing |

Standalone Python export is feasible only for operations with complete native rendering support. Declare any required providers, custom callables and runtime dependencies in the manifest. Fail explicitly when a requested standalone export would still require a DagFoundry helper.

Keep DAG parsing deterministic. Resolve connection credentials during execution, defer Airflow variable lookups to runtime where supported and avoid network calls during imports. If an entry file produces multiple independent DAGs, use `get_parsing_context()` to select one DAG when requested and compile all on a full scan. Verify that selective and full builds agree. See [Airflow dynamic generation](https://airflow.apache.org/docs/apache-airflow/stable/howto/dynamic-dag-generation.html) and [Airflow best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html).

## Incremental builds and review

1. Index each pipeline's transitive inputs, including templates, defaults, profile settings, SQL files and other referenced resources. Track reverse links from an input to every affected pipeline.
2. Compute a build key using those inputs, schema and compiler versions, target settings, adapter catalog and locked provider versions. Exclude credentials and machine-specific absolute paths. A missing or incompatible cache entry triggers a rebuild.
3. Compare the resolved models against a baseline built for the same profile. Distinguish a direct task edit from downstream exposure. Include resource content changes even when a resource path is unchanged.
4. Mark removals, changed schedules, new dependencies and operator upgrades for explicit review. Re-run policy checks when policy definitions change, even if the DAG model is unchanged.
5. Stage the complete release with a manifest that lists DAG IDs, target versions, artifacts and fingerprints. Check that no stale files remain for deleted DAGs. Publish the verified bundle together and retain the prior bundle for rollback.

Measure full builds, one-template changes, clean imports and single-DAG imports at 10, 100, 1,000 and 5,000 DAGs. Record elapsed time, peak memory, environment and provider versions. Test that clean and incremental builds produce equivalent DAGs before drawing performance conclusions.

## Verification boundaries

| Check | Requires Airflow | Evidence |
| --- | --- | --- |
| Parser and schema | No | Duplicate keys, invalid field types, unresolved template parameters |
| Compiler and graph | No | Forward references, cycle paths, group boundaries, stable IDs, typed bindings |
| Policies and plan | No | Owner, approved operations, retry bounds, environment rules, protected removals |
| Adapter and provider | Yes | Real target imports, accepted arguments, task classes, rendered dependencies |
| Deployment and execution | Yes | Generated DAG discovery, schedules, mapping behavior and representative task runs in a controlled environment |

Express policies as versioned rules with stable IDs and clear warning or error levels. A report should distinguish static success from an unverified runtime target. During migration, compare the generated DAG's IDs, graph, scheduling, task arguments and execution behavior against the original DAG in matched environments.

## Proposed package layout

The following tree describes intended code organization. It is a design guide for implementation.

```text
dagfoundry/
├── pyproject.toml
├── README.md
├── LICENSE
├── src/
│   └── dagfoundry/
│       ├── __init__.py
│       ├── factory.py
│       ├── core/
│       │   ├── models.py
│       │   ├── graph.py
│       │   ├── exceptions.py
│       │   └── diagnostics.py
│       ├── parsers/
│       │   ├── yaml.py
│       │   └── json.py
│       ├── compiler/
│       │   ├── compiler.py
│       │   ├── resolver.py
│       │   ├── inheritance.py
│       │   ├── templates.py
│       │   └── planner.py
│       ├── validation/
│       │   ├── schema.py
│       │   ├── semantic.py
│       │   ├── dependencies.py
│       │   └── policies.py
│       ├── registry/
│       │   ├── operations.py
│       │   └── discovery.py
│       ├── airflow/
│       │   ├── builder.py
│       │   ├── operators.py
│       │   ├── taskgroups.py
│       │   ├── mapping.py
│       │   └── schedules.py
│       ├── exporters/
│       │   ├── python.py
│       │   ├── mermaid.py
│       │   └── documentation.py
│       ├── migration/
│       │   └── dagfactory.py
│       ├── testing/
│       └── cli/
├── schemas/
├── examples/
├── benchmarks/
├── tests/
└── docs/
```

## Technology choices and ownership

| Area | Proposed tools |
| --- | --- |
| Python | Python 3.11+, Pydantic v2 for input validation and frozen dataclasses for resolved models |
| Parsing | ruamel.yaml for YAML source locations, a duplicate-aware JSON reader and generated JSON Schema |
| Dependencies | Python graphlib with stable ordering and source-aware cycle diagnostics |
| Target | Apache Airflow 3.x first, with separately tested provider combinations |
| User interface | Typer and Rich, with structured output for automation |
| Generation | Python AST or controlled templates, Mermaid and Markdown |
| Testing | pytest and Hypothesis, separate offline and target integration jobs |
| Tooling | uv, Ruff, mypy, GitHub Actions and MkDocs Material |

Keep core imports independent of Airflow and FlowMesh. DagFoundry owns configuration, compilation, review and Airflow DAG generation. Apache Airflow owns scheduling, task execution, retries and run history. FlowMesh retains its own plugin SDK, independent runner, checkpoints and Studio. A future Studio exporter could emit the documented DagFoundry format and run the same offline validator. Supporting that bridge requires no shared runtime or database.
