---
myst:
  html_meta:
    description: "ray-doris dependency bounds, tested Python and Ray combinations, Datasink lifecycle compatibility, Doris 3.0.6.2 and 4.0.6 read/write coverage, Flight requirements, and limits."
---

(ray-doris-compatibility)=

# Compatibility

The package requires `ray[data]>=2.57.0`. Ray marks `ReadTask` as DeveloperAPI; CI checks selected releases and the latest stable release. Versions outside the matrix must satisfy the same Ray API contracts.

## Review the tested matrix

Continuous integration covers these combinations:

| Python | Ray | Verification |
| --- | --- | --- |
| 3.12 | 2.57.0 | Unit, documented ReadTask, and public Datasink contract tests |
| 3.12 | 2.58.0 | Unit, documented/public contracts, and previous-minor public contract regression |
| 3.12 | 2.59.0 | Unit, documented/public contracts, and required Doris 3.0.6.2/4.0.6 read/write integration tests |
| 3.12 | 2.60.0 | Unit, documented/public contracts, and required Doris 4.0.6 read/write integration tests |
| 3.13 | 2.59.0 | Unit, documented/public contracts, package installation, and import tests |

The optional distributed suite uses Python 3.12, Ray 2.59.0, and Doris 4.0.6. It runs one Ray head
with no scheduling CPUs, three one-CPU Ray workers, one Doris frontend, three Doris backends, and a
TLS and Flight ingress. The workflow is now aligned to Ray 2.59.0. Enterprise-candidate releases
require one successful full run on their exact commit; the standard release profile does not claim
that distributed evidence or stable/production readiness.
The enterprise-candidate profile uses the minimum-privilege MySQL reader; Flight remains an
experimental regression path.

Native V1 predicate filtering is enabled when the required public Ray interfaces are available. Public Dataset contract tests cover accepted
predicates, rejected residuals, source branches, projections, and limits. The expression classes
are DeveloperAPI alpha despite their public import path. The
[reading guide](user-guide/read-data.md#use-native-dataset-predicates) lists the supported subset.

## Understand the Doris target

The experimental `auto_native_read=True` optimization is a separate opt-in profile whose
eligibility uses structured metadata and public reader capabilities, without an exact
Doris/Ray patch whitelist. The Ray package requirement remains `>=2.57.0`.
Its real Doris integration baselines are 4.0.6 and 3.0.6.2 with Ray 2.59.0;
these are tested targets, not minimum Doris versions. It uses structured Doris metadata,
independent plain-Thrift HMS access and native Ray Parquet reads from HDFS/S3.
See [native reads](user-guide/native-read.md) for exact restrictions and
`tests/it-ledger.md` for recorded validation evidence. Unsupported native contexts
retain Doris reading. Known absent metadata interfaces try structured alternate sources;
authorization, connection and contradictory-result errors do not trigger that fallback.
External Catalog reads use one fully qualified Doris query
without internal tablet planning. These additional profiles require their own
validation; the default internal-table matrix does not certify them.
The native Parquet local-file contracts additionally pass on Ray 2.58.0 V1/V2.
This verifies public reader adaptation, projection and partition
synthesis; HDFS/S3 distributed integration remains on Ray 2.59.0.

The experimental REST catalog profile uses the `iceberg` extra, which requires
PyIceberg 0.10 or newer. Targeted tests on PyIceberg 0.12.0 with Ray 2.59.0 and
Doris 4.0.6 cover native S3 reads, snapshot preservation on retry, storage
authentication failure, and credentials issued by the catalog. See the native
read guide for tested Doris builds and storage cases.

The required read/write suite tests Doris 3.0.6.2 with Ray 2.59.0 and Doris 4.0.6 with
Ray 2.59.0 and 2.60.0. Both Doris versions run the complete suite, including MySQL, Flight SQL,
and Stream Load. The distributed suite uses Doris 4.0.6. Together, these suites verify these behaviors:

- Single-task MySQL query-result reads, including joins, aggregation and empty results.
- Internal-catalog table reads through MySQL and explicit Flight SQL.
- Column projection, trusted filters, empty results, and tablet planning.
- `BOOLEAN`, decimal, `LARGEINT`, JSON string, date, and microsecond timestamp conversion.
- Minimum table read privilege and distinct authentication or permission failures.
- Multiple Ray worker and Doris backend participation.
- Ray worker retry and Doris backend failure with replicated tablets.
- Native MySQL TLS and certificate-validated HTTPS through the test ingress.
- Environment-referenced credentials resolved independently on the driver and workers.
- Duplicate load, Unique upsert, Aggregate load, and Merge-on-Write partial-update Stream Load
  writes, including FE-to-BE redirect validation and Doris readback.
- A deterministic post-send Stream Load transport fault in a Ray write task, classified as
  ambiguous without replay.
- Ray Datasink `write_returns`, `WriteResult` accounting separation, empty Dataset behavior, and
  `min_rows_per_write` bundling target.

The suite doesn't verify every Doris release, storage model, deployment proxy, authentication
provider, or Flight TLS endpoint. It uses one logical FE hostname but doesn't certify Doris FE
leader election, quorum, multi-FE failover, or an external load balancer's backend policy.

## Review Python and Flight limits

The core package requires Python 3.12 or newer. Use a Python line that still receives upstream security fixes for production deployments.

Python 3.12 is covered by unit, public Datasink contract, base and Flight wheel installation,
dependency checks, import tests, and the required Doris integration suite.

Python 3.13 is covered by unit, public Datasink contract, package installation, and import tests.
The required Doris integration suite continues to use Python 3.12, so Python 3.13 is not a separate
real-Doris deployment certification.

Flight SQL requires the optional Arrow Database Connectivity (ADBC) Flight SQL dependency. Explicit Flight and TLS-required automatic Flight fail early when the dependency isn't available.

## Review the Ray API boundary

`ray-doris` uses Ray's documented Datasource extension interfaces and doesn't import `ray.data._internal` modules. Ray documents `ReadTask` as DeveloperAPI, not a minor-version-stable public API.

Automatic V1 column pruning is enabled when the required public Ray hooks and
block-selection interface are available. Otherwise use explicit `columns` to
prune scans. Native empty projections use the
documented `BlockAccessor` DeveloperAPI, whose compatibility is tested alongside
the datasource hooks. No private Ray module is imported.

Writes use the documented `Datasink` and `Dataset.write_datasink()` interfaces. In the supported
Ray window, `on_write_start(schema)` may receive the first bundle schema and does not run when
there is no input bundle. The first input bundle provides the schema, with worker validation.

The public contract tests also assert one-row task summaries in `write_returns`, the separation
between Doris counters and Ray `WriteResult.num_rows`/`size_bytes`, and the zero-bundle behavior of
`ray.data.range(0)` on the current generation.

The compatibility layer requires the `ReadTask` constructor to accept a schema, and the package dependency starts at Ray 2.57.0. It passes `per_task_row_limit` only when the installed constructor supports that argument.

Datasource construction also checks the installed Ray release before any Doris network request.
It checks that the installed version meets `>=2.57.0`, including PEP 440 version ordering.
The compatibility matrix identifies the releases covered by CI.

Advanced keyword support in `ray.data.read_datasource()` belongs to the installed Ray version. The convenience function exposes the cross-version arguments validated by this project: `concurrency`, `override_num_blocks`, and `ray_remote_args`.

## Review protocol coverage

MySQL is the production-candidate transport. Flight SQL and `auto` remain experimental because Doris documents Flight SQL as experimental and worker-local automatic selection can differ across heterogeneous environments.

The required integration suite uses the default frontend HTTP query-plan endpoint. The distributed
suite verifies certificate-validated HTTPS through a test listener because Doris 4.0.6 native
frontend HTTPS has a Jetty WebSocket startup regression in this topology.

The enterprise-candidate MySQL profile requires `password_env`, strict MySQL TLS, HTTPS query
planning with hostname verification, `on_query_plan_error="error"`, and explicit query-plan and
MySQL socket timeouts. The enterprise release profile requires a successful full slow manifest bound
to the exact release SHA and workflow run. The standard release profile may defer that evidence and
must state the resulting distributed-certification limitation.

Doris 4.0.6 advertises plaintext Flight `grpc` endpoints in the distributed suite. Flight stays on an isolated Compose network. The test doesn't establish a positive `grpc+tls` Doris server compatibility claim.
