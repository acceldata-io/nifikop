---
id: 10_nifi_batch_job
title: NiFi Batch Job
sidebar_label: NiFi Batch Job
---

`NifiBatchJob` runs a versioned dataflow as an ephemeral batch job and then disappears —
the Spark-submit model, applied to NiFi.

It does **not** create a NiFi cluster. Each run is a single Kubernetes `Job` executing the
[Stateless NiFi](https://github.com/apache/nifi/blob/main/nifi-stateless/nifi-stateless-assembly/README.md)
engine: one JVM, no Zookeeper, no repositories on disk, no UI. The engine loads the flow,
runs it, and exits with a status code. That exit code is what makes a NiFi flow behave like
a batch job at all — NiFi's normal runtime has no concept of "done".

Because runs never touch a `NifiCluster`, the batch plane is fully isolated from the rest of
the operator. Thousands of runs a day place no load on the cluster reconciler.

## One-shot run

```yaml
apiVersion: nifi.konpyutaika.com/v1
kind: NifiBatchJob
metadata:
  name: ingest-orders-20260802-p07
  namespace: nifi
spec:
  flow:
    registryClientRef:
      name: prod-registry
    bucketId: 6d5f9c1e-3b7a-4f28-9c31-0a1b2c3d4e5f
    flowId: 9a1c8e2d-7f45-4b90-83ad-1e2f3a4b5c6d
    flowVersion: 3
  parameters:
    - name: run_date
      context: BatchContext
      value: "2026-08-02"
    - name: warehouse_password
      context: BatchContext
      valueFrom:
        secretKeyRef:
          name: warehouse-credentials
          key: password
  engine:
    image: your-registry/nifi-stateless-runner:1.28.1
    failurePortNames: [failure]
    contentRepositoryStorage: 20Gi
  runPolicy:
    backoffLimit: 2
    activeDeadlineSeconds: 7200
    ttlSecondsAfterFinished: 3600
    maxConcurrentRuns: 4
```

## Recurring runs

Setting `spec.schedule` turns the resource into a scheduler. It creates a child
`NifiBatchJob` per firing and never executes a dataflow itself, so every run stays an
individually inspectable API object:

```bash
kubectl get nifibatchjobs -l nifi.konpyutaika.com/batch-schedule=nightly-orders-rollup
```

```yaml
spec:
  schedule:
    cron: "0 2 * * *"
    timeZone: Asia/Kolkata
    concurrencyPolicy: Forbid       # Allow | Forbid | Replace
    startingDeadlineSeconds: 3600
    successfulRunsHistoryLimit: 3
    failedRunsHistoryLimit: 5
    suspend: false
```

`concurrencyPolicy` defaults to `Forbid`: an overrunning run delays its successor rather
than doubling it. `startingDeadlineSeconds` is what stops an operator outage from being
followed by a stampede of catch-up runs — firings older than the deadline are skipped.

## States

| State | Meaning |
|---|---|
| `Pending` | Accepted, not yet evaluated by the concurrency gate |
| `Queued` | Held back by a concurrency cap. Normal backpressure, not a failure |
| `Running` | The underlying `Job` is executing |
| `Succeeded` | The dataflow completed and the runner exited zero |
| `Failed` | Retries exhausted, deadline hit, or data reached a failure port |
| `Scheduling` | The resource owns a cron schedule and creates child runs |

## Concurrency control

Two caps apply, and a run must clear both:

- **Per flow** — `spec.runPolicy.maxConcurrentRuns`.
- **Operator-wide** — `BATCH_JOB_MAX_CONCURRENT_RUNS` (default `50`).

Runs over a cap sit in `Queued` with `status.queuePosition` set, so a platform UI can show
queue depth. Holding runs back is far cheaper than recovering from an overloaded cluster: a
burst admitted all at once turns into autoscaler thrash, image-pull storms and evictions.

> The gate is process-local. **Enable leader election** if you run more than one operator
> replica, or each replica will enforce the cap independently.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `BATCH_JOB_REQUEUE_INTERVAL` | `10` | Poll interval, in seconds |
| `BATCH_JOB_MAX_CONCURRENT_RECONCILES` | `10` | Controller worker count |
| `BATCH_JOB_MAX_CONCURRENT_RUNS` | `50` | Operator-wide cap on running runs |

The reconcile concurrency is deliberately higher than the other controllers, which use the
controller-runtime default of one worker. A single worker is fine for a handful of
long-lived clusters, but it serialises thousands of short-lived runs behind each other.

## Handling of sensitive parameters

A parameter with an inline `value` is rendered into a ConfigMap. A parameter with
`valueFrom` never is: the operator emits a `${NIFI_PARAM_n}` placeholder into the ConfigMap
and injects the value as an environment variable, which the runner expands into the dataflow
configuration at start-up. Secret material therefore never lands in an object readable by
anyone with namespace read access.

## Runner image

:::danger The engine does not report failure through its exit code
`RunStatelessFlow` exits **0 even when the dataflow fails**. A FlowFile reaching a failure
port rolls the session back and logs `FailurePortEncounteredException` at ERROR — and the
process still returns 0. Invoking it through `bin/nifi.sh stateless` is worse still: that
script assigns the child status to a variable and returns without ever exiting with it, so it
reports success even if the JVM dies.

Both were measured directly against `apache/nifi:1.28.1`. A runner that trusts the exit code
reports rolled-back runs as `Succeeded`, which is silent data loss.

The supplied runner therefore (a) invokes the engine class directly rather than via `nifi.sh`,
so a dying JVM is caught, and (b) scans the engine log for failure markers. That second part
couples the runner to NiFi's log wording and **must be re-verified on every NiFi upgrade**. For
a high-assurance deployment, replace the log scan with a small custom `main` built against
`nifi-stateless-api` that inspects the dataflow result and exits accordingly.
:::

### NiFi version

The runner **must** be built on **NiFi 1.x**. The Stateless engine
(`nifi-stateless-bootstrap`, the stateless NARs, and the `nifi.sh stateless` subcommand) is
present in the `apache/nifi` image for 1.x only. The 2.x image ships just
`nifi-stateless-api` — an interface with no engine behind it — and no stateless subcommand, so
a 2.x-based runner cannot start. `nifi-stateless-assembly` still exists in the 2.x source tree
but is neither built into the image nor published to the Apache distribution site.

### NAR pre-expansion is mandatory, not an optimisation

Measured on `apache/nifi:1.28.1`:

| | Cold image | Pre-warmed image |
|---|---|---|
| `Unpacked NAR files in` | **68,485 ms** | **107 ms** |
| Total run wall-clock | ~69 s | **~6 s** |

The Dockerfile bakes the expansion into a layer. It costs ~1.4 GB of image size — a one-time
per-node pull in exchange for removing a minute of latency from *every single run*.

`spec.engine.image` must honour the contract in `docker/nifi-stateless-runner`:

- Reads the operator-rendered configuration from `NIFI_BATCH_FLOW_TEMPLATE`, expanding
  `NIFI_PARAM_*` placeholders.
- Exports `NIFI_BATCH_JAVA_OPTIONS` as **`STATELESS_JAVA_OPTS`**. `nifi.sh stateless` reads
  that variable and ignores `JAVA_OPTS` entirely; left unset it defaults to a hard-coded
  `-Xms1024m -Xmx1024m`, so a 4Gi pod would still OOM at 1Gi of heap. The operator's default
  options include `-XX:MaxRAMPercentage=75.0` for this reason.
- Exits `0` on success, `1` on dataflow failure, `3` on configuration error. Exit code `3`
  fails the Job immediately via `podFailurePolicy` instead of consuming retries.

Pre-expanding the NAR bundles into the image (see the Dockerfile) is the single biggest
start-up win — on a 90-second run it is a large fraction of total wall-clock time.

## Registry client compatibility

`registryClientRef` resolves the registry URL across NiFiKop versions, because the field moved:

| NiFiKop | Storage version | Where the URL lives |
|---|---|---|
| ≤ 1.16 | `v1` | `spec.uri` |
| ≥ 1.17 | `v2alpha1` | `spec.registryClientConfig.uri` |

The controller reads the `NifiRegistryClient` as an unstructured object, trying `v2alpha1`
before `v1`, and accepts either location. A typed `v1` read is *not* sufficient: the
`NifiRegistryClient` CRD declares `conversion.strategy: None`, so each served version is only
a differently pruned view of the same stored bytes. On a 1.17 cluster a `v1` read returns an
object with **no URL at all and no error**.

:::danger Do not run a ≤1.16 operator against ≥1.17 CRDs
The same pruning makes *writes* destructive. Any write through the `v1` endpoint — including
the ordinary reconcile of the `NifiRegistryClient` controller — round-trips the object through
the `v1` schema and **permanently deletes** `registryClientConfig`, `githubConfig`,
`gitlabConfig` and `type` from the stored object.

This affects the operator as a whole, not just batch jobs. Keep the operator build and the
installed CRDs on the same major version. If you must mix them, set `spec.flow.registryUrl`
directly on the `NifiBatchJob` and do not rely on `registryClientRef`.
:::

## Constraints

Stateless NiFi is not the full NiFi runtime. Before porting a flow, check that it does not
rely on:

- primary-node-only scheduling, load-balanced connections, or cluster-receiver site-to-site;
- **processor state** — it is in-memory and discarded. Pass watermarks in as parameters
  instead, which makes runs reproducible anyway;
- FlowFile content larger than heap, unless `engine.contentRepositoryStorage` is set.

The flow also needs a clear source-at-the-top shape and explicit success/failure output
ports.

## Operational notes

- **Always pin `flowVersion`.** Resolving "latest" at run time means a registry commit
  silently changes what every queued run does.
- **Partition large workloads at submit time**, one `NifiBatchJob` per partition, passing the
  partition key as a parameter. Small independent runs retry independently and scale
  horizontally — the same reason Spark splits a job into tasks.
- **Make sinks idempotent.** A failure port rolls the session back to the source, but a
  retried Job re-runs the whole flow. Write to a staging location and commit atomically.
- **Keep `ttlSecondsAfterFinished` set.** Finished Jobs that linger will bloat etcd.
- If a run's `Job` disappears while active, the run is marked `Failed` rather than
  recreated. Silently re-executing a batch job is the one outcome a data pipeline cannot
  tolerate.
