# NifiBatchJob — Executive Demo

Runs NiFi dataflows as ephemeral batch jobs on Kubernetes. One pod per run, no NiFi cluster,
flows pulled by version from NiFi Registry, data in object storage.

Everything here has been rehearsed end to end against a local kind cluster. Nothing is
simulated: real MinIO, real NiFi Registry, real Stateless NiFi executing real S3 processors.

---

## Run order

```bash
cd demo/scripts

./00-setup.sh          # once, well before the demo (~5 min, idempotent)

./01-single-run.sh     # one job, end to end            ~1 min
./02-scale.sh          # 50 jobs, concurrency capping   ~3 min
./03-failure.sh        # failure handling               ~3 min
./04-scheduled.sh      # cron scheduling                ~5 min

./99-teardown.sh       # clean up
```

Each script pauses between beats so you can talk over it. Press enter to advance.
Set `DEMO_AUTO=1` to run unattended (useful for a dry run).

Optional second screen — the MinIO console, so the room can watch buckets fill:

```bash
kubectl --context kind-kind-cluster -n nifi-demo port-forward svc/minio 9001:9001
open http://127.0.0.1:9001      # nifidemo / nifidemo123
```

---

## What each script proves

### 01 — A single batch run
Input bucket has files. Submit ~20 lines of YAML. A pod appears, fetches a versioned flow from
NiFi Registry, processes the data into the output bucket, and terminates.

**Talking point:** no cluster was provisioned, no capacity sat idle between runs, and the
platform got an unambiguous success signal. That is the Spark-submit model, for NiFi.

### 02 — Scale without a stampede
50 runs submitted in one apply. Never more than 5 pods run at once; the rest sit in `Queued`
with a visible queue position, then drain.

**Talking point:** the naive approach — create N Jobs, let the scheduler cope — produces
autoscaler thrash and evictions at volume. Backpressure here is a first-class state, and the
cap is enforced per flow *and* operator-wide, so one noisy pipeline cannot starve the rest.

### 03 — Failure handling
A failing dataflow reports `Failed`. A run whose Job vanishes is never silently re-executed.
A misconfigured run fails in seconds instead of burning every retry and its full timeout.

**Talking point — the most important one in the deck:** Stateless NiFi's engine *exits 0 even
when the dataflow fails*. Anything trusting that exit code reports rolled-back runs as
successful. That is silent data loss on every failure. This runner detects it, and a standing
contract test guards the detection on every NiFi upgrade. That distinction is what separates a
demo from a platform.

### 04 — Scheduling
A cron schedule creating one addressable run per firing, with bounded history and a suspend
switch.

**Talking point:** "what happened on the 14th?" is a `kubectl` query, not an archaeology
project — and it needs no Airflow alongside it.

---

## What is actually running

| Component | Role |
|---|---|
| **MinIO** | Object storage standing in for S3. Buckets: `orders-raw`, `orders-processed`, `orders-quarantine`. |
| **NiFi Registry** 1.28.1 | Versioned flow store. Flow `orders-batch` is registered as version 1 — the artifact a run references, like a Spark JAR. |
| **Runner image** | `apache/nifi:1.28.1` + the Stateless engine, with NARs pre-expanded at build time. |
| **Operator** | The `NifiBatchJob` controller, running locally against kind, watching `nifi-demo`. |

The demo flow is `ListS3 → FetchS3Object → PutS3Object`, with every failure relationship routed
to a `failure` output port. S3 credentials arrive as NiFi parameters sourced from a Kubernetes
Secret — never written into a ConfigMap.

---

## Safety

Every `kubectl` call pins `--context kind-kind-cluster` explicitly, and the operator is given a
kubeconfig containing only the kind cluster. It cannot reach an EKS context even if the active
context changes mid-demo.

---

## Known caveats — read before presenting

**Do not demo `registryClientRef`.** On a cluster whose `nifiregistryclients` storage version is
`v2alpha1` (NiFiKop ≥ 1.17), a 1.16-based operator build destroys the `NifiRegistryClient` it is
trying to read: its inherited controller writes through the `v1` endpoint and structural pruning
silently drops `registryClientConfig`. Reproduced live. The demo uses `spec.flow.registryUrl`
directly, which sidesteps it. Fix is to rebase the operator onto 1.17.

**The runner must be NiFi 1.x.** The Stateless engine ships in the `apache/nifi` image for 1.x
only. For 2.x it is a separate assembly on Maven Central — see
`docs/stateless-nifi-1x-and-2x.md`.

**This is a POC, not production.** Still outstanding: controller-level test coverage, metrics,
a soak at production rate, and multi-replica leader election. Worth saying plainly if asked —
the engineering story is stronger for being honest about it.

---

## If something breaks on the day

```bash
# Is the cluster up?
kubectl --context kind-kind-cluster get nodes
podman start kind-cluster-control-plane      # if the node is stopped

# Is the operator running?
pgrep -fl 'nifikop-batch --'
tail -f /tmp/nifi-demo-operator.log

# Re-run setup -- it is idempotent
./00-setup.sh

# What is a run actually doing?
kubectl --context kind-kind-cluster -n nifi-demo get nifibatchjob
kubectl --context kind-kind-cluster -n nifi-demo logs job/<run-name>
```
