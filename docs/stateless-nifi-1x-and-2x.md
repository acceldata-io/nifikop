# Running NiFi Dataflows as Stateless Batch Jobs — NiFi 1.x and 2.x

Every claim in this document was verified by execution against `apache/nifi:1.28.1`,
`apache/nifi:2.0.0`, `apache/nifi:2.5.0`, `apache/nifi:2.7.2`, and
`nifi-stateless-assembly:2.7.0`, on Kubernetes v1.35. Measurements are from those runs.

---

## 1. First, a distinction that decides your architecture

NiFi 2.x uses the word "stateless" for **two different things**. Choosing the wrong one is the
most common and most expensive mistake here.

### Stateless Execution Engine — a setting on a Process Group

This is the feature described in the NiFi user guide under *Stateless Execution Engine*. It is
a property on a Process Group, set in the UI (Process Group → Configure → General → Execution
Engine), and it changes how that group is scheduled: transactional boundaries, failure ports,
single-source/single-destination design rules, no processor-internal state.

**It runs inside a live NiFi cluster.** The cluster stays up. Nothing is ephemeral. You get
stateless *semantics* for part of a long-running flow.

Use it when you want exactly-once-ish transactional behaviour for a sub-flow in a NiFi cluster
you are already running.

### Stateless runtime — a standalone process that runs once and exits

A separate JVM that loads one dataflow, runs it, and terminates with an exit status. No UI, no
web server, no Zookeeper, no clustering, no repositories on disk.

**This is the batch job model** — the NiFi equivalent of `spark-submit`. It is what you want
for scheduled or on-demand pipelines on Kubernetes, one Pod per run.

The rest of this document is about the standalone runtime.

---

## 2. Where the engine actually ships

This is the crux, and it is not documented anywhere obvious.

| | NiFi 1.x | NiFi 2.x |
|---|---|---|
| In `apache/nifi` Docker image? | **Yes** | **No** |
| Artifacts in image | `nifi-stateless-bootstrap`, `nifi-stateless-nar`, `nifi-stateless-processor-nar` | `nifi-stateless-api` only — an interface with no implementation |
| `nifi.sh stateless` subcommand | **Yes** | **No** (absent from the usage string) |
| Standalone assembly | n/a (bundled) | **Yes** — `nifi-stateless-assembly-<v>-bin.zip` |
| Published to Apache dist site | n/a | **No** (404) |
| Published to **Maven Central** | n/a | **Yes** |

Verified across every 2.x release by reading upstream `nifi-assembly/pom.xml`:

| Release | Stateless artifacts in the server assembly |
|---|---|
| 1.28.1 | `nifi-stateless-bootstrap`, `nifi-stateless-nar`, `nifi-stateless-processor-nar` |
| 2.0.0 → 2.7.0 | `nifi-stateless-api` only |

**Conclusion:** you cannot build a 2.x stateless runner `FROM apache/nifi:2.x`. You build it
from the assembly on Maven Central. Both paths work; they just start from different artifacts.

> Beware of guides claiming `./bin/nifi.sh stateless RunFromStatelessProperties <file>` works on
> 2.x. That subcommand does not exist in any NiFi version — a filesystem-wide search of
> `apache/nifi:2.0.0` and `2.7.2` returns nothing. `RunFromRegistry Once --file` was the
> NiFi 1.10–1.12 prototype and is also gone.

---

## 3. Solution A — NiFi 1.x runner

The engine is already in the image. Invoke the bootstrap class directly (see §5 for why not
`nifi.sh`).

```dockerfile
FROM apache/nifi:1.28.1
USER root
RUN apt-get update && apt-get install -y --no-install-recommends gettext-base \
 && rm -rf /var/lib/apt/lists/*
# Pre-expand NARs at build time — see §5. Costs ~1.4 GB, saves ~68 s per run.
COPY warmup-flow.json /opt/nifi/stateless/warmup-flow.json
RUN java -cp "/opt/nifi/nifi-current/lib/*:/opt/nifi/nifi-current/conf" \
      org.apache.nifi.stateless.bootstrap.RunStatelessFlow \
      -e /tmp/warmup-engine.properties -f /tmp/warmup-flow.properties
USER nifi
```

Run command:

```
java -Dlogback.configurationFile=$NIFI_HOME/conf/stateless-logback.xml \
     -cp "$NIFI_HOME/lib/*:$NIFI_HOME/conf" \
     $STATELESS_JAVA_OPTS \
     org.apache.nifi.stateless.bootstrap.RunStatelessFlow \
     -e engine.properties -f flow.properties [-p "Context:Param=value"]
```

---

## 4. Solution B — NiFi 2.x runner

Build from the Maven Central assembly on a JRE 21 base. The assembly is ~38 MB and ships **no
processor NARs**, so you add only what your flows use.

```dockerfile
FROM eclipse-temurin:21-jre AS fetch
ARG V=2.7.0
ARG MVN=https://repo1.maven.org/maven2/org/apache/nifi
ARG NARS="nifi-standard-nar nifi-standard-shared-nar nifi-standard-services-api-nar"
RUN apt-get update && apt-get install -y --no-install-recommends curl unzip \
 && curl -fsSL -o /tmp/s.zip "$MVN/nifi-stateless-assembly/$V/nifi-stateless-assembly-$V-bin.zip" \
 && unzip -q /tmp/s.zip -d /opt && mv /opt/nifi-stateless-$V /opt/nifi-stateless \
 && for n in $NARS; do curl -fsSL -o /opt/nifi-stateless/extensions/$n-$V.nar "$MVN/$n/$V/$n-$V.nar"; done

FROM eclipse-temurin:21-jre
COPY --from=fetch /opt/nifi-stateless /opt/nifi-stateless
# ... pre-expand NARs, then the same RunStatelessFlow invocation as 1.x
```

The engine class, arguments, and properties are **identical** to 1.x. Only `ENGINE_HOME`
changes — so one entrypoint script serves both images.

**2.x-specific gotcha: NAR dependency chains.** Because you hand-pick NARs, you must satisfy
their dependencies yourself. `nifi-standard-nar` requires `nifi-standard-shared-nar`; omitting
it fails the run with:

```
Unable to resolve required dependency 'nifi-standard-shared-nar'. Skipping NAR ...
IOException: After loading downloaded bundles, 1 bundles were skipped
```

Add NARs until the graph resolves. The assembly *can* download them from Maven Central at run
time via `nifi.stateless.extension.client.mvn-central.*`, but do not rely on that — it makes
every batch run depend on outbound internet and is impossible air-gapped.

---

## 5. Two traps that apply to BOTH version lines

### The engine lies about failure in its exit code

`RunStatelessFlow` **exits 0 when the dataflow fails.** A FlowFile reaching a failure port
rolls the session back and logs `FailurePortEncounteredException` at ERROR — and the process
still returns 0. Measured directly:

```
FailurePortEncounteredException: FlowFile was transferred to Port failure
########## JAVA EXIT CODE = 0 ##########
```

`bin/nifi.sh stateless` (1.x) and `bin/nifi-stateless.sh` (2.x) are worse: both assign the
child's status to `EXIT_STATUS` and **return without ever exiting with it**, so they report
success even if the JVM dies.

**Any orchestration that trusts the exit code will report rolled-back runs as successful.**
That is silent data loss on every failure.

Mitigation, in order of preference:

1. **Best:** a ~100-line `main` built against `nifi-stateless-api` that inspects the dataflow
   result and exits accordingly.
2. **Workable:** invoke the bootstrap class directly (never the shell wrapper) *and* scan the
   engine log for `FailurePortEncounteredException|Failed to execute dataflow|Failed to trigger`.
   This couples you to NiFi's log wording — **guard it with an automated test that must run on
   every NiFi upgrade.**

### NAR expansion dominates cold start

Unpacking NAR archives happens before any data moves. Pre-expand at build time.

| | 1.x cold | 1.x pre-warmed | 2.x pre-warmed |
|---|---|---|---|
| `Unpacked NAR files in` | **68,485 ms** | **94–107 ms** | **13 ms** |
| Total run wall-clock | ~69 s | ~6 s | ~6 s |

Also set the JVM options variable the engine actually reads: **`STATELESS_JAVA_OPTS`**, not
`JAVA_OPTS`. Left unset, the shell wrapper defaults it to a hard-coded `-Xms1024m -Xmx1024m`,
so a 4 GiB container still OOMs at 1 GiB of heap. Use `-XX:MaxRAMPercentage=75.0`.

---

## 6. Which line to choose

| | 1.x runner | 2.x runner |
|---|---|---|
| Base | `apache/nifi:1.28.1` | `eclipse-temurin:21-jre` + assembly |
| **Image size** | 3.16 GB | **730 MB** |
| Warm NAR unpack | 94 ms | **13 ms** |
| NARs included | all 129 | only what you add |
| Java | 11 | **21** |
| Setup effort | lower (engine bundled) | one extra fetch step |

**Recommendation:** the 2.x runner is the better engineering choice — 4× smaller, faster, on a
supported Java, and you control the NAR surface (smaller attack surface, faster pulls).

Choose 1.x if your authoring cluster is 1.x and your flows use 1.x-only components. Flow
definitions carry processor bundle *versions*, so a flow authored on 1.28.1 must have those
coordinates updated to run on a 2.7.0 runner — plan a porting pass, not a lift-and-shift.

---

## 7. Verified evidence

Runner contract, both images, all checks passing:

```
runner contract test against localhost/nifi-stateless-runner:1.28.1-warm
PASS  success exits 0                            exit=0
PASS  failure port exits 1                       exit=1
PASS  missing flow definition exits 1            exit=1
PASS  unreadable flow template exits 3           exit=3
PASS  NARs pre-expanded (warm image)             94ms

runner contract test against localhost/nifi-stateless-runner:2.7.0
PASS  success exits 0                            exit=0
PASS  failure port exits 1                       exit=1
PASS  missing flow definition exits 1            exit=1
PASS  unreadable flow template exits 3           exit=3
PASS  NARs pre-expanded (warm image)             13ms
```

End-to-end on Kubernetes v1.35, driven by the `NifiBatchJob` controller:

```
e2e-ok     Succeeded   18:55:35 → 18:55:46   (11s)
e2e-fail   Failed      18:55:35 → 18:55:46   (11s)   failure port correctly reported
```

Reference implementation: `docker/nifi-stateless-runner/` — `Dockerfile` (1.x),
`Dockerfile.nifi2` (2.x), a shared `entrypoint.sh`, and `contract-test.sh`.

---

## 8. Constraints on the flows themselves

Independent of version line, a stateless dataflow cannot use:

- primary-node-only scheduling, load-balanced connections, or cluster-receiver site-to-site;
- **processor internal state** — it is in-memory and discarded every run. Pass watermarks in as
  parameters instead, which makes runs reproducible;
- FlowFile content larger than heap, unless a disk-backed content repository is configured.

Design each flow with a single source at the top and explicit success/failure output ports.

**Assess this first.** If a significant share of your flows cannot meet these constraints, the
stateless model is the wrong tool for them regardless of which version line you pick.
