#!/usr/bin/env bash
#
# DEMO 0 -- Set up everything. Run once, well before the demo.
#
# Stands up MinIO (object storage), NiFi Registry (versioned flow store), registers the demo
# flow, and starts the operator. Idempotent: safe to re-run.
source "$(dirname "$0")/lib.sh"

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
STATE="${DEMO_STATE:-/tmp/nifi-demo-state.env}"
RUNNER_IMAGE="${DEMO_RUNNER_IMAGE:-localhost/nifi-stateless-runner:1.28.1-warm}"
OPERATOR_LOG="${DEMO_OPERATOR_LOG:-/tmp/nifi-demo-operator.log}"

banner "DEMO SETUP — MinIO, NiFi Registry, flow registration, operator"

# ---------------------------------------------------------------------------------------------
step "0/7  Preflight"
note "Context is pinned to '$KCTX' in lib.sh. Never the active context -- an EKS context one"
note "keystroke away is how a demo becomes an incident."
if ! k get nodes >/dev/null 2>&1; then
  fail "cannot reach the '$KCTX' cluster."
  note "If the kind node is stopped:  podman start kind-cluster-control-plane"
  exit 1
fi
ok "cluster reachable: $(k get nodes --no-headers | awk '{print $1" "$5}')"

if ! "$PODMAN" exec kind-cluster-control-plane crictl images 2>/dev/null | grep -q "nifi-stateless-runner"; then
  warn "could not confirm the runner image is in the kind node (podman: $PODMAN)."
  note "Build and load it:"
  note "  podman build -t $RUNNER_IMAGE $REPO_ROOT/docker/nifi-stateless-runner"
  note "  podman save -o /tmp/r.tar $RUNNER_IMAGE && kind load image-archive /tmp/r.tar --name kind-cluster"
  note "Continuing anyway -- if the image really is missing, run pods will show ErrImageNeverPull."
else
  ok "runner image present in the node"
fi

# ---------------------------------------------------------------------------------------------
step "1/7  CRDs"
# ALL of them, not just nifibatchjobs. The operator binary starts every nifikop controller, and
# each one's informer must sync against a CRD that exists. Install only the batch CRD on a fresh
# cluster and the manager dies ~2 minutes in with:
#   failed to wait for nificlustertask caches to sync: timed out waiting for cache to be synced
# It looks like a throughput problem -- runs stop being admitted -- but the operator is simply gone.
k apply -f "$REPO_ROOT/config/crd/bases/" >/dev/null
ok "all nifikop CRDs installed ($(ls "$REPO_ROOT/config/crd/bases/"*.yaml | wc -l | tr -d ' ') of them)"

# ---------------------------------------------------------------------------------------------
step "2/7  MinIO — the object store standing in for S3"
k apply -f "$REPO_ROOT/demo/manifests/00-minio.yaml" >/dev/null
note "waiting for MinIO to become ready..."
k -n "$NS" rollout status deploy/minio --timeout=300s >/dev/null 2>&1 && ok "MinIO ready" || { fail "MinIO did not become ready"; exit 1; }

# ---------------------------------------------------------------------------------------------
step "3/7  NiFi Registry — the versioned flow store"
k apply -f "$REPO_ROOT/demo/manifests/01-nifi-registry.yaml" >/dev/null 2>&1
note "waiting for NiFi Registry to become ready (first start takes ~60s)..."
k -n "$NS" rollout status deploy/nifi-registry --timeout=420s >/dev/null 2>&1 && ok "NiFi Registry ready" || { fail "Registry did not become ready"; exit 1; }

# ---------------------------------------------------------------------------------------------
step "4/7  Register the demo flow"
note "Port-forwarding the registry so we can call its REST API."
k -n "$NS" port-forward svc/nifi-registry 18080:18080 >/tmp/nifi-demo-pf.log 2>&1 &
PF_PID=$!
trap 'kill $PF_PID 2>/dev/null' EXIT
for _ in $(seq 1 60); do curl -sf http://127.0.0.1:18080/nifi-registry-api/buckets >/dev/null 2>&1 && break; sleep 2; done

EXISTING=$(curl -sf http://127.0.0.1:18080/nifi-registry-api/buckets 2>/dev/null \
  | python3 -c 'import sys,json;b=[x for x in json.load(sys.stdin) if x["name"]=="batch-flows"];print(b[0]["identifier"] if b else "")' 2>/dev/null)

if [[ -n "$EXISTING" ]]; then
  BUCKET="$EXISTING"
  FLOW=$(curl -sf "http://127.0.0.1:18080/nifi-registry-api/buckets/$BUCKET/flows" \
    | python3 -c 'import sys,json;f=[x for x in json.load(sys.stdin) if x["name"]=="orders-batch"];print(f[0]["identifier"] if f else "")')
  ok "flow already registered (bucket=$BUCKET flow=$FLOW)"
else
  BUCKET=$(curl -sf -X POST http://127.0.0.1:18080/nifi-registry-api/buckets \
    -H 'Content-Type: application/json' \
    -d '{"name":"batch-flows","description":"Versioned flows for NifiBatchJob"}' \
    | python3 -c 'import sys,json;print(json.load(sys.stdin)["identifier"])')
  FLOW=$(curl -sf -X POST "http://127.0.0.1:18080/nifi-registry-api/buckets/$BUCKET/flows" \
    -H 'Content-Type: application/json' \
    -d '{"name":"orders-batch","description":"Copy objects from orders-raw to orders-processed"}' \
    | python3 -c 'import sys,json;print(json.load(sys.stdin)["identifier"])')

  python3 "$REPO_ROOT/demo/flows/build-flow.py" none > /tmp/nifi-demo-flow.json
  python3 - "$BUCKET" "$FLOW" > /tmp/nifi-demo-snapshot.json <<'PY'
import json,sys
b,f=sys.argv[1],sys.argv[2]
flow=json.load(open('/tmp/nifi-demo-flow.json'))
json.dump({"snapshotMetadata":{"bucketIdentifier":b,"flowIdentifier":f,"version":1,
                               "comments":"demo v1","author":"demo"},
           "flowContents":flow["flowContents"],
           "parameterContexts":flow.get("parameterContexts",{}),
           "externalControllerServices":{}, "parameterProviders":{},
           "flowEncodingVersion":"1.0"}, sys.stdout)
PY
  curl -sf -X POST "http://127.0.0.1:18080/nifi-registry-api/buckets/$BUCKET/flows/$FLOW/versions" \
    -H 'Content-Type: application/json' --data-binary @/tmp/nifi-demo-snapshot.json >/dev/null
  ok "flow 'orders-batch' registered as version 1"
fi

cat > "$STATE" <<EOF
BUCKET_ID=$BUCKET
FLOW_ID=$FLOW
RUNNER_IMAGE=$RUNNER_IMAGE
EOF
ok "wrote $STATE"

# ---------------------------------------------------------------------------------------------
step "5/7  Secrets"
k -n "$NS" create secret generic nifi-batch-sensitive \
  --from-literal=key=demokey123456 --dry-run=client -o yaml | k apply -f - >/dev/null
ok "sensitive-properties key created"

# ---------------------------------------------------------------------------------------------
step "6/7  Template NifiBatchJob"
sed -e "s|__BUCKET_ID__|$BUCKET|" -e "s|__FLOW_ID__|$FLOW|" -e "s|__RUNNER_IMAGE__|$RUNNER_IMAGE|" \
  "$REPO_ROOT/demo/manifests/02-batchjob-registry.yaml" 2>/dev/null | k apply -f - >/dev/null 2>&1 \
  || k apply -f "$REPO_ROOT/demo/manifests/02-batchjob-registry.yaml" >/dev/null
ok "template job 'orders-batch-001' applied (the demos clone it)"

# ---------------------------------------------------------------------------------------------
step "7/7  Operator — deployed INTO the cluster"
# Deliberately in-cluster, not a local background process. A backgrounded process dies with the
# shell that started it, and a dead operator means every run sits in Pending with no visible
# cause -- the single most confusing way for this demo to fail.
if ! "$PODMAN" exec kind-cluster-control-plane crictl images 2>/dev/null | grep -q "nifikop-batch"; then
  note "operator image not in the node; building and loading it (~2 min)..."
  (cd "$REPO_ROOT" && "$PODMAN" build -t localhost/nifikop-batch:demo -f Dockerfile . >/tmp/nifi-demo-opbuild.log 2>&1) \
    || { fail "operator image build failed -- see /tmp/nifi-demo-opbuild.log"; exit 1; }
  "$PODMAN" save -o /tmp/nifi-demo-op.tar localhost/nifikop-batch:demo >/dev/null 2>&1
  kind load image-archive /tmp/nifi-demo-op.tar --name "${KCTX#kind-}" >/dev/null 2>&1
  rm -f /tmp/nifi-demo-op.tar
fi
k apply -f "$REPO_ROOT/demo/manifests/03-operator.yaml" >/dev/null
k -n "$NS" rollout status deploy/nifibatchjob-operator --timeout=180s >/dev/null 2>&1 \
  && ok "operator running in-cluster: $(k -n "$NS" get pods -l app=nifibatchjob-operator --no-headers | awk '{print $1" "$3}')" \
  || { fail "operator did not become ready"; k -n "$NS" logs -l app=nifibatchjob-operator --tail=20; exit 1; }

banner "SETUP COMPLETE"
cat <<EOF
  Registry bucket : $BUCKET
  Registry flow   : $FLOW
  Namespace       : $NS
  Operator        : kubectl --context $KCTX -n $NS logs -f deploy/nifibatchjob-operator

  Optional, for a visual during the demo -- the MinIO console:
    kubectl --context $KCTX -n $NS port-forward svc/minio 9001:9001
    open http://127.0.0.1:9001   (user: nifidemo  password: nifidemo123)

  Then run, in order:
    ./01-single-run.sh     one job, end to end
    ./02-scale.sh          50 jobs, concurrency capping and queueing
    ./03-failure.sh        failure handling and no double-execution
    ./04-scheduled.sh      cron scheduling  (takes ~4 minutes)
    ./99-teardown.sh       clean up
EOF
