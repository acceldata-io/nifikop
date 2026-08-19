#!/usr/bin/env bash
# DEMO 99 -- Tear everything down.
source "$(dirname "$0")/lib.sh"
banner "TEARDOWN"
step "Stopping the operator"
note "The operator runs in-cluster, so deleting the namespace removes it."
pkill -f 'nifikop-batch --' 2>/dev/null && note "also stopped a stale local operator process" || true
pkill -f 'port-forward svc/nifi-registry' 2>/dev/null || true
pkill -f 'port-forward svc/minio' 2>/dev/null || true
step "Deleting the demo namespace"
run k delete ns "$NS" --wait=false
note "The NifiBatchJob CRD is left installed. Remove it with:"
note "  kubectl --context $KCTX delete crd nifibatchjobs.nifi.konpyutaika.com"
rm -f /tmp/nifi-demo-state.env /tmp/nifi-demo-*.json /tmp/nifi-demo-kubeconfig.yaml 2>/dev/null
ok "done"
