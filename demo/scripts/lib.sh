#!/usr/bin/env bash
# Shared helpers for the demo scripts.
#
# Everything is narrated on purpose. The audience is an exec, so each step says what it is
# about to do, shows the real command, and then shows the real output. Nothing is faked and
# nothing is hidden -- if a step fails, it fails visibly.

set -uo pipefail

# --- context safety -------------------------------------------------------------------------
# Every kubectl call pins the kind context explicitly. Never rely on the active context: a
# laptop that also has EKS contexts configured is one `kubectl config use-context` away from
# running a demo against production.
KCTX="${DEMO_KUBE_CONTEXT:-kind-kind-cluster}"
NS="${DEMO_NAMESPACE:-nifi-demo}"

# podman may not be on PATH in a non-interactive shell (Homebrew/pkg installs land in
# /opt/podman/bin). Resolve it once so preflight checks do not silently mis-report.
PODMAN="$(command -v podman || echo /opt/podman/bin/podman)"

k() { kubectl --context "$KCTX" "$@"; }
kn() { kubectl --context "$KCTX" -n "$NS" "$@"; }

# --- presentation ---------------------------------------------------------------------------
if [[ -t 1 ]]; then
  B=$'\033[1m'; DIM=$'\033[2m'; G=$'\033[32m'; Y=$'\033[33m'; R=$'\033[31m'; C=$'\033[36m'; N=$'\033[0m'
else
  B=""; DIM=""; G=""; Y=""; R=""; C=""; N=""
fi

RULE="────────────────────────────────────────────────────────────────────────────"

banner() { printf '\n%s%s%s\n%s%s%s\n%s%s%s\n\n' "$C" "$RULE" "$N" "$B" "  $*" "$N" "$C" "$RULE" "$N"; }
step()   { printf '\n%s▶ %s%s\n' "$B" "$*" "$N"; }
note()   { printf '%s  %s%s\n' "$DIM" "$*" "$N"; }
ok()     { printf '%s  ✔ %s%s\n' "$G" "$*" "$N"; }
warn()   { printf '%s  ! %s%s\n' "$Y" "$*" "$N"; }
fail()   { printf '%s  ✘ %s%s\n' "$R" "$*" "$N"; }

# Show a command, then run it. The audience sees exactly what produced the output.
run() {
  printf '%s  $ %s%s\n' "$DIM" "$*" "$N"
  "$@"
}

# Pause between beats so the room can read the screen. DEMO_AUTO=1 runs unattended.
pause() {
  [[ "${DEMO_AUTO:-0}" == "1" ]] && { sleep "${1:-2}"; return; }
  printf '\n%s  [enter to continue]%s ' "$DIM" "$N"; read -r _
}

# --- MinIO helpers --------------------------------------------------------------------------
# Runs an `mc` command inside the cluster. MinIO is not exposed outside kind, and shelling in
# keeps the demo self-contained -- no port-forward to babysit on stage.
mc() {
  local name="mc-$RANDOM"
  kn run "$name" --rm -i --restart=Never --quiet \
    --image=docker.io/minio/mc:RELEASE.2025-04-16T18-13-26Z \
    --image-pull-policy=IfNotPresent \
    --env="AK=$(kn get secret minio-credentials -o jsonpath='{.data.accessKey}' | base64 -d)" \
    --env="SK=$(kn get secret minio-credentials -o jsonpath='{.data.secretKey}' | base64 -d)" \
    --command -- sh -c "
      until mc alias set demo http://minio:9000 \"\$AK\" \"\$SK\" >/dev/null 2>&1; do sleep 1; done
      $*" 2>/dev/null
}

bucket_count() { mc "mc ls demo/$1 2>/dev/null | wc -l" | tr -d ' \r'; }
bucket_ls()    { mc "mc ls demo/$1 || true"; }
seed_orders() {
  local n="${1:-5}" prefix="${2:-orders}"
  mc "mkdir -p /tmp/d && for i in \$(seq 1 $n); do printf 'order_id,customer,amount\n%d,ACME-%d,%d.00\n' \"\$i\" \"\$i\" \"\$((i*100))\" > /tmp/d/${prefix}-\$i.csv; done && mc cp --recursive /tmp/d/ demo/orders-raw/ >/dev/null && echo seeded $n"
}
clear_bucket() { mc "mc rm --recursive --force demo/$1 >/dev/null 2>&1 || true; echo cleared"; }

# --- NifiBatchJob helpers -------------------------------------------------------------------
# Poll until a run reaches a terminal state. Returns non-zero if it never does.
wait_terminal() {
  local name="$1" timeout="${2:-300}" waited=0
  while (( waited < timeout )); do
    local s
    s=$(kn get nifibatchjob "$name" -o jsonpath='{.status.state}' 2>/dev/null)
    case "$s" in
      Succeeded|Failed|Unknown) echo "$s"; return 0 ;;
    esac
    sleep 3; waited=$((waited+3))
  done
  echo "TIMEOUT"; return 1
}

# Live state table, refreshed in place. This is the visual for the scaling story.
watch_runs() {
  local selector="$1" seconds="${2:-60}" i=0
  while (( i < seconds )); do
    printf '\033[H\033[J'
    printf '%s%s%s\n' "$B" "  NifiBatchJob runs  (t+${i}s)" "$N"
    printf '%s%s%s\n' "$C" "$RULE" "$N"
    kn get nifibatchjob -l "$selector" \
      -o custom-columns=NAME:.metadata.name,STATE:.status.state,QUEUE:.status.queuePosition,JOB:.status.jobName \
      --no-headers 2>/dev/null | sort
    printf '\n%s  running=%s queued=%s succeeded=%s%s\n' "$DIM" \
      "$(kn get nifibatchjob -l "$selector" -o jsonpath='{.items[*].status.state}' 2>/dev/null | tr ' ' '\n' | grep -c Running)" \
      "$(kn get nifibatchjob -l "$selector" -o jsonpath='{.items[*].status.state}' 2>/dev/null | tr ' ' '\n' | grep -c Queued)" \
      "$(kn get nifibatchjob -l "$selector" -o jsonpath='{.items[*].status.state}' 2>/dev/null | tr ' ' '\n' | grep -c Succeeded)" "$N"
    sleep 2; i=$((i+2))
  done
}

require_setup() {
  if ! k get ns "$NS" >/dev/null 2>&1; then
    fail "namespace $NS not found -- run ./00-setup.sh first"; exit 1
  fi
  local ready
  ready=$(k -n "$NS" get deploy nifibatchjob-operator -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
  if [[ "${ready:-0}" -lt 1 ]]; then
    fail "the operator is not ready in-cluster -- run ./00-setup.sh first"
    note "check it with: kubectl --context $KCTX -n $NS get pods -l app=nifibatchjob-operator"
    exit 1
  fi
}

# Reads bucketId/flowId written by 00-setup.sh.
load_ids() {
  local f="${DEMO_STATE:-/tmp/nifi-demo-state.env}"
  [[ -f "$f" ]] || { fail "missing $f -- run ./00-setup.sh first"; exit 1; }
  # shellcheck disable=SC1090
  source "$f"
}
