#!/usr/bin/env bash
#
# DEMO 2 -- Scale, and what stops it becoming a stampede.
#
# The story an exec cares about: we can run thousands of these a day, and the platform stays in
# control. Submitting 50 jobs at once does NOT create 50 pods at once -- the operator admits a
# bounded number and holds the rest in a Queued state with a visible position.
source "$(dirname "$0")/lib.sh"
require_setup

COUNT="${DEMO_SCALE_COUNT:-50}"
CAP="${DEMO_SCALE_CAP:-5}"

banner "DEMO 2 — $COUNT jobs submitted at once, $CAP allowed to run"

cat <<EOF
  The naive way to run batch on Kubernetes is to create N Jobs and let the
  scheduler sort it out. At volume that produces autoscaler thrash, image-pull
  storms and evicted pods -- the cluster spends its time recovering instead of
  working.

  This operator caps concurrency instead. Excess runs sit in ${B}Queued${N} with a
  queue position. Backpressure is a first-class state, not a failure.

  We will submit ${B}$COUNT${N} runs of the same flow with maxConcurrentRuns=${B}$CAP${N}.

EOF
pause

# ---------------------------------------------------------------------------------------------
step "PREPARE"
clear_bucket orders-processed >/dev/null
clear_bucket orders-raw >/dev/null
seed_orders 3 orders >/dev/null
kn delete nifibatchjob -l demo=scale --wait=false >/dev/null 2>&1
sleep 2
ok "input seeded, previous scale runs cleared"

# ---------------------------------------------------------------------------------------------
step "SUBMIT — $COUNT runs, all at once"
note "All share one flowId, so they share a concurrency pool. maxConcurrentRuns=$CAP."

# Write the template to a file rather than interpolating it into a heredoc. An unquoted
# heredoc re-expands anything that looks like a shell variable, which silently mangles JSON.
kn get nifibatchjob orders-batch-001 -o json > /tmp/nifi-demo-template.json
DEMO_NS="$NS" DEMO_COUNT="$COUNT" DEMO_CAP="$CAP" python3 - > /tmp/nifi-demo-scale.json <<'PY'
import json, os, sys
count = int(os.environ["DEMO_COUNT"]); cap = int(os.environ["DEMO_CAP"]); ns = os.environ["DEMO_NS"]
tpl = json.load(open("/tmp/nifi-demo-template.json"))
items = []
for i in range(1, count + 1):
    d = json.loads(json.dumps(tpl))
    d["metadata"] = {"name": f"scale-{i:03d}", "namespace": ns, "labels": {"demo": "scale"}}
    d.pop("status", None)
    d["spec"].setdefault("runPolicy", {})["maxConcurrentRuns"] = cap
    items.append(d)
json.dump({"apiVersion": "v1", "kind": "List", "items": items}, sys.stdout)
PY
if [[ ! -s /tmp/nifi-demo-scale.json ]]; then fail "failed to generate the run manifests"; exit 1; fi

START=$(date +%s)
k apply -f /tmp/nifi-demo-scale.json >/dev/null
ok "$COUNT runs submitted in one apply"
pause 1

# ---------------------------------------------------------------------------------------------
step "WATCH — the cap holding"
note "Refreshing live. Watch Running stay at or below $CAP while the rest queue."
# Loop until every run is done rather than for a fixed number of ticks. With N runs at a cap
# of C and roughly 12s per run, the floor is (N/C)*12 seconds -- a fixed loop ends mid-demo on
# a half-finished number, which reads as a failure even though it is not.
sleep 4
DEADLINE=$(( $(date +%s) + ${DEMO_SCALE_TIMEOUT:-600} ))
while (( $(date +%s) < DEADLINE )); do
  printf '\033[H\033[J'
  printf '%s  %s runs submitted, cap = %s          (t+%ss)%s\n' "$B" "$COUNT" "$CAP" "$(( $(date +%s) - START ))" "$N"
  printf '%s%s%s\n\n' "$C" "$RULE" "$N"

  STATES=$(kn get nifibatchjob -l demo=scale -o jsonpath='{range .items[*]}{.status.state}{"\n"}{end}' 2>/dev/null)
  R=$(grep -c '^Running$'   <<<"$STATES"); Q=$(grep -c '^Queued$'    <<<"$STATES")
  S=$(grep -c '^Succeeded$' <<<"$STATES"); P=$(grep -c '^Pending$'   <<<"$STATES")
  FAILED_NOW=$(grep -c '^Failed$' <<<"$STATES")
  PODS=$(kn get pods -l nifi.konpyutaika.com/managed-by=nifibatchjob-controller --no-headers 2>/dev/null | grep -c Running)

  printf '    %sRunning  %3s%s   %s\n' "$G" "$R" "$N" "$(printf '█%.0s' $(seq 1 $((R>0?R:0))))"
  printf '    %sQueued   %3s%s   %s\n' "$Y" "$Q" "$N" "$(printf '▒%.0s' $(seq 1 $((Q>0?Q:0))))"
  printf '    %sPending  %3s%s\n' "$DIM" "$P" "$N"
  printf '    %sDone     %3s%s   %s\n' "$C" "$S" "$N" "$(printf '█%.0s' $(seq 1 $((S>0?S:0))))"
  printf '\n    actual pods running right now: %s%s%s\n' "$B" "$PODS" "$N"

  if (( R > CAP )); then
    printf '\n%s    CAP EXCEEDED (%s > %s)%s\n' "$R" "$R" "$CAP" "$N"
  fi
  (( S + FAILED_NOW == COUNT )) && break
  sleep 3
done

ELAPSED=$(( $(date +%s) - START ))
printf '\n'
pause

# ---------------------------------------------------------------------------------------------
step "QUEUE POSITIONS — backpressure you can see"
note "Every queued run reports where it sits. A platform UI can render this directly."
kn get nifibatchjob -l demo=scale \
  -o custom-columns=NAME:.metadata.name,STATE:.status.state,QUEUE:.status.queuePosition \
  --no-headers 2>/dev/null | awk '$2=="Queued"' | head -10
note "(showing up to 10)"
pause

# ---------------------------------------------------------------------------------------------
step "RESULT"
DONE=$(kn get nifibatchjob -l demo=scale -o jsonpath='{range .items[*]}{.status.state}{"\n"}{end}' 2>/dev/null | grep -c '^Succeeded$')
FAILED=$(kn get nifibatchjob -l demo=scale -o jsonpath='{range .items[*]}{.status.state}{"\n"}{end}' 2>/dev/null | grep -c '^Failed$')

printf '    submitted : %s\n    succeeded : %s\n    failed    : %s\n    wall clock: %ss\n\n' \
  "$COUNT" "$DONE" "$FAILED" "$ELAPSED"

if (( DONE == COUNT )); then ok "all $COUNT runs completed"; else warn "$DONE/$COUNT completed so far"; fi

cat <<EOF

  ${B}The point:${N} $COUNT submissions, never more than $CAP pods at a time, no
  cluster stress, and every waiting run individually addressable and explainable.

  That cap is per-flow. There is a second, operator-wide cap as well, so one noisy
  pipeline cannot starve the others.

EOF
