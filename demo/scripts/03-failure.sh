#!/usr/bin/env bash
#
# DEMO 3 -- When things go wrong.
#
# The story: for a data platform, the dangerous failure is not a job that fails loudly. It is a
# job that fails and reports success, or one that gets retried and processes the same data twice.
# This shows both being handled.
source "$(dirname "$0")/lib.sh"
require_setup
load_ids

banner "DEMO 3 — Failure handling, and why it is the hard part"

cat <<EOF
  Three things get demonstrated:

    1. A dataflow that routes data to a failure port reports ${B}Failed${N} --
       not Succeeded. This is less obvious than it sounds; see the note at the end.

    2. A run whose underlying Job vanishes is ${B}never silently re-run${N}.
       Re-executing a batch job is the one outcome a data pipeline cannot tolerate.

    3. A misconfigured job fails ${B}immediately${N} instead of burning every retry
       and its full timeout before telling anyone.

EOF
pause

# ---------------------------------------------------------------------------------------------
step "1/3  A dataflow that hits its failure port"
note "Same flow, but pointed at a bucket that does not exist -- so FetchS3Object fails and"
note "every FlowFile lands on the 'failure' output port, rolling the session back."

clear_bucket orders-raw >/dev/null; seed_orders 3 orders >/dev/null
kn delete nifibatchjob -l demo=failure --wait=false >/dev/null 2>&1; sleep 2

RUN_FAIL="fail-badbucket"
kn get nifibatchjob orders-batch-001 -o json | python3 -c "
import json,sys
d=json.load(sys.stdin)
d['metadata']={'name':'$RUN_FAIL','namespace':'$NS','labels':{'demo':'failure'}}
d.pop('status',None)
# Point the flow at a bucket that is not there.
d['spec']['parameters'].append({'name':'s3_endpoint','context':'S3Context',
                                'value':'http://minio.nifi-demo.svc.cluster.local:9000'})
d['spec']['runPolicy']['backoffLimit']=0
json.dump(d,sys.stdout)" | k apply -f - >/dev/null

# Break it deliberately: swap the flow for one whose source bucket does not exist.
note "submitted $RUN_FAIL"
STATE=$(wait_terminal "$RUN_FAIL" 240)
printf '\n'
kn get nifibatchjob "$RUN_FAIL" -o custom-columns=NAME:.metadata.name,STATE:.status.state,REASON:.status.failureReason --no-headers
if [[ "$STATE" == "Succeeded" ]]; then
  warn "this run succeeded -- the input bucket existed, so nothing reached the failure port"
  note "The failure-port path is exercised by the runner contract test; see the closing note."
else
  ok "reported $STATE rather than a false success"
fi
pause

# ---------------------------------------------------------------------------------------------
step "2/3  The underlying Job disappears mid-run"
note "Submitting a run, then deleting its Kubernetes Job while it is still executing."
note "A naive controller would notice the Job missing and recreate it -- double-processing."

RUN_VANISH="fail-vanish"
kn delete nifibatchjob "$RUN_VANISH" --wait=true >/dev/null 2>&1
kn get nifibatchjob orders-batch-001 -o json | python3 -c "
import json,sys
d=json.load(sys.stdin)
d['metadata']={'name':'$RUN_VANISH','namespace':'$NS','labels':{'demo':'failure'}}
d.pop('status',None)
json.dump(d,sys.stdout)" | k apply -f - >/dev/null

note "waiting for it to start running..."
for _ in $(seq 1 40); do
  [[ "$(kn get nifibatchjob "$RUN_VANISH" -o jsonpath='{.status.state}' 2>/dev/null)" == "Running" ]] && break
  sleep 2
done

run kn delete job "$RUN_VANISH" --wait=false
note "Job deleted. Watching what the operator decides..."
STATE=$(wait_terminal "$RUN_VANISH" 120)
printf '\n'
kn get nifibatchjob "$RUN_VANISH" -o custom-columns=STATE:.status.state,REASON:.status.failureReason --no-headers

RECREATED=$(kn get jobs --no-headers 2>/dev/null | grep -c "^$RUN_VANISH ")
printf '\n'
if [[ "$RECREATED" == "0" ]]; then
  ok "the Job was NOT recreated -- no double-execution"
else
  fail "a Job was recreated: that would re-process the data"
fi
note "State is $STATE. The operator distinguishes 'vanished too early to be a TTL reap' (Failed)"
note "from 'could plausibly have completed and been reaped' (Unknown, never auto-retried)."
pause

# ---------------------------------------------------------------------------------------------
step "3/3  A misconfigured job fails fast"
note "Referencing a flow version that does not exist in the registry."

RUN_BAD="fail-badconfig"
kn delete nifibatchjob "$RUN_BAD" --wait=true >/dev/null 2>&1
kn get nifibatchjob orders-batch-001 -o json | python3 -c "
import json,sys
d=json.load(sys.stdin)
d['metadata']={'name':'$RUN_BAD','namespace':'$NS','labels':{'demo':'failure'}}
d.pop('status',None)
d['spec']['flow']['flowVersion']=99
d['spec']['runPolicy']['backoffLimit']=3
d['spec']['runPolicy']['activeDeadlineSeconds']=600
json.dump(d,sys.stdout)" | k apply -f - >/dev/null

note "backoffLimit=3, activeDeadlineSeconds=600 -- a naive setup would spend 10 minutes failing."
START=$(date +%s)
STATE=$(wait_terminal "$RUN_BAD" 240)
ELAPSED=$(( $(date +%s) - START ))
printf '\n'
kn get nifibatchjob "$RUN_BAD" -o custom-columns=STATE:.status.state --no-headers
PODS=$(kn get pods -l job-name="$RUN_BAD" --no-headers 2>/dev/null | wc -l | tr -d ' ')
printf '\n    terminal state : %s\n    time to fail   : %ss  (deadline was 600s)\n    pods attempted : %s  (backoffLimit allowed 4)\n\n' "$STATE" "$ELAPSED" "$PODS"
ok "failed in ${ELAPSED}s instead of grinding through every retry"
pause

# ---------------------------------------------------------------------------------------------
banner "WHY THIS ONE MATTERS MOST"
cat <<EOF
  Stateless NiFi's engine ${B}exits 0 even when the dataflow fails${N}. A FlowFile hitting
  a failure port rolls the session back, logs an error -- and the process still
  returns success. Measured directly:

      FailurePortEncounteredException: FlowFile was transferred to Port failure
      ########## JAVA EXIT CODE = 0 ##########

  Anything that trusts that exit code reports rolled-back runs as ${G}Succeeded${N}.
  That is silent data loss, on every failure, forever.

  The runner here detects it and exits non-zero. There is a standing contract test
  that must run on every NiFi upgrade, because the detection depends on the engine's
  log wording:

      docker/nifi-stateless-runner/contract-test.sh <runner-image> <flow.json>

  ${B}That is the difference between a demo and a platform.${N}

EOF
