#!/usr/bin/env bash
#
# DEMO 1 -- One batch job, end to end.
#
# The story: a versioned flow lives in NiFi Registry. We submit one NifiBatchJob. A pod appears,
# runs the flow against object storage, and disappears. No NiFi cluster is involved at any point.
source "$(dirname "$0")/lib.sh"
require_setup
load_ids

banner "DEMO 1 — A single batch run, start to finish"

cat <<EOF
  What you are about to see:

    1. An input bucket with files waiting to be processed
    2. A NifiBatchJob submitted -- 20 lines of YAML
    3. A pod appearing, doing the work, and terminating
    4. The output bucket, now populated

  What is NOT involved: any running NiFi cluster. No Zookeeper, no web UI, no
  StatefulSet, no persistent volumes. The flow runs in a single short-lived JVM
  and exits, exactly like a Spark job.
EOF
pause

# ---------------------------------------------------------------------------------------------
step "BEFORE — what is in object storage right now"
note "Clearing the output bucket so the result is unambiguous, then seeding 5 input files."
clear_bucket orders-processed >/dev/null
clear_bucket orders-raw >/dev/null
seed_orders 5 orders >/dev/null

printf '\n%s  INPUT  bucket: orders-raw%s\n' "$B" "$N"
bucket_ls orders-raw
printf '\n%s  OUTPUT bucket: orders-processed%s\n' "$B" "$N"
bucket_ls orders-processed
note "(output is empty -- nothing has run yet)"
pause

# ---------------------------------------------------------------------------------------------
step "THE JOB — this is the entire batch job definition"
cat <<EOF

  ${DIM}The flow itself is NOT in here. It lives in NiFi Registry, versioned, and is
  referenced by id and version -- the same way a Spark job references a JAR.${N}

EOF
kn get nifibatchjob orders-batch-001 -o yaml 2>/dev/null \
  | grep -vE "creationTimestamp|resourceVersion|uid:|generation|managedFields|status:|^\s+(f:|k:|\.:)|lastTransition|observedGeneration" \
  | sed -n '1,45p' || note "(job not yet created -- that is expected on first run)"
pause

# ---------------------------------------------------------------------------------------------
step "SUBMIT — create the run"
RUN="demo1-$(date +%H%M%S)"
note "Submitting a run named $RUN"

kn get nifibatchjob orders-batch-001 -o json 2>/dev/null \
  | python3 -c "
import json,sys
d=json.load(sys.stdin)
d['metadata']={'name':'$RUN','namespace':'$NS','labels':{'demo':'single-run'}}
d.pop('status',None)
json.dump(d,sys.stdout)" \
  | k apply -f - >/dev/null

ok "submitted"
pause 1

# ---------------------------------------------------------------------------------------------
step "WATCH — the run progressing"
note "Pending -> Running -> Succeeded. Watch the pod appear and then terminate."
for i in $(seq 1 20); do
  STATE=$(kn get nifibatchjob "$RUN" -o jsonpath='{.status.state}' 2>/dev/null)
  POD=$(kn get pods -l job-name="$RUN" --no-headers 2>/dev/null | awk '{print $1" "$3}' | head -1)
  printf '\r  %-12s state=%-12s pod=%-40s' "t+$((i*3))s" "${STATE:-<none>}" "${POD:-<none>}"
  case "$STATE" in Succeeded|Failed|Unknown) break ;; esac
  sleep 3
done
printf '\n'

FINAL=$(kn get nifibatchjob "$RUN" -o jsonpath='{.status.state}' 2>/dev/null)
if [[ "$FINAL" == "Succeeded" ]]; then ok "run finished: $FINAL"; else fail "run finished: $FINAL"; fi
pause

# ---------------------------------------------------------------------------------------------
step "PROOF — what the engine actually did"
note "Straight from the pod log. Note the flow being fetched from NiFi Registry by version."
kn logs job/"$RUN" 2>/dev/null \
  | grep -iE "Fetching flow from NiFi Registry|Successfully fetched flow|Initialized Stateless|batch-runner:" \
  | sed 's/^/    /'
pause

# ---------------------------------------------------------------------------------------------
step "AFTER — object storage now"
printf '\n%s  INPUT  bucket: orders-raw%s\n' "$B" "$N"
bucket_ls orders-raw
printf '\n%s  OUTPUT bucket: orders-processed%s\n' "$B" "$N"
bucket_ls orders-processed

IN=$(bucket_count orders-raw); OUT=$(bucket_count orders-processed)
printf '\n'
if [[ "$IN" == "$OUT" && "$OUT" != "0" ]]; then
  ok "$IN files in, $OUT files out"
else
  fail "in=$IN out=$OUT -- these should match"
fi

# ---------------------------------------------------------------------------------------------
step "AND THE POD IS GONE"
note "The run left behind a completed Job (kept briefly by ttlSecondsAfterFinished) and nothing else."
run kn get pods -l job-name="$RUN"
cat <<EOF

  ${B}The point:${N} that was a real NiFi dataflow -- ListS3, FetchS3Object, PutS3Object --
  executed with no cluster to provision, no capacity reserved between runs, and a
  clear success/failure result the platform can act on.

EOF
