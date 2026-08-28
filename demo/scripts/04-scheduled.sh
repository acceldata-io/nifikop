#!/usr/bin/env bash
#
# DEMO 4 -- Scheduled pipelines.
#
# The story: the same job definition, on a cron schedule, with no external scheduler. Each
# firing produces its own addressable run, and history is bounded so the cluster does not
# accumulate objects forever.
#
# Runs for about four minutes -- it has to wait for real cron firings.
source "$(dirname "$0")/lib.sh"
require_setup

MINUTES="${DEMO_SCHEDULE_MINUTES:-4}"

banner "DEMO 4 — Cron scheduling, built in"

cat <<EOF
  Set spec.schedule on a NifiBatchJob and it stops being a run and becomes a
  ${B}scheduler${N}: it creates a child run per firing and never executes a flow itself.

  Three things worth watching:

    • Every firing is its own object. You can inspect, retry or audit any
      individual night's run months later.
    • ${B}concurrencyPolicy: Forbid${N} -- if a run overruns its window, the next firing
      is skipped rather than piling a second copy on top of it.
    • ${B}History limits${N} -- retained runs stay bounded. Thousands of firings a day
      would otherwise fill etcd with dead objects.

  This runs for ~${MINUTES} minutes on a once-a-minute schedule. A production
  schedule would be "0 2 * * *"; once a minute just makes it watchable.

EOF
pause

# ---------------------------------------------------------------------------------------------
step "PREPARE"
clear_bucket orders-raw >/dev/null; clear_bucket orders-processed >/dev/null
seed_orders 3 orders >/dev/null
kn delete nifibatchjob nightly-rollup --wait=true >/dev/null 2>&1
kn delete nifibatchjob -l nifi.konpyutaika.com/batch-schedule=nightly-rollup --wait=false >/dev/null 2>&1
ok "input seeded, previous scheduler removed"

# ---------------------------------------------------------------------------------------------
step "CREATE THE SCHEDULER"
note "Same spec as a one-shot run, plus a schedule block."

kn get nifibatchjob orders-batch-001 -o json > /tmp/nifi-demo-template.json
DEMO_NS="$NS" python3 - > /tmp/nifi-demo-sched.json <<'PY'
import json, os, sys
ns = os.environ["DEMO_NS"]
d = json.load(open("/tmp/nifi-demo-template.json"))
d["metadata"] = {"name": "nightly-rollup", "namespace": ns, "labels": {"demo": "schedule"}}
d.pop("status", None)
d["spec"]["schedule"] = {
    "cron": "* * * * *",
    "concurrencyPolicy": "Forbid",
    "startingDeadlineSeconds": 120,
    "successfulRunsHistoryLimit": 2,
    "failedRunsHistoryLimit": 2,
}
json.dump(d, sys.stdout)
PY
k apply -f /tmp/nifi-demo-sched.json >/dev/null

printf '\n'
python3 -c "
import json;d=json.load(open('/tmp/nifi-demo-sched.json'))
print('  spec.schedule:'); [print('   ',k+':',v) for k,v in d['spec']['schedule'].items()]"
ok "scheduler created"
pause 2

# ---------------------------------------------------------------------------------------------
step "WATCH — firings arriving, history staying bounded"
note "successfulRunsHistoryLimit=2, so retained children should never exceed 2 (+ any in flight)."
END=$(( $(date +%s) + MINUTES*60 ))
START=$(date +%s)

while (( $(date +%s) < END )); do
  printf '\033[H\033[J'
  printf '%s  Scheduler: nightly-rollup   (cron "* * * * *")        t+%ss%s\n' "$B" "$(( $(date +%s) - START ))" "$N"
  printf '%s%s%s\n\n' "$C" "$RULE" "$N"

  printf '  %sPARENT%s\n' "$B" "$N"
  kn get nifibatchjob nightly-rollup \
    -o custom-columns=STATE:.status.state,LAST_FIRED:.status.lastScheduleTime,NEXT:.status.nextScheduleTime \
    --no-headers 2>/dev/null | sed 's/^/    /'

  printf '\n  %sCHILD RUNS (one per firing)%s\n' "$B" "$N"
  kn get nifibatchjob -l nifi.konpyutaika.com/batch-schedule=nightly-rollup \
    -o custom-columns=NAME:.metadata.name,STATE:.status.state,COMPLETED:.status.completionTime \
    --no-headers 2>/dev/null | sort | sed 's/^/    /'

  KIDS=$(kn get nifibatchjob -l nifi.konpyutaika.com/batch-schedule=nightly-rollup --no-headers 2>/dev/null | wc -l | tr -d ' ')
  printf '\n    retained children: %s%s%s  (limit is 2 succeeded + 2 failed)\n' "$B" "$KIDS" "$N"
  sleep 5
done
pause

# ---------------------------------------------------------------------------------------------
step "EVERY FIRING IS ITS OWN OBJECT"
note "Child names encode the slot they fired for, so a run is traceable to a point in time."
kn get nifibatchjob -l nifi.konpyutaika.com/batch-schedule=nightly-rollup \
  -o custom-columns=NAME:.metadata.name,SLOT:.metadata.annotations.nifi\\.konpyutaika\\.com/scheduled-at,STATE:.status.state \
  --no-headers 2>/dev/null | sort | sed 's/^/    /'
pause

# ---------------------------------------------------------------------------------------------
step "SUSPEND — pausing without deleting"
note "An operational lever: stop future firings, keep the definition and the history."
run kn patch nifibatchjob nightly-rollup --type=merge -p '{"spec":{"schedule":{"suspend":true}}}'
sleep 8
kn get nifibatchjob nightly-rollup \
  -o custom-columns=STATE:.status.state,NEXT_FIRING:.status.nextScheduleTime --no-headers 2>/dev/null | sed 's/^/    /'
ok "nextScheduleTime cleared -- no further runs will be created"

# ---------------------------------------------------------------------------------------------
step "CLEAN UP"
run kn delete nifibatchjob nightly-rollup --wait=false
note "Deleting the scheduler garbage-collects its children through owner references."

cat <<EOF

  ${B}The point:${N} scheduling, history retention and a pause switch, without bolting on
  Airflow or a CronJob wrapper. And because each firing is a first-class object,
  "what happened on the 14th?" is a kubectl query, not an archaeology project.

EOF
