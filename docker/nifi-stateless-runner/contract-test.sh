#!/usr/bin/env bash
#
# Runner contract test.
#
# The NifiBatchJob controller decides a run's outcome purely from the runner's exit code, so
# that code IS the contract. Two properties of the Stateless engine make it fragile enough to
# need a standing test:
#
#   * RunStatelessFlow exits 0 even when the dataflow fails. The runner recovers the real
#     outcome by scanning the engine log, which couples it to NiFi's log wording.
#   * bin/nifi.sh stateless never exits with the child's status at all.
#
# Run this against every runner image, and especially after any NiFi version bump. If the
# failure case starts passing as "success", the platform has begun silently losing data.
#
# Usage: ./contract-test.sh <runner-image> [flow-definition.json]
#
# The flow definition defaults to warmup-flow.json (NiFi 1.x bundle coordinates). Pass
# warmup-flow-nifi2.json when testing a 2.x runner -- processor bundle versions must match
# the NARs in the image or the engine cannot resolve them.
set -uo pipefail

IMAGE="${1:-}"
FLOW_SRC="${2:-$(dirname "$0")/warmup-flow.json}"
if [[ -z "${IMAGE}" ]]; then
  echo "usage: $0 <runner-image>" >&2
  exit 2
fi

RUNTIME="$(command -v podman || command -v docker)"
WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT

# A minimal dataflow: GenerateFlowFile -> output port. The failure variant simply retargets
# the connection at the port named "failure".

if [[ -f "${FLOW_SRC}" ]]; then
  cp "${FLOW_SRC}" "${WORK}/flow.json"
else
  echo "FATAL: flow definition not found: ${FLOW_SRC}" >&2
  exit 2
fi

python3 - "${WORK}" <<'PY'
import json, sys
work = sys.argv[1]
flow = json.load(open(f"{work}/flow.json"))
ports = {p["name"]: p for p in flow["flowContents"]["outputPorts"]}
conn = flow["flowContents"]["connections"][0]
failure = ports["failure"]
conn["destination"]["id"] = failure["identifier"]
conn["destination"]["name"] = "failure"
conn["destination"]["instanceIdentifier"] = failure["instanceIdentifier"]
json.dump(flow, open(f"{work}/flow-failure.json", "w"))
PY

printf 'nifi.stateless.flow.snapshot.file=/etc/nifi-batch-snapshot/flow.json\nnifi.stateless.failure.port.names=failure\n' \
  > "${WORK}/flow.properties"
printf '# <env var name> <parameter name>\n' > "${WORK}/cli-params"
# Deliberately points at a file that does not exist, to exercise the config-error path.
printf 'nifi.stateless.flow.snapshot.file=/etc/nifi-batch-snapshot/does-not-exist.json\n' \
  > "${WORK}/flow-missing.properties"

run_case() {
  local flow_file="$1" props="$2" extra_env="${3:-}"
  # shellcheck disable=SC2086
  "${RUNTIME}" run --rm \
    -v "${WORK}/${props}:/etc/nifi-batch/flow.properties:ro,Z" \
    -v "${WORK}/cli-params:/etc/nifi-batch/cli-params:ro,Z" \
    -v "${WORK}/${flow_file}:/etc/nifi-batch-snapshot/flow.json:ro,Z" \
    -e NIFI_BATCH_FLOW_TEMPLATE=/etc/nifi-batch/flow.properties \
    -e NIFI_BATCH_CLI_PARAMS=/etc/nifi-batch/cli-params \
    -e NIFI_BATCH_WORK_DIR=/opt/nifi/stateless/work \
    -e NIFI_BATCH_SENSITIVE_PROPS_KEY=contract-test-key \
    ${extra_env} \
    "${IMAGE}" > "${WORK}/out.log" 2>&1
  echo $?
}

failures=0
check() {
  local name="$1" expected="$2" actual="$3"
  if [[ "${actual}" == "${expected}" ]]; then
    printf 'PASS  %-42s exit=%s\n' "${name}" "${actual}"
  else
    printf 'FAIL  %-42s exit=%s (want %s)\n' "${name}" "${actual}" "${expected}"
    sed -n '1,25p' "${WORK}/out.log" >&2
    failures=$((failures + 1))
  fi
}

echo "runner contract test against ${IMAGE}"

check "success exits 0"                     0 "$(run_case flow.json flow.properties)"
check "failure port exits 1"                1 "$(run_case flow-failure.json flow.properties)"
check "missing flow definition exits 1"     1 "$(run_case flow.json flow-missing.properties)"
check "unreadable flow template exits 3"    3 \
  "$("${RUNTIME}" run --rm \
      -e NIFI_BATCH_FLOW_TEMPLATE=/nope/missing.properties \
      -e NIFI_BATCH_WORK_DIR=/opt/nifi/stateless/work \
      "${IMAGE}" >/dev/null 2>&1; echo $?)"

# The whole point of pre-expansion: a warm image must not re-unpack NARs on every run.
"${RUNTIME}" run --rm \
  -v "${WORK}/flow.properties:/etc/nifi-batch/flow.properties:ro,Z" \
  -v "${WORK}/cli-params:/etc/nifi-batch/cli-params:ro,Z" \
  -v "${WORK}/flow.json:/etc/nifi-batch-snapshot/flow.json:ro,Z" \
  -e NIFI_BATCH_FLOW_TEMPLATE=/etc/nifi-batch/flow.properties \
  -e NIFI_BATCH_CLI_PARAMS=/etc/nifi-batch/cli-params \
  -e NIFI_BATCH_WORK_DIR=/opt/nifi/stateless/work \
  -e NIFI_BATCH_SENSITIVE_PROPS_KEY=contract-test-key \
  "${IMAGE}" > "${WORK}/warm.log" 2>&1
unpack_ms="$(grep -oE 'Unpacked NAR files in [0-9]+ millis' "${WORK}/warm.log" | grep -oE '[0-9]+' | head -1)"
if [[ -n "${unpack_ms}" && "${unpack_ms}" -lt 5000 ]]; then
  printf 'PASS  %-42s %sms\n' "NARs pre-expanded (warm image)" "${unpack_ms}"
else
  printf 'FAIL  %-42s %sms -- image is not pre-warmed\n' "NARs pre-expanded (warm image)" "${unpack_ms:-?}"
  failures=$((failures + 1))
fi

echo
if [[ ${failures} -eq 0 ]]; then
  echo "runner contract: ALL CHECKS PASSED"
  exit 0
fi
echo "runner contract: ${failures} CHECK(S) FAILED" >&2
exit 1
