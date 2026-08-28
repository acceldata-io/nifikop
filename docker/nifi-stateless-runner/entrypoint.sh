#!/usr/bin/env bash
#
# Runner entrypoint for NifiBatchJob.
#
# Contract with the nifikop NifiBatchJob controller:
#
#   Input (environment)
#     NIFI_BATCH_FLOW_TEMPLATE        path to the operator-rendered dataflow configuration
#     NIFI_BATCH_CLI_PARAMS           path to "<env var> <parameter name>" lines
#     NIFI_BATCH_WORK_DIR             writable Stateless working directory
#     NIFI_BATCH_JAVA_OPTIONS         JVM flags for the run
#     NIFI_BATCH_CONTENT_REPO_DIR     optional disk-backed content repository directory
#     NIFI_BATCH_SENSITIVE_PROPS_KEY  optional sensitive properties key
#     NIFI_PARAM_<n>                  parameter values, referenced as ${NIFI_PARAM_<n>}
#                                     placeholders in the dataflow configuration
#
#   Exit codes
#     0  the dataflow completed and all data reached a non-failure output port
#     1  the dataflow failed, or data reached a failure port and the session rolled back
#     3  configuration error -- retrying will not help, so the operator's pod failure
#        policy fails the Job immediately instead of consuming its retries
#
set -euo pipefail

# ENGINE_HOME is where the Stateless engine lives. It differs per NiFi line:
#   1.x -> the server distribution itself (/opt/nifi/nifi-current)
#   2.x -> the standalone nifi-stateless assembly, which is the ONLY place the engine
#          ships for 2.x. Each image sets NIFI_BATCH_ENGINE_HOME accordingly.
ENGINE_HOME="${NIFI_BATCH_ENGINE_HOME:-${NIFI_HOME:-/opt/nifi/nifi-current}}"
STATELESS_HOME="${STATELESS_HOME:-/opt/nifi/stateless}"
ENGINE_TEMPLATE="${STATELESS_HOME}/engine.properties"
WARM_WORK_DIR="${STATELESS_HOME}/work-warm"

die_config() {
  echo "batch-runner: configuration error: $*" >&2
  exit 3
}

: "${NIFI_BATCH_FLOW_TEMPLATE:?}" 2>/dev/null || die_config "NIFI_BATCH_FLOW_TEMPLATE is not set"
: "${NIFI_BATCH_WORK_DIR:?}" 2>/dev/null || die_config "NIFI_BATCH_WORK_DIR is not set"

[[ -r "${NIFI_BATCH_FLOW_TEMPLATE}" ]] || die_config "cannot read ${NIFI_BATCH_FLOW_TEMPLATE}"
[[ -r "${ENGINE_TEMPLATE}" ]] || die_config "cannot read ${ENGINE_TEMPLATE}"

mkdir -p "${NIFI_BATCH_WORK_DIR}" || die_config "cannot create ${NIFI_BATCH_WORK_DIR}"

# Seed the working directory from the image's pre-expanded NARs. Copying already-expanded
# files locally is far cheaper than unpacking every NAR archive again on each run, and at
# batch volumes that difference dominates start-up time.
if [[ -d "${WARM_WORK_DIR}" ]] && [[ -z "$(ls -A "${NIFI_BATCH_WORK_DIR}" 2>/dev/null)" ]]; then
  echo "batch-runner: seeding working directory from pre-expanded NARs"
  # `cp -R`, deliberately not `cp -a`. The working directory is an emptyDir whose mount root
  # is not owned by the container user, so preserving timestamps and ownership onto it fails
  # with EPERM and, under `set -e`, kills the run before the engine ever starts. None of those
  # attributes matter for unpacked NARs.
  #
  # Seeding is also best-effort: if it fails for any reason the engine simply unpacks the NARs
  # itself. That is far slower, but slow is recoverable and a dead pod is not.
  if ! cp -R "${WARM_WORK_DIR}/." "${NIFI_BATCH_WORK_DIR}/" 2>/dev/null; then
    echo "batch-runner: WARNING seeding failed; the engine will unpack NARs itself (slow)" >&2
    rm -rf "${NIFI_BATCH_WORK_DIR:?}/"* 2>/dev/null || true
  fi
fi

RUN_DIR="${NIFI_BATCH_WORK_DIR}/.run"
mkdir -p "${RUN_DIR}"
chmod 700 "${RUN_DIR}"
FLOW_CONFIG="${RUN_DIR}/flow.properties"
ENGINE_CONFIG="${RUN_DIR}/engine.properties"

# ---------------------------------------------------------------------------
# Render the dataflow configuration.
#
# Only NIFI_PARAM_* variables are substituted. Passing an explicit variable list to
# envsubst keeps any other ${...} text in the configuration -- NiFi Expression Language,
# for instance -- exactly as the flow author wrote it.
# ---------------------------------------------------------------------------
SUBST_VARS=""
while IFS= read -r var_name; do
  SUBST_VARS="${SUBST_VARS}\${${var_name}}"
done < <(compgen -e | grep -E '^NIFI_PARAM_[0-9]+$' || true)

umask 077
if [[ -n "${SUBST_VARS}" ]]; then
  envsubst "${SUBST_VARS}" < "${NIFI_BATCH_FLOW_TEMPLATE}" > "${FLOW_CONFIG}"
else
  cp "${NIFI_BATCH_FLOW_TEMPLATE}" "${FLOW_CONFIG}"
fi
chmod 600 "${FLOW_CONFIG}"

# ---------------------------------------------------------------------------
# Render the engine configuration. Values that come from the environment are appended
# rather than baked into the image, so the same image serves every run.
# ---------------------------------------------------------------------------
cp "${ENGINE_TEMPLATE}" "${ENGINE_CONFIG}"
chmod 600 "${ENGINE_CONFIG}"
{
  echo "nifi.stateless.working.directory=${NIFI_BATCH_WORK_DIR}"
  if [[ -n "${NIFI_BATCH_CONTENT_REPO_DIR:-}" ]]; then
    mkdir -p "${NIFI_BATCH_CONTENT_REPO_DIR}"
    echo "nifi.stateless.content.repository.directory=${NIFI_BATCH_CONTENT_REPO_DIR}"
  fi
  if [[ -n "${NIFI_BATCH_SENSITIVE_PROPS_KEY:-}" ]]; then
    echo "nifi.stateless.sensitive.props.key=${NIFI_BATCH_SENSITIVE_PROPS_KEY}"
  fi
} >> "${ENGINE_CONFIG}"

# ---------------------------------------------------------------------------
# Build CLI parameter arguments for parameters that carry no explicit context.
# ---------------------------------------------------------------------------
declare -a EXTRA_ARGS=()
if [[ -n "${NIFI_BATCH_CLI_PARAMS:-}" ]] && [[ -r "${NIFI_BATCH_CLI_PARAMS}" ]]; then
  while read -r env_name param_name; do
    [[ -z "${env_name}" || "${env_name}" == \#* ]] && continue
    [[ -z "${param_name}" ]] && continue
    EXTRA_ARGS+=(-p "${param_name}=${!env_name:-}")
  done < "${NIFI_BATCH_CLI_PARAMS}"
fi

# nifi.sh reads STATELESS_JAVA_OPTS for the stateless subcommand -- NOT JAVA_OPTS, which it
# ignores entirely here. If we leave it unset, nifi.sh defaults it to a fixed
# "-Xms1024m -Xmx1024m", which pins the heap at 1 GB no matter what memory limit the pod was
# given. Setting it explicitly is what makes resourcesRequirements actually mean something.
export STATELESS_JAVA_OPTS="${NIFI_BATCH_JAVA_OPTIONS:-}"

# ---------------------------------------------------------------------------
# Run the engine.
#
# Two things here are deliberate and load-bearing.
#
# 1. The engine class is invoked DIRECTLY rather than through `nifi.sh stateless`. nifi.sh
#    assigns the child's status to EXIT_STATUS and then returns without ever exiting with it,
#    so it reports success unconditionally -- even if the JVM dies outright.
#
# 2. The log is scanned for failure markers, because RunStatelessFlow ALSO exits 0 when the
#    dataflow fails. A FlowFile reaching a failure port rolls the session back and logs
#    FailurePortEncounteredException at ERROR, but the process still returns 0. Trusting the
#    exit code alone would report a rolled-back run as a success, which is silent data loss.
#    This couples the runner to NiFi's log wording; the marker list is verified by the
#    runner-contract test and must be re-checked on every NiFi upgrade.
# ---------------------------------------------------------------------------
JAVA_BIN="java"
[[ -n "${JAVA_HOME:-}" && -x "${JAVA_HOME}/bin/java" ]] && JAVA_BIN="${JAVA_HOME}/bin/java"

# NiFi's logback config writes to ${org.apache.nifi.bootstrap.config.log.dir}. Unset, it
# resolves to the literal string "..._IS_UNDEFINED" and logback fails to open the file, which
# prints an alarming permission-denied stack trace before the run even starts. Point it at the
# writable run directory so container logs stay clean.

LOG_FILE="${RUN_DIR}/stateless.log"
read -r -a JVM_OPTS <<< "${STATELESS_JAVA_OPTS}"

echo "batch-runner: starting Stateless NiFi"
set +e
"${JAVA_BIN}" \
  -Dlogback.configurationFile="${ENGINE_HOME}/conf/stateless-logback.xml" \
  -Dorg.apache.nifi.bootstrap.config.log.dir="${RUN_DIR}" \
  -cp "${ENGINE_HOME}/lib/*:${ENGINE_HOME}/conf" \
  "${JVM_OPTS[@]}" \
  org.apache.nifi.stateless.bootstrap.RunStatelessFlow \
  -e "${ENGINE_CONFIG}" \
  -f "${FLOW_CONFIG}" \
  "${EXTRA_ARGS[@]}" 2>&1 | tee "${LOG_FILE}"
jvm_status=${PIPESTATUS[0]}
set -e

# Shred the rendered configuration: it may hold expanded sensitive parameter values, and
# the working directory can outlive the process in a debug shell.
rm -f "${FLOW_CONFIG}" "${ENGINE_CONFIG}"

if [[ ${jvm_status} -ne 0 ]]; then
  echo "batch-runner: engine JVM exited ${jvm_status}" >&2
  rm -f "${LOG_FILE}"
  exit 1
fi

FAILURE_MARKERS='FailurePortEncounteredException|Failed to execute dataflow|Failed to trigger '
if grep -qE "${FAILURE_MARKERS}" "${LOG_FILE}"; then
  echo "batch-runner: dataflow FAILED (engine exited 0, but the log reports a failure)" >&2
  grep -E "${FAILURE_MARKERS}" "${LOG_FILE}" | head -5 >&2
  rm -f "${LOG_FILE}"
  exit 1
fi

rm -f "${LOG_FILE}"
echo "batch-runner: dataflow completed successfully"
exit 0
