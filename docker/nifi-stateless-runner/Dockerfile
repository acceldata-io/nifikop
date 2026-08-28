# Runner image for NifiBatchJob.
#
# The nifikop NifiBatchJob controller creates one Kubernetes Job per run, executing this
# image. The image must honour the contract documented in entrypoint.sh: it reads the
# operator-rendered dataflow configuration, runs it once with the Stateless NiFi engine,
# and exits with a status the operator can act on.
#
# Build:
#   docker build -t <registry>/nifi-stateless-runner:1.28.1 docker/nifi-stateless-runner
ARG NIFI_VERSION=1.28.1
FROM apache/nifi:${NIFI_VERSION}

USER root

# envsubst renders sensitive parameters into the dataflow configuration at start-up, so
# secret values never have to be written into a ConfigMap by the operator.
RUN apt-get update \
    && apt-get install -y --no-install-recommends gettext-base \
    && rm -rf /var/lib/apt/lists/*

ENV STATELESS_HOME=/opt/nifi/stateless

COPY engine.properties ${STATELESS_HOME}/engine.properties

RUN mkdir -p ${STATELESS_HOME}/work ${STATELESS_HOME}/work-warm \
    && chown -R nifi:nifi ${STATELESS_HOME}

# Pre-expand the NAR bundles at BUILD time.
#
# This is not an optimisation, it is the difference between a usable batch platform and an
# unusable one. Measured on this image, a cold run spends ~68 SECONDS in
# "Unpacked NAR files in ... millis" before the dataflow starts. Baking the expansion into a
# layer turns that into a local file copy on every subsequent run.
COPY warmup-flow.json ${STATELESS_HOME}/warmup-flow.json
RUN printf 'nifi.stateless.flow.snapshot.file=%s/warmup-flow.json\n' "${STATELESS_HOME}" \
      > ${STATELESS_HOME}/warmup-flow.properties \
 && printf 'nifi.stateless.nar.directory=/opt/nifi/nifi-current/lib\nnifi.stateless.extensions.directory=/opt/nifi/nifi-current/extensions\nnifi.stateless.working.directory=%s/work-warm\nnifi.stateless.sensitive.props.key=warmup-only-not-a-secret\n' "${STATELESS_HOME}" \
      > ${STATELESS_HOME}/warmup-engine.properties \
 && java -cp "/opt/nifi/nifi-current/lib/*:/opt/nifi/nifi-current/conf" \
      org.apache.nifi.stateless.bootstrap.RunStatelessFlow \
      -e ${STATELESS_HOME}/warmup-engine.properties \
      -f ${STATELESS_HOME}/warmup-flow.properties \
 && rm -f ${STATELESS_HOME}/warmup-engine.properties ${STATELESS_HOME}/warmup-flow.properties \
 && chown -R nifi:nifi ${STATELESS_HOME}/work-warm \
 && du -sh ${STATELESS_HOME}/work-warm

# Also worth doing here: delete NAR bundles your batch flows never load. A smaller image
# pulls faster, and image pull is pure latency on every single run.

# The entrypoint is copied LAST on purpose. It is the file most likely to change, and every
# layer after it would otherwise be rebuilt -- including the NAR pre-expansion above, which is
# by far the most expensive step in this build.
COPY entrypoint.sh ${STATELESS_HOME}/entrypoint.sh
RUN chmod +x ${STATELESS_HOME}/entrypoint.sh \
    && chown nifi:nifi ${STATELESS_HOME}/entrypoint.sh

USER nifi

ENTRYPOINT ["/opt/nifi/stateless/entrypoint.sh"]
