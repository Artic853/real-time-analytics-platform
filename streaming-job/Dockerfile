# Spark Structured Streaming job image.
#
# Build context is the REPOSITORY ROOT, because this module depends on `common` and Maven needs
# the reactor to resolve it:
#
#   docker build -f streaming-job/Dockerfile -t rt-analytics/streaming-job:1.0.0 .
#
# The runtime stage is `apache/spark:4.2.0` rather than a plain JRE. That is not cosmetic: the
# Kubeflow Spark Operator submits with `--master k8s://...`, and the driver pod is expected to
# contain SPARK_HOME, /opt/entrypoint.sh and the full Spark distribution. A plain JRE image would
# have to reimplement all of that. The Spark version in this image, the `sparkVersion` field of
# the SparkApplication, and <spark.version> in the parent pom must all read 4.2.0.
#
# Image tags verified against the Docker Hub tag API on 2026-08-15:
#   maven:3.9.16-eclipse-temurin-21   last updated 2026-08-04
#   apache/spark:4.2.0                last updated 2026-07-16

# ---------------------------------------------------------------------------
# Build stage: JDK 21.
# ---------------------------------------------------------------------------
FROM maven:3.9.16-eclipse-temurin-21 AS build

WORKDIR /build

# Poms first, source later. A change under src/ must not invalidate the dependency layer.
COPY pom.xml .
COPY common/pom.xml common/
COPY event-producer/pom.xml event-producer/
COPY streaming-job/pom.xml streaming-job/
COPY analytics-api/pom.xml analytics-api/

# `|| true` on purpose: go-offline is a cache warmer, not a gate. It is unreliable on a
# multi-module reactor whose modules are not yet installed, and letting it fail the build here
# would trade a slow layer for a broken one. The real resolution happens in the package step,
# which is not tolerant of anything.
RUN mvn -B -ntp -pl streaming-job -am dependency:go-offline -DskipTests || true

# ---------------------------------------------------------------------------
# The Kafka connector, baked in rather than resolved at submit time.
#
# spark-sql-kafka-0-10 is `provided` in this module's pom and is NOT in the Spark distribution.
# There are two ways to supply it, and this picks the second:
#
#   1. spec.deps.packages on the SparkApplication -> `--packages`. Ivy resolves from Maven Central
#      inside the driver pod at every start. That makes a job restart depend on outbound internet
#      and on Maven Central being up, which for a 24/7 streaming job is a liability, not a feature.
#   2. Bake the jars into the image. The image is then self-contained and a restart touches nothing
#      outside the cluster.
#
# The exact coordinates come from spark-sql-kafka-0-10_2.13-4.2.0.pom, read from Maven Central on
# 2026-08-15. Note kafka-clients 3.9.2, NOT the 4.1.2 this project pins elsewhere: 3.9.2 is what
# the connector was compiled against, and the connector is the thing that has to link. The 4.1.2
# pin belongs to event-producer, which is a different JVM entirely. A 3.9 client talks to a 4.1
# broker without trouble; a connector linked against the wrong client does not.
# ---------------------------------------------------------------------------
RUN set -eux; \
    for coord in \
        org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
        org.apache.spark:spark-token-provider-kafka-0-10_2.13:4.2.0 \
        org.apache.kafka:kafka-clients:3.9.2 \
        org.apache.commons:commons-pool2:2.13.1 ; \
    do \
        mvn -B -ntp dependency:copy -Dartifact="$coord" -DoutputDirectory=/connector-jars ; \
    done; \
    ls -1 /connector-jars

# Source last.
COPY common/src common/src
COPY streaming-job/src streaming-job/src

# Tests are run by CI, not by the image build. An image build that runs Testcontainers needs a
# Docker daemon inside the build, which is a different problem than packaging a jar.
RUN mvn -B -ntp -pl streaming-job -am -DskipTests package

# ---------------------------------------------------------------------------
# Runtime stage: the Spark distribution, JRE 21 inside it.
# ---------------------------------------------------------------------------
FROM apache/spark:4.2.0 AS runtime

# uid 185 is the `spark` user baked into the official image (ARG spark_uid=185). The
# SparkApplication's securityContext repeats it, so the two cannot drift silently.
ARG SPARK_UID=185

USER root
RUN mkdir -p /opt/spark/app && chown -R ${SPARK_UID}:0 /opt/spark/app

# The shaded job jar. Spark itself is `provided`, so this carries only `common`, Jedis and this
# module's own classes; the glob cannot match shade's `original-*.jar`, which starts differently.
COPY --from=build --chown=${SPARK_UID}:0 \
     /build/streaming-job/target/streaming-job-*.jar /opt/spark/app/streaming-job.jar

# Connector jars go on the distribution classpath so no --jars or --packages flag is needed.
COPY --from=build --chown=${SPARK_UID}:0 /connector-jars/ /opt/spark/jars/

USER ${SPARK_UID}

# No HEALTHCHECK. Kubernetes ignores Docker HEALTHCHECK entirely, and this image only ever runs
# under the Spark Operator, whose driver/executor lifecycle is the actual health signal. Adding
# one here would be decoration that no runtime reads. What monitors this job is the operator's
# SparkApplication status plus the PrometheusServlet metrics on the driver UI port; see
# kubernetes/base/streaming-job.yaml.

# No ENTRYPOINT override. /opt/entrypoint.sh from the base image is what the operator expects to
# invoke; replacing it breaks driver and executor startup in different and confusing ways.
