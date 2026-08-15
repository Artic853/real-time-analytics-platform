# Synthetic event producer image.
#
# Build context is the REPOSITORY ROOT (see docker-compose.yml), because this module depends on
# `common` and Maven needs the whole reactor to build it.
#
# Image tags verified against the Docker Hub tag API on 2026-08-15:
#   maven:3.9.16-eclipse-temurin-21      last updated 2026-08-04
#   eclipse-temurin:21.0.11_10-jre-noble last updated 2026-08-04

# ---------------------------------------------------------------------------
# Build stage: JDK 21.
# ---------------------------------------------------------------------------
FROM maven:3.9.16-eclipse-temurin-21 AS build

WORKDIR /build

# Poms first so the dependency download layer is cached independently of source changes.
COPY pom.xml .
COPY common/pom.xml common/
COPY event-producer/pom.xml event-producer/
COPY streaming-job/pom.xml streaming-job/
COPY analytics-api/pom.xml analytics-api/

# `|| true` on purpose: go-offline is a cache warmer, not a gate. See streaming-job/Dockerfile.
RUN mvn -B -ntp -pl event-producer -am dependency:go-offline -DskipTests || true

# -pl/-am limits the build to this module and the modules it needs, so a change to the API does
# not invalidate the producer image.
COPY common/src common/src
COPY event-producer/src event-producer/src

RUN mvn -B -ntp -pl event-producer -am -DskipTests package

# ---------------------------------------------------------------------------
# Runtime stage: JRE 21 only.
# ---------------------------------------------------------------------------
FROM eclipse-temurin:21.0.11_10-jre-noble AS runtime

WORKDIR /app

# Run unprivileged, with an explicit uid so the Kubernetes securityContext can assert the same
# number rather than trusting whatever the base image happened to allocate.
RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --create-home app

COPY --from=build --chown=app:app /build/event-producer/target/event-producer-*.jar /app/event-producer.jar

USER app

# No HEALTHCHECK, deliberately. This process has no listening socket and no health endpoint, so
# any check would either be a tautology (`the process exists`) or would need a Kafka client
# installed purely to be probed. The honest statement is that this deployable has no readiness
# signal worth the name; kubernetes/base/event-producer.yaml says the same thing in its comments
# and probes PID 1's command line, which is the most that can be checked without adding an
# endpoint to the Java. Adding that endpoint is the real fix and is listed as such.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/event-producer.jar"]
