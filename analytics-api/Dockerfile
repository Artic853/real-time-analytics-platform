# Spring Boot REST + WebSocket API image.
#
# Build context is the REPOSITORY ROOT (see docker-compose.yml), because this module depends on
# `common` and Maven needs the whole reactor to build it.
#
# Image tags verified against the Docker Hub tag API on 2026-08-15:
#   maven:3.9.16-eclipse-temurin-21     last updated 2026-08-04
#   eclipse-temurin:21.0.11_10-jre-noble last updated 2026-08-04
#
# Both are pinned to an exact patch. `21-jre` is not `latest`, but it still moves under you, and
# an image whose JRE changed between two builds of the same commit is not reproducible.

# ---------------------------------------------------------------------------
# Build stage: JDK 21.
# ---------------------------------------------------------------------------
FROM maven:3.9.16-eclipse-temurin-21 AS build

WORKDIR /build

# Poms first so the dependency download layer is keyed on dependency changes only. A one-line
# change in a controller must not re-resolve Spring Boot, Hive JDBC and their transitive trees.
COPY pom.xml .
COPY common/pom.xml common/
COPY event-producer/pom.xml event-producer/
COPY streaming-job/pom.xml streaming-job/
COPY analytics-api/pom.xml analytics-api/

# `|| true` on purpose: go-offline is a cache warmer, not a gate. See streaming-job/Dockerfile.
RUN mvn -B -ntp -pl analytics-api -am dependency:go-offline -DskipTests || true

# Source last. -pl/-am keeps the reactor to this module and `common`.
COPY common/src common/src
COPY analytics-api/src analytics-api/src

RUN mvn -B -ntp -pl analytics-api -am -DskipTests package

# ---------------------------------------------------------------------------
# Runtime stage: JRE 21 only. No compiler, no Maven, no ~/.m2.
# ---------------------------------------------------------------------------
FROM eclipse-temurin:21.0.11_10-jre-noble AS runtime

WORKDIR /app

# curl is a real runtime dependency here, not a debugging convenience: the docker-compose
# healthcheck and the HEALTHCHECK below both shell out to it. Kubernetes does not need it (its
# httpGet probes are made by the kubelet, not from inside the container), but the same image
# serves both, and an image that only works under one orchestrator is a trap.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --create-home app

# The Boot fat jar. The glob cannot match `analytics-api-*.jar.original`, which does not end .jar.
COPY --from=build --chown=app:app /build/analytics-api/target/analytics-api-*.jar /app/analytics-api.jar

USER app

EXPOSE 8082

# /healthz, not /actuator/health. /actuator/health returns 503 when Redis is down, and this
# HEALTHCHECK feeds docker-compose's restart logic: restarting the API does not fix Redis, it just
# adds an outage of the working half to an outage of the broken half. /healthz answers the only
# question a restart can act on, "is this process still serving HTTP".
#
# In Kubernetes this instruction is ignored; the probes in kubernetes/base/analytics-api.yaml are
# what count there, and they make the same distinction explicitly.
HEALTHCHECK --interval=15s --timeout=5s --start-period=45s --retries=5 \
  CMD curl -fsS http://localhost:8082/healthz >/dev/null || exit 1

# MaxRAMPercentage, not -Xmx: the JVM then sizes its heap from the cgroup limit the container was
# actually given, so changing resources.limits.memory in the Deployment is enough and there is no
# second number in the image to keep in sync with it.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/analytics-api.jar"]
