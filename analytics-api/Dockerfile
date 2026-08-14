# Build context is the REPOSITORY ROOT (see docker-compose.yml), because this module depends on
# the `common` module and Maven needs the whole reactor to build it.
FROM maven:3.9-eclipse-temurin-21 AS build

WORKDIR /build

COPY pom.xml .
COPY common/pom.xml common/
COPY event-producer/pom.xml event-producer/
COPY streaming-job/pom.xml streaming-job/
COPY analytics-api/pom.xml analytics-api/

RUN mvn -B -ntp -pl analytics-api -am dependency:go-offline || true

COPY common/src common/src
COPY analytics-api/src analytics-api/src

RUN mvn -B -ntp -pl analytics-api -am -DskipTests package

FROM eclipse-temurin:21-jre AS runtime

WORKDIR /app

# curl is required by the docker-compose healthcheck that polls /actuator/health.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system app && useradd --system --gid app --create-home app

COPY --from=build /build/analytics-api/target/analytics-api-*.jar /app/analytics-api.jar

USER app

EXPOSE 8082

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/analytics-api.jar"]
