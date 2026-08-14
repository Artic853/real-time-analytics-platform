# Build context is the REPOSITORY ROOT (see docker-compose.yml), because this module depends on
# the `common` module and Maven needs the whole reactor to build it.
FROM maven:3.9-eclipse-temurin-21 AS build

WORKDIR /build

# Copy poms first so the dependency download layer is cached independently of source changes.
COPY pom.xml .
COPY common/pom.xml common/
COPY event-producer/pom.xml event-producer/
COPY streaming-job/pom.xml streaming-job/
COPY analytics-api/pom.xml analytics-api/

# -pl/-am limits the build to this module and the modules it needs, so a change to the API
# does not invalidate the producer image.
RUN mvn -B -ntp -pl event-producer -am dependency:go-offline || true

COPY common/src common/src
COPY event-producer/src event-producer/src

RUN mvn -B -ntp -pl event-producer -am -DskipTests package

FROM eclipse-temurin:21-jre AS runtime

WORKDIR /app

# Run unprivileged.
RUN groupadd --system app && useradd --system --gid app --create-home app

COPY --from=build /build/event-producer/target/event-producer-*.jar /app/event-producer.jar

USER app

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/event-producer.jar"]
