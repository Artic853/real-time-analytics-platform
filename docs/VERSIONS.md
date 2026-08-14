# Verified dependency versions

**Every version below was confirmed to exist by fetching its directory listing on
`https://repo1.maven.org/maven2/` (Maven artifacts) or the Docker Hub tag API (images) on
2026-08-14.**

This matters because the project was scaffolded in an environment with no access to Maven Central
from the shell and no Maven repository cache: nothing could be resolved or compiled locally beyond
pure-JDK code. An invented version number would therefore only be discovered in CI. Each row here
was checked by hand against a real listing.

**If you bump a version, re-verify it the same way and update the date.**

## Maven artifacts

| Group | Artifact | Version | Verified | Notes |
|---|---|---|---|---|
| `org.apache.spark` | `spark-core_2.13` | `4.2.0` | 2026-08-14 | Published 2026-07-11 |
| `org.apache.spark` | `spark-sql_2.13` | `4.2.0` | 2026-08-14 | Published 2026-07-11 |
| `org.apache.spark` | `spark-sql-kafka-0-10_2.13` | `4.2.0` | 2026-08-14 | Structured Streaming Kafka source |
| `org.apache.spark` | `spark-hive_2.13` | `4.2.0` | 2026-08-14 | Published 2026-07-11 |
| `org.apache.kafka` | `kafka-clients` | `4.1.2` | 2026-08-14 | Highest stable 4.1.x; published 2026-02-24 |
| `org.springframework.boot` | `spring-boot-dependencies` | `4.1.0` | 2026-08-14 | BOM, published 2026-06-10 |
| `org.springframework.boot` | `spring-boot-starter-parent` | `4.1.0` | 2026-08-14 | Confirmed `.pom` present |
| `org.springframework.boot` | `spring-boot-starter-webmvc` | `4.1.0` | 2026-08-14 | **Not** `-web`; see Boot 4 notes |
| `org.springframework.boot` | `spring-boot-starter-websocket` | `4.1.0` | 2026-08-14 | |
| `org.springframework.boot` | `spring-boot-starter-data-redis` | `4.1.0` | 2026-08-14 | |
| `org.springframework.boot` | `spring-boot-starter-actuator` | `4.1.0` | 2026-08-14 | |
| `org.springframework.boot` | `spring-boot-maven-plugin` | `4.1.0` | 2026-08-14 | |
| `org.apache.hive` | `hive-jdbc` | `4.2.0` | 2026-08-14 | Highest stable 4.x; published 2025-11-17 |
| `org.testcontainers` | `testcontainers-bom` | `2.0.5` | 2026-08-14 | Matches what Boot 4.1.0 manages |
| `org.testcontainers` | `testcontainers-kafka` | `2.0.5` | 2026-08-14 | **Renamed in 2.x**, see below |
| `org.testcontainers` | `testcontainers-junit-jupiter` | `2.0.5` | 2026-08-14 | **Renamed in 2.x**, see below |
| `com.fasterxml.jackson.core` | `jackson-databind` | `2.21.4` | 2026-08-14 | Jackson **2**, producer only |
| `com.fasterxml.jackson.datatype` | `jackson-datatype-jsr310` | `2.21.4` | 2026-08-14 | Jackson **2**, producer only |
| `org.apache.maven.plugins` | `maven-compiler-plugin` | `3.15.0` | 2026-08-14 | 4.0.0 exists but is beta |
| `org.apache.maven.plugins` | `maven-surefire-plugin` | `3.5.6` | 2026-08-14 | 3.6.0-M1 exists but is a milestone |
| `org.apache.maven.plugins` | `maven-failsafe-plugin` | `3.5.6` | 2026-08-14 | Kept in lockstep with surefire |
| `org.apache.maven.plugins` | `maven-shade-plugin` | `3.6.2` | 2026-08-14 | Published 2026-03-02 |

### Versions managed by `spring-boot-dependencies:4.1.0`

Read directly from that BOM's `<properties>` on 2026-08-14. These are **not** pinned by this
project; they are inherited, and are recorded here so the numbers are known rather than assumed.

| Property | Value | Note |
|---|---|---|
| `jackson-bom.version` | `3.1.4` | Jackson **3**, group `tools.jackson` — the API's binding |
| `jackson-2-bom.version` | `2.21.4` | Jackson 2 kept available for libraries that need it |
| `junit-jupiter.version` | `6.0.3` | JUnit **6**, not 5 |
| `testcontainers.version` | `2.0.5` | Why this project pins 2.0.5 rather than 1.21.x |
| `kafka.version` | `4.2.1` | Overridden to `4.1.2` by this project's explicit pin |
| `slf4j.version` | `2.0.18` | |
| `logback.version` | `1.5.34` | |
| `lettuce.version` | `7.5.2.RELEASE` | Redis driver behind `spring-boot-starter-data-redis` |

## Docker images

| Image | Tag | Verified | Notes |
|---|---|---|---|
| `apache/kafka` | `4.1.2` | 2026-08-14 | KRaft mode, no Zookeeper. Matches `kafka-clients` |
| `apache/spark` | `4.2.0` | 2026-08-14 | Tag last updated 2026-07-16. Matches the Spark deps |
| `apache/hive` | `4.2.0` | 2026-08-14 | HiveServer2. Tag last updated 2025-11-28 |
| `apache/hive` | `standalone-metastore-4.2.0` | 2026-08-14 | Hive Metastore. Same release line |
| `redis` | `7-alpine` | 2026-08-14 | Official image |
| `postgres` | `17-alpine` | 2026-08-14 | Backing store for the Hive Metastore |

## Traps that were found and avoided

These are the specific things that would have broken the build had they been assumed rather than
checked.

### 1. Testcontainers modules were renamed in 2.x

Spring Boot 4.1.0 manages Testcontainers **2.0.5**, so 2.x is the right line to be on. But
`org.testcontainers:kafka` has **no 2.x release at all** — its latest version is `1.21.4`. In
Testcontainers 2.x the modules were renamed with a `testcontainers-` prefix:

| 1.x coordinate | 2.x coordinate |
|---|---|
| `org.testcontainers:kafka` | `org.testcontainers:testcontainers-kafka` |
| `org.testcontainers:junit-jupiter` | `org.testcontainers:testcontainers-junit-jupiter` |

Writing `org.testcontainers:kafka:2.0.5` — the obvious guess — resolves to nothing.
The container class is `org.testcontainers.kafka.KafkaContainer`; the older
`org.testcontainers.containers.KafkaContainer` is deprecated.

### 2. Spark 4.2.0 artifacts predate nothing, but the Docker tag needed separate confirmation

Docker Hub's paginated HTML tag listing showed `apache/spark` topping out at `4.1.3`, which
initially looked like the Maven artifacts had outrun the published images. Querying the tag API
directly for `4.2.0` confirmed the tag does exist (last updated 2026-07-16). The HTML listing was
simply stale/paginated. Worth knowing: **do not conclude a tag is missing from the HTML listing
alone.**

### 3. Spring Boot 4 breaking changes

Confirmed against the official Spring Boot 4.0 Migration Guide, not assumed:

- `spring-boot-starter-web` → **`spring-boot-starter-webmvc`**.
- Jackson 3 is the preferred JSON library; group and packages moved from `com.fasterxml.jackson`
  to **`tools.jackson`**. Jackson 2 dependency management is still provided for libraries that
  need it.
- `@MockBean` and `@SpyBean` were **removed**, replaced by `@MockitoBean` and `@MockitoSpyBean`.
- `@SpringBootTest` **no longer provides MockMvc**; `@AutoConfigureMockMvc` is now required.

### 4. This project does NOT inherit `spring-boot-starter-parent`

The parent pom **imports `spring-boot-dependencies` as a BOM** instead of inheriting from
`spring-boot-starter-parent`. That is required here, because a Maven project can only have one
parent and this is a multi-module build with its own root pom.

Two consequences worth knowing:

- `spring-boot-starter-parent:4.1.0` sets `java.version` to **17**. Since it is not inherited, that
  default does not apply; this project sets `maven.compiler.release` to **21** itself.
- Plugin versions are *not* inherited either, so `maven-compiler-plugin`,
  `maven-surefire-plugin`, `maven-failsafe-plugin` and `spring-boot-maven-plugin` are all pinned
  explicitly in the parent's `<pluginManagement>`.

### 5. Surefire must be new enough for JUnit 6

Spring Boot 4.1.0 brings **JUnit 6.0.3**, and JUnit 6 realigned the JUnit Platform version scheme
(Platform `1.x` became `6.x`). Running it requires **Surefire/Failsafe 3.0.0 or newer**; this
project pins `3.5.6`, comfortably above the minimum. Surefire 2.x would not discover any tests at
all.

### 6. Kafka client version

Spring Boot 4.1.0 would give `kafka-clients` `4.2.1`. This project targets the 4.1.x line, so
`4.1.2` is pinned explicitly in the parent's `<dependencyManagement>` **before** the BOM imports,
because Maven resolves dependency management on a first-declaration-wins basis.

## How to re-verify

```bash
# Maven artifact: the version directory must appear in the listing.
curl -s https://repo1.maven.org/maven2/org/apache/spark/spark-sql_2.13/ | grep '4\.2\.0/'

# Docker image tag: 200 means it exists, 404 means it does not.
curl -s -o /dev/null -w '%{http_code}\n' \
  https://hub.docker.com/v2/repositories/apache/spark/tags/4.2.0
```
