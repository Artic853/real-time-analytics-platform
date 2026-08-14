# Real-Time E-Commerce Analytics Platform

Streaming analytics pipeline: Kafka to Spark Structured Streaming to Redis and Hive/Parquet, served
by a Spring Boot REST/WebSocket API and a live dashboard.

> **Stub README.** The full README is owned by another agent. What follows is the minimum needed to
> not lose scaffolding decisions that are hard to rediscover.

Author: Shreya Kumari ([Artic853](https://github.com/Artic853))

## Modules

| Module | Purpose |
|---|---|
| `common` | Shared event/metric model. **Zero dependencies** by design |
| `event-producer` | Standalone Kafka producer generating synthetic events |
| `streaming-job` | Spark Structured Streaming job *(skeleton)* |
| `analytics-api` | Spring Boot REST + WebSocket API *(skeleton)* |

## Read these before writing code

- **[`docs/EVENT_SCHEMA.md`](docs/EVENT_SCHEMA.md)** — the wire contract. Normative. The producer,
  the Spark job and the API must all agree with it.
- **[`docs/VERSIONS.md`](docs/VERSIONS.md)** — every pinned version, verified against Maven Central
  and Docker Hub on 2026-08-14, plus the traps that were found.

## Build

```bash
mvn -B verify                  # compile + unit tests (no Docker needed)
mvn -B verify -DskipITs=false  # also run Testcontainers integration tests (needs Docker)
```

Integration tests are named `*IT` and are **skipped by default** so that a plain `verify` never
requires a Docker daemon.

## Run the stack

```bash
python3 scripts/check-ports.py   # assert no host port collisions
docker compose up -d
```

Host ports: Postgres 5432, Redis 6379, Spark master 7077 / UI 8080, Spark worker UI 8081,
**API 8082**, Hive Metastore 9083, Kafka 9092, HiveServer2 10000 / UI 10002.

The API is on **8082** deliberately: 8080 and 8081 belong to the Spark master and worker UIs.

## Known caveats

These are unresolved and should not be discovered the hard way:

- **Nothing in this repository has been compiled against its real dependencies.** It was scaffolded
  in an environment with no Maven Central access. Only `common` and the pure-JDK producer classes
  (`EventGenerator`, `ProducerOptions`) were compiled and executed locally with `javac`. Everything
  touching Spark, Kafka, Jackson, Spring Boot or Testcontainers is **type-unverified** until CI
  runs. GitHub Actions is the first real compile.
- **`hive-jdbc` on a Spring Boot classpath is a known dependency-hell risk.** Its transitive tree
  (Hadoop, Jetty, a second logging backend, old servlet APIs) readily conflicts with Boot's managed
  versions. Exclusions are already in `analytics-api/pom.xml`; if the API fails to start with a
  `LinkageError` or duplicate SLF4J binding, look there first.
- **The Hive images are the least certain part of `docker-compose.yml`.** `apache/hive:4.2.0` and
  `apache/hive:standalone-metastore-4.2.0` were both confirmed to exist on Docker Hub, but the
  metastore/HiveServer2 pair was **not** actually started and its env-var configuration is
  unverified. Expect to iterate on it.
- The Spark master/worker containers are provided for realism; the streaming job is normally run
  via `spark-submit` and is not wired into compose as a service yet.
