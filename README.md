# Real-Time E-Commerce Analytics Platform

A streaming analytics pipeline: Kafka to Spark Structured Streaming, fanned out to Redis for the
live path and Hive/Parquet for the archive, served by a Spring Boot REST and WebSocket API with a
live dashboard.

It computes windowed revenue, order volume, unique users and a browsing funnel across three
dimensions (global, category, region), flags anomalous windows with a rolling z-score detector, and
pushes updates to a browser as they are written.

Author: Shreya Kumari ([Artic853](https://github.com/Artic853)). MIT licensed.

**Read [Status and limitations](#status-and-limitations) before evaluating anything here.** The
code has never been compiled against its real dependencies and no cluster has ever run it. That
section says exactly what is verified and what is not.

---

## Build verification

Use JDK 21 and Maven 3.9+. Run `mvn -B -ntp verify -DskipITs=true` for a local build. With Docker available, repeat with `-DskipITs=false` for Testcontainers. The CI runner uses `-s .github/maven-settings.xml` to read Maven Central through Google's mirror after the primary endpoint returned HTTP 429. Omit that option to use your own Maven settings. The test and packaging jobs propagate Maven failures even when saving logs through `tee`.

The supplied Compose stack publishes service ports on loopback. Keep its sample credentials local. Verify ingestion, dashboard updates and restart recovery before considering a shared deployment.

## Contents

- [Architecture](#architecture)
- [Two processes, not one](#two-processes-not-one)
- [Modules](#modules)
- [The dashboard](#the-dashboard)
- [Running it](#running-it)
- [Engineering decisions](#engineering-decisions)
- [Status and limitations](#status-and-limitations)
- [Documentation](#documentation)

---

## Architecture

```mermaid
flowchart LR
    subgraph produce["Ingest"]
        EP["event-producer<br/>synthetic events"]
        K[("Kafka<br/>ecommerce.events<br/>KRaft, no Zookeeper")]
    end

    subgraph spark["streaming-job — one Spark driver, three queries"]
        Q1["raw-events<br/>Append, 60s trigger"]
        Q2["hot-metrics<br/>Update, 10s trigger"]
        Q3["final-metrics<br/>Append, watermark-closed"]
        AD["AlertDetector<br/>rolling z-score"]
    end

    subgraph store["Storage"]
        R[("Redis<br/>metrics:dim:value:windowStart<br/>TTL 1h")]
        DL[["dead-letter<br/>JSON + reason"]]
        H[("Hive / Parquet<br/>raw_events<br/>windowed_metrics")]
    end

    subgraph serve["analytics-api — Spring Boot"]
        API["REST + WebSocket"]
        DASH["dashboard<br/>static/index.html"]
    end

    EP -->|"key = orderId"| K
    K --> Q1
    K --> Q2
    K --> Q3

    Q1 -->|"parse + validate"| H
    Q1 -->|"rejected records"| DL
    Q2 --> AD
    AD -->|"anomaly flag"| R
    Q2 -->|"foreachPartition SETEX"| R
    Q3 --> H

    R -->|"SCAN + MGET"| API
    H -->|"JDBC via HiveServer2"| API
    API -->|"keyspace notifications"| DASH
```

Three independent streaming queries read the same topic. That is deliberate and it costs three sets
of consumers and roughly three times the ingress bandwidth; what it buys is failure isolation (a
metastore outage stops the archive and leaves the dashboard updating), independent trigger
intervals, and independent replay. The reasoning, including why one query cannot do this job, is in
[`docs/STREAMING.md`](docs/STREAMING.md#three-queries-and-why-not-one).

**Delivery semantics, stated honestly:** the Redis path is effectively exactly-once because every
write is a full-snapshot `SETEX` on a key derived from `(dimension, value, windowStart)`, so a
replayed batch rewrites the same keys with the same values. The Hive path is effectively-once with
a real gap — per-batch commit markers make a replayed batch skip itself, but a crash *between*
writing the data files and writing the marker leaves duplicate rows. That window is milliseconds
wide and it is not zero. Closing it properly needs a table format whose data and metadata commit
atomically (Delta, Iceberg), which is the upgrade path and is out of scope here. What is not
acceptable is calling plain Parquet appends transactional.

---

## Two processes, not one

The streaming job and the REST API are **separate deployables that share no process**. They
communicate only through Redis and Hive. This is the single most important structural decision in
the repository, and it is the one the tutorials this project started from get wrong.

The tempting shortcut is to start a `SparkSession` inside the Spring Boot application: one JAR, one
container, one thing to deploy, and the API can read the streaming DataFrame directly. It is worse
in four specific ways.

- **It welds two incompatible scaling axes together.** There is exactly one Spark driver, because
  the driver owns the streaming queries' state and their checkpoints. So the fused process can
  never have more than one replica — and the API is a latency-sensitive HTTP service that should
  scale with request load. The HPA in `kubernetes/base/analytics-api.yaml` scales the API from 2 to
  6 replicas. There is no version of that operation you can perform on a Spark driver.
- **Every API restart becomes a stream restart.** Deploying a fix to a JSON response would stop
  three streaming queries, and bringing them back means checkpoint recovery, state store reload and
  replaying the in-flight batch — which re-runs every at-least-once side effect in it. Routine
  deploys would have data consequences.
- **A data-plane workload shares a heap with a request path.** Executors do the heavy lifting, but
  the driver still holds coordination state, the anomaly detector's ring buffers, and one bounded
  collect per batch. Put that in the same JVM as Tomcat's thread pool and a large batch turns into
  request latency, or a GC pause turns into dropped WebSocket sessions. Worse, a driver OOM — which
  a streaming job is always one bad config change away from — takes the dashboard down with it.
- **It makes the failure model incoherent.** Right now, HiveServer2 going down produces a
  `DEGRADED` API that still serves the live dashboard, and Redis going down takes the API out of
  its load balancer while the job keeps archiving to Hive. Each component fails on its own. Fused,
  every failure is one failure.

The cost of the separation is real and worth naming: an extra hop through Redis, a wire contract to
keep in sync ([`docs/EVENT_SCHEMA.md`](docs/EVENT_SCHEMA.md) is normative for exactly this reason),
and two things to deploy instead of one. That is the trade, taken knowingly.

The Kubernetes manifests express it directly: the job is a `SparkApplication` handled by the
Kubeflow Spark Operator, the API is a `Deployment` with a `Service` and an `HPA`, and neither knows
the other exists.

---

## Modules

Four Maven modules, three of them deployable.

| Module | Deployable | What it is | Why it is separate |
|---|---|---|---|
| `common` | no | `OrderEvent`, `Metrics`, `EventType` as plain Java records | **Zero dependencies, no serialization annotations.** Spark 4.2 brings Jackson 2 (`com.fasterxml.jackson`); Spring Boot 4.1 uses Jackson 3 (`tools.jackson`). An annotation here would bind `common` to one of them and drag that version onto both classpaths. So it stays neutral, each side does its own binding, and `docs/EVENT_SCHEMA.md` is what keeps the bindings identical |
| `event-producer` | yes | Standalone Kafka producer generating synthetic traffic, with a deliberate burst injector | It is the load, not the system. In a real deployment it does not exist — events come from the storefront |
| `streaming-job` | yes | Spark Structured Streaming: parse, validate, window, aggregate, detect, sink | It is a Spark driver, with a driver's lifecycle. See [Two processes, not one](#two-processes-not-one) |
| `analytics-api` | yes | Spring Boot REST + WebSocket, and the dashboard it serves | It is an HTTP service that scales with request load |

Inside `streaming-job`, a deliberate second split: `AlertDetector`, `RollingWindowStats`,
`JobConfig`, `MetricsJson` and `ProgressSnapshot` have **no Spark imports at all**. Everything whose
correctness is arithmetic rather than plumbing was kept free of Spark so it can be unit tested in
milliseconds without a cluster, and so that a change to it fails a test rather than a dashboard.
That is why the anomaly detector is the one part of this system with genuinely meaningful test
coverage — see [Status and limitations](#status-and-limitations).

---

## The dashboard

![The analytics dashboard: revenue by category, order volume per window, an anomaly feed and a top-products panel](docs/dashboard.png)

**This screenshot was rendered against a mock server, not against a running pipeline.** The
dashboard's markup, layout, chart rendering, table toggles, theme switching, empty state, polling
fallback and disconnected state were all exercised in Chromium against a mock that serves the exact
response shapes and WebSocket protocol in [`docs/API.md`](docs/API.md) — so what you are looking at
is a real rendering of real front-end code. The *numbers* in it came from the mock. No pipeline has
ever produced them, and nothing in this repository should be read as claiming otherwise.

What the page does when it is connected to a real API is described in `docs/API.md`: it holds a
WebSocket to `/ws/metrics`, the server pushes on Redis keyspace notifications as the streaming job
writes keys, and it falls back to polling when notifications are unavailable. When a backend has no
data the panel says so rather than drawing a zero — the distinction between "nothing happened" and
"nothing is working" is one the UI is careful about.

---

## Running it

### Locally, with Docker Compose

```bash
python3 scripts/check-ports.py   # assert no host port collisions before starting
docker compose up -d
```

Then open <http://localhost:8082/>.

Host ports: Postgres 5432, Redis 6379, Spark master 7077 and UI 8080, Spark worker UI 8081,
**API 8082**, Hive Metastore 9083, Kafka 9092, HiveServer2 10000 and UI 10002. The API is on 8082
deliberately — 8080 and 8081 belong to the Spark master and worker UIs, and publishing the API on
8080 is the collision this layout exists to avoid.

The streaming job is not a compose service. Spark is `provided` in its POM, so it is submitted:

```bash
mvn -B verify -DskipTests   # or: mvn -B verify  to run the unit tests

spark-submit \
  --class com.analytics.streaming.StreamingJob \
  --master spark://localhost:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  streaming-job/target/streaming-job-1.0.0-SNAPSHOT.jar \
    --bootstrap-servers kafka:29092 \
    --redis-host redis \
    --metastore-uris thrift://hive-metastore:9083 \
    --checkpoint /tmp/rt-analytics/checkpoints
```

Note `kafka:29092`, not `localhost:9092`. The broker advertises two listeners: containers reach it
on the internal one, the host reaches it on the external one. Getting this backwards is the classic
"works in the container, times out from the host" failure.

### Building

```bash
mvn -B verify                   # compile + unit tests, no Docker required
mvn -B verify -DskipITs=false   # also run the Testcontainers integration tests, needs Docker
```

Integration tests are named `*IT` and are skipped by default, so a plain `verify` never depends on
a Docker daemon. CI runs them in a separate job, which keeps a Testcontainers or Docker failure
clearly distinguishable from a compilation failure.

### On Kubernetes

```bash
kubectl apply -k kubernetes/overlays/local
kubectl -n rt-analytics port-forward svc/analytics-api 8082:8082
```

Two cluster-scoped prerequisites are not installed by those manifests — the Kubeflow Spark Operator
(for the `SparkApplication` CRD) and metrics-server (for the HPA). The image builds, the
`kind load` commands, what the first five minutes are supposed to look like, and how to tear it
down are all in [`kubernetes/README.md`](kubernetes/README.md).

Static checks over the manifests, no cluster needed:

```bash
pip install pyyaml && python3 kubernetes/verify.py
```

---

## Engineering decisions

The ones worth an interview conversation. Each links to where it is argued in full.

**Event time, never ingestion time.** Windows are computed on the producer's `timestamp` field with
a five-minute watermark. Windowing on Kafka's ingestion time would mean a thirty-second broker
delay does not merely delay the numbers, it moves that revenue into the wrong minute permanently —
and the daily total still reconciles, so nothing looks wrong. Both timestamps are kept on every row
so producer-to-broker delay and pipeline lag can be told apart.
→ [`docs/STREAMING.md`](docs/STREAMING.md#watermarks-and-late-data)

**The watermark is a memory bound, not a correctness setting.** Raising it to an hour does not make
the numbers more correct; it makes the state store hold sixty times as many open windows and delays
everything in Append mode by an hour.
→ [`docs/STREAMING.md`](docs/STREAMING.md#watermarks-and-late-data)

**`foreachPartition`, not `collectAsList`.** The obvious Redis sink pulls the whole micro-batch to
the driver. It works perfectly in a demo and is a driver OOM waiting for the day the dimension
cardinality grows or the job restarts and eats an hour of backlog in one batch — and when the
driver dies it takes every query with it. There is exactly one deliberate collect, of the
*aggregate* rows for anomaly detection, and it is bounded by config because "bounded by
construction" stops being true the moment someone adds a per-product dimension.
→ [`docs/STREAMING.md`](docs/STREAMING.md#the-driver-oom-trap)

**Validate explicitly; never `FAILFAST` in a 24/7 stream.** Permissive JSON parsing turns a schema
violation into a row of silent nulls that corrupts the aggregates. `FAILFAST` turns one malformed
message into a poison pill that kills the query on every restart, because the offending offset is
replayed each time. So: parse permissively, validate against the same invariants the domain model
enforces, and dead-letter the failures with their reason and original bytes.
→ [`docs/STREAMING.md`](docs/STREAMING.md#malformed-records)

**Partition by `(event_date, region)`, not `(region, category)`.** The latter is what the source
guide used and it has no time component, so a query for "yesterday" reads every partition ever
written and prunes nothing — and it is unbounded in the wrong dimension, because categories
accumulate over a product's life while dates accumulate at one per day.
→ [`docs/STREAMING.md`](docs/STREAMING.md#partitioning-date-and-region-not-region-and-category)

**Only `ORDER_CREATED` counts toward revenue.** `PAYMENT_COMPLETED` carries an amount for an order
that was already counted. Summing both is the single easiest way to silently double all revenue in
this system, and the rule lives in one method rather than in each consumer.
→ [`docs/EVENT_SCHEMA.md`](docs/EVENT_SCHEMA.md#eventtype)

**`BigDecimal` and `DecimalType(12,2)`, never `double`.** Binary floating point cannot represent
most decimal currency values exactly, so summing millions of `double` amounts produces revenue
figures that do not reconcile against the source.
→ [`docs/EVENT_SCHEMA.md`](docs/EVENT_SCHEMA.md#amount--read-this-before-writing-a-consumer)

**The anomaly detector is an object, and it never scores an open window.** The guide this came from
called its detector statically, so the baseline lived in static state — unconfigurable per
deployment, un-resettable between tests, shared across every test in a JVM so that test order
changed the results. And in Update mode a window is re-emitted many times as it fills; scoring a
three-second sliver against a baseline of complete minutes fires on every batch. The cooldown is
measured in *event* time so that a replay from a checkpoint produces the same alert stream as the
original run.
→ [`docs/STREAMING.md`](docs/STREAMING.md#anomaly-detection)

**`DEGRADED` is a real status, mapped to HTTP 200.** A Hive outage must not report the whole API as
down: `/actuator/health/readiness` covers the hot path only, so a warehouse outage leaves the pod in
its load balancer serving the live dashboard, while the status is still visible and still not `UP`.
Nothing is hidden; it is reported at the right severity. Restarting the API would not restart
HiveServer2.
→ [`docs/API.md`](docs/API.md#get-healthz-and-actuatorhealth)

**`SCAN`, never `KEYS`.** `KEYS` is O(N) and blocks the single-threaded server for the duration, so
one dashboard request can stall every other client. The scan is additionally bounded by a hard key
cap that surfaces as `scanTruncated` in the response rather than as an unbounded number of round
trips.
→ [`docs/API.md`](docs/API.md#scan-never-keys)

**The funnel is called a window ratio, because that is what it is.** View, cart and order counts are
aggregated in the same pass and the ratios derived from them — but the users who viewed in a window
are not necessarily the users who ordered in it. A true cohort conversion rate needs per-user
sessionisation and a stream-stream join with a long watermark. The ratio is what an operations
dashboard actually watches; calling it what it is beats quietly presenting it as something else.
→ [`docs/STREAMING.md`](docs/STREAMING.md#the-funnel)

**Kafka runs in KRaft mode with no Zookeeper — and the hand-rolled StatefulSet should be replaced
by Strimzi for anything real.** The judgement, and the five specific things a StatefulSet cannot do
(rolling restarts that respect in-sync replicas, partition reassignment on scale-out, safe
scale-in, quorum membership changes, certificate rotation), are argued in full in
[`kubernetes/README.md`](kubernetes/README.md#kafka-a-hand-rolled-statefulset-and-why-you-should-replace-it-with-strimzi).

---

## Status and limitations

This section is deliberately blunt, and it is the one to read first if you are evaluating this
repository.

**Nothing in this repository has ever been compiled against its real dependencies.** It was written
in an environment with no access to Maven Central and no local Maven repository cache. Only
`common` and the pure-JDK producer classes were compiled and executed locally, with `javac` against
the real JDK 21. Everything touching Spark, Kafka, Jackson, Spring Boot or Testcontainers is
type-unverified. GitHub Actions is the first genuine compile this code will ever receive, and until
that workflow is green, "it compiles" is an assumption and not a fact.

**No cluster has ever run any of this.** Not Kubernetes, not Docker Compose, not `spark-submit`. No
container image in this repository has been built, because there was no Docker daemon either. The
manifests in `kubernetes/` parse, their image tags were confirmed to exist against the Docker Hub
tag API, their `apiVersion`s were confirmed current against the Kubernetes deprecation guide, and
`kubernetes/verify.py` asserts nine structural properties over them — but "well-formed and
internally consistent" is a much weaker claim than "it comes up", and only the first is supported.
`kubectl apply --dry-run=server`, which is what would validate these against real API schemas and
CRDs, has not been run.

**The Hive layer is the least verified part of the stack, and always has been.** Both Hive image
tags exist on Docker Hub, but the metastore and HiveServer2 pair has never been started and its
environment-variable configuration is unverified. `hive-jdbc` on a Spring Boot 4 classpath is a
known dependency-hell risk — its transitive tree pulls Hadoop, Jetty, a second logging backend and
old servlet APIs — and the exclusions guarding against that are reasoned, not tested. The Hive SQL
has never been executed against a real HiveServer2. Everything downstream of Hive is designed
around this: the API reports `DEGRADED` rather than `DOWN` when the batch path is unavailable, and
the whole live path works with Hive switched off.

**There are no benchmark numbers in this repository, because nothing has been measured.** No
throughput figure, no latency percentile, no records-per-second. Not "approximately", not "up to".
The pipeline has never processed a single event.

**What *is* verified, precisely:**

- Every `.java` file parses under the real javac 21 grammar, and every source type-checks under
  `javac -Xlint:all` against hand-written stubs of the third-party APIs. That proves imports,
  generics, overload resolution and checked exceptions are internally consistent. It does not prove
  the stubs match the real libraries.
- Every pinned dependency version was confirmed to exist by fetching its directory listing on
  Maven Central, and every Docker image tag by querying the Docker Hub tag API. Dates and the
  method are in [`docs/VERSIONS.md`](docs/VERSIONS.md).
- The Redis key layout was round-tripped programmatically between `common`'s `Metrics.redisKey()`
  and `streaming-job`'s `MetricsJson.toJson()` — both pure JDK, so both were actually compiled and
  executed — including byte-identical JSON assertions.
- **The anomaly detector's behaviour is unit-tested, and this is the one part of the system with
  meaningful test coverage.** `AlertDetectorTest` asserts that the warm-up period suppresses
  alerts, that a spike is scored only once its window closes and not while it is still filling,
  that a 12x revenue spike against a stable baseline lands on `CRITICAL` with a z-score above the
  critical threshold, that revenue falling to zero is reported as a `DROP` rather than as a quiet
  period, and that specific dialled-in z-scores land on the expected rungs of the severity ladder.
  These are assertions about arithmetic in a Spark-free class. **They are unit-tested logic, not
  end-to-end detection**: no alert has ever been raised by a running pipeline, and the tests
  themselves have not been executed either, for the reason at the top of this section.
- The dashboard was rendered in Chromium against a mock server serving the exact response shapes
  and WebSocket protocol in `docs/API.md` — light and dark, 1280px and 390px, empty state, polling
  fallback, disconnected state, no console errors, no horizontal overflow.

**Also known and not fixed:**

- The Spark master and worker containers in `docker-compose.yml` exist for realism; the streaming
  job is submitted by hand and is not wired in as a service.
- `event-producer` has no health endpoint, so its Kubernetes probes can only check that the JVM is
  still PID 1. A producer that is running and silently failing to publish passes them.
- Container uids in the manifests are read from upstream Dockerfiles, not observed in a running
  pod.
- Resource requests and limits are reasoned from the shape of each workload. None are profiled.
- `kubernetes/overlays/cloud` has never been applied and its storage class names are GKE's.

None of this makes the design wrong. It makes the design *unvalidated*, which is a different claim,
and the distinction is the reason this section exists rather than a badge.

---

## Documentation

| Document | What it covers |
|---|---|
| [`docs/EVENT_SCHEMA.md`](docs/EVENT_SCHEMA.md) | **Normative.** The wire contract between all three deployables: topic, key, field-by-field schema, enums, the Redis key layout, compatibility rules |
| [`docs/STREAMING.md`](docs/STREAMING.md) | The Spark job: query topology, delivery semantics, watermarks, output modes, anomaly detection, partitioning, backpressure, checkpoints, what is not tested |
| [`docs/API.md`](docs/API.md) | Every endpoint and response shape, the WebSocket protocol, backpressure and slow clients, graceful degradation, configuration |
| [`docs/RUNBOOK.md`](docs/RUNBOOK.md) | Operating it: a stalled stream, resetting a checkpoint and what it costs, reprocessing from an earlier offset, alert severities, per-component failure modes |
| [`docs/VERSIONS.md`](docs/VERSIONS.md) | Every pinned version, how each was verified, and the traps found while verifying them |
| [`kubernetes/README.md`](kubernetes/README.md) | Apply order, what the first five minutes look like, teardown, and the deployment decisions worth defending |
