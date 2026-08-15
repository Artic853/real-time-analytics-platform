# The Spark Structured Streaming job

How `streaming-job` works, and why it is built this way. This is the reasoning behind the code, not
a tutorial; where a decision was a trade-off rather than an obvious right answer, the trade-off is
stated and the alternative is named.

Last updated: 2026-08-14

---

## Shape of the job

```
                    ecommerce.events (Kafka)
                              |
              +---------------+---------------+
              |               |               |
        raw-events       hot-metrics     final-metrics
        (Append)          (Update)         (Append)
              |               |               |
     parse + validate    window + agg    window + agg
              |               |               |
      +-------+------+        |               |
      |              |        |               |
  Hive/Parquet   dead-letter  |          Hive/Parquet
  raw_events        (JSON)    |        windowed_metrics
                              |
                    +---------+---------+
                    |                   |
              AlertDetector      Redis (SETEX + TTL)
              (driver state)       metrics:{dim}:{value}:{windowStart}
```

Three independent Structured Streaming queries, each with its own checkpoint. They read the same
topic three times. That cost is deliberate and is discussed under
[Three queries](#three-queries-and-why-not-one).

### Classes

| Class | Role | Spark on the classpath? |
|---|---|---|
| `StreamingJob` | `main`, session construction, query wiring | yes |
| `JobConfig` | env + CLI configuration, validated | **no** |
| `EventSchema` | the Spark binding of the wire contract, UDF registration | yes |
| `EventParser` | Kafka source, JSON decode, validation, dead-letter split | yes |
| `MetricsCalculator` | dimension explode, windowed aggregation, funnel | yes |
| `MetricsBatchProcessor` | per-batch detection + Redis publish | yes |
| `AlertDetector` | rolling z-score, severity ladder, cooldown | **no** |
| `RollingWindowStats` | ring-buffer mean / sample standard deviation | **no** |
| `Alert`, `AlertSeverity` | what an anomaly is | **no** |
| `MetricsJson` | the `Metrics` JSON encoder | **no** |
| `ProgressSnapshot` | lag and throughput arithmetic | **no** |
| `RedisMetricsWriter` | `foreachPartition` sink | yes |
| `RedisConnectionPool` | one pooled client per JVM per endpoint | no (Jedis only) |
| `HiveEventWriter` | idempotent Parquet/Hive appends | yes |
| `DeadLetterWriter` | rejected records, with reasons | yes |
| `CommitMarkers` | per-batch commit markers | yes |
| `StreamingMetricsListener` | measured throughput and lag | yes |

The "no Spark" column is a design constraint, not a coincidence. Everything whose correctness is
arithmetic rather than plumbing was kept free of Spark so it can be unit tested in milliseconds
without a cluster, and so a change to it fails a test rather than a dashboard.

---

## Delivery semantics: what this actually guarantees

Short version: **the Redis path is effectively exactly-once, the Hive path is effectively-once with
a small crash window, and the underlying engine is at-least-once throughout.** Anyone who tells you
a Structured Streaming job is exactly-once end-to-end without qualifying the sink is describing the
brochure, not the system.

What Spark itself provides is *replayable input plus deterministic recomputation*: the checkpoint
records the Kafka offset range of every micro-batch before executing it, so after a failure the
batch is replayed from exactly the same offsets and produces exactly the same rows. That gets you
exactly-once *state*, and it is why aggregate values are correct after a restart. It says nothing
about side effects.

`foreachBatch` is documented as at-least-once: a batch can run more than once, and the second run
sees the same data. So the guarantee is a property of what each sink does with a repeated batch:

**Redis — effectively exactly-once.** Every write is `SETEX key ttl value` where the key is derived
from `(dimension, dimensionValue, windowStart)` through `Metrics.redisKey()`, and the value is a
full snapshot of the window. Replaying a batch rewrites the same keys with the same or newer
values. Last write wins, nothing is double-counted, the TTL is simply refreshed. This is why the
value is a snapshot and not a delta: an `INCRBY`-based sink would inflate every counter on every
replay, and the corruption would be invisible because the numbers would still look plausible.

**Hive/Parquet — effectively-once, with an honest gap.** Appending to Parquet is not idempotent, so
each batch writes a marker file named after its `batchId` (`CommitMarkers`), and a batch whose
marker already exists is skipped. That covers the common failure: driver dies, batch replays, sink
notices it already ran. It does **not** cover a crash *between* writing the data files and writing
the marker. That window is milliseconds wide, but it is not zero, and after it the table has
duplicate rows. Closing it properly requires a sink whose data and metadata commit atomically,
i.e. Delta Lake or Iceberg rather than raw Parquet. That is the right production answer and it is
out of scope here; what is not acceptable is pretending plain appends are transactional.

**Kafka to the job — at-least-once, guarded.** `failOnDataLoss` is left at its default of `true`.
It fires when the offsets a checkpoint expects have been aged out by retention, which means events
were skipped. Turning it off silences the alarm and leaves the missing revenue missing.

If the batch path ever needs to reconcile with the hot path, the join key is
`(windowStart, dimension, dimensionValue)` and the tiebreaker is `generatedAt`, which is exactly
why `Metrics` carries a processing-time field distinct from the window bounds.

---

## Watermarks and late data

- **Window:** tumbling, one minute by default (`WINDOW_DURATION`). Matches the `Metrics` example in
  the contract.
- **Watermark:** five minutes of allowed lateness (`WATERMARK_DELAY`), on the event's own
  `timestamp` field.

The watermark is the engine's promise about *how long state is kept*. Spark tracks the maximum
event time it has seen and holds a window's state until
`max event time seen - 5 minutes > window end`. Once that is true, the window's state is dropped
and any record that arrives for it afterwards is silently discarded.

Two consequences worth being blunt about:

1. **The watermark is a memory bound, not a correctness setting.** Raising it to an hour does not
   make the numbers "more correct"; it makes the state store hold sixty times as many open windows
   for every dimension value, and it delays anything running in Append mode by an hour. Five
   minutes is chosen to comfortably cover producer retries and broker hiccups while keeping the
   state store small enough to sit in memory.
2. **Late data past the watermark is dropped, not counted late.** A record that turns up seven
   minutes after its window closed does not move the total. It is still archived to the raw table
   by the `raw-events` query, which applies no watermark at all, so the batch path can always
   recompute the true figure. That asymmetry is the design: the hot path optimises for freshness
   and bounded memory, the archive optimises for completeness.

The event time is the producer's `timestamp` field, never Kafka's ingestion time. Windowing on
ingestion time would mean a thirty-second broker delay does not merely delay the numbers, it moves
that revenue into the wrong minute permanently, and the daily total still reconciles so nothing
looks wrong. Both timestamps are kept on every row (`event_time` and `ingest_time`) so that
producer-to-broker delay and pipeline lag can be told apart.

---

## Output modes

| Query | Mode | Why |
|---|---|---|
| `raw-events` | Append | No aggregation. Every record is final on arrival. |
| `hot-metrics` | **Update** | Publishes a window while it is still filling, so the dashboard is live. Append would hold every window back until the watermark passed it, which makes a "real-time" dashboard structurally five minutes stale. |
| `final-metrics` | **Append** | Emits each window exactly once, after the watermark closes it. This is the only mode that can feed an append-only table without writing several contradictory rows per window. |

Update mode is what forces two details elsewhere: the Redis sink has to be idempotent (it is, by
key construction), and the anomaly detector must not score a window that is still open.

---

## Anomaly detection

`AlertDetector` keeps, per `(dimension, dimensionValue, metric)` key, a ring buffer of the last 30
**complete** windows. A candidate window is scored as
`z = (value - mean) / max(sd, 0.02 * |mean|)`, with the candidate excluded from its own baseline.

Design points, each of which is a bug avoided:

- **It is an object with a constructor, not a static method.** The guide this project came from
  called its detector statically, so the baseline lived in static state: unconfigurable per
  deployment, un-resettable between tests, and shared across every test in a JVM so that test order
  changed the results. Detection is inherently stateful; the state belongs to an instance a caller
  owns.
- **Open windows are never scored.** In Update mode a window is re-emitted many times as it fills.
  Scoring a three-second sliver against a baseline of complete minutes fires on every batch. A
  window is scored only when a strictly later window appears for that key, or when
  `advanceTo(newest window in this batch)` declares it complete.
- **`advanceTo` also covers silence.** A key that stops producing rows entirely would otherwise
  never be finalised and never scored, so the single most alertable failure — "this category has
  stopped selling" — would be the one the detector could not see.
- **The standard deviation is floored** at 2% of the mean. A perfectly flat baseline has zero
  variance, and dividing by it makes any change at all an infinite z-score.
- **Sample standard deviation (`n-1`), not population.** The population denominator understates
  spread and inflates every z-score.
- **The cooldown is measured in event time.** Ten minutes by default, per key. A wall-clock cooldown
  would make a replay from a checkpoint emit a completely different alert stream from the original
  run, which makes backfills useless for testing. An escalation to a strictly higher severity is
  exempt, because suppressing an escalation is how a WARNING about a wobble hides the CRITICAL
  behind it.
- **Revenue and order volume are scored separately.** A pricing bug moves revenue without moving
  volume; a bot moves volume without moving revenue. Watching only their product hides both.

Severity ladder: `|z| >= 3.0` WARNING, `>= 4.5` SEVERE, `>= 6.0` CRITICAL, all configurable. Against
the producer's `--burst` injection (12x volume and value on one category for 20 seconds) the
observed z-score is in the tens, comfortably CRITICAL; that case is a unit test, not a hope.

The alert also flips the `anomaly` flag on the cached `Metrics` row and rewrites that one Redis key.
It has to be a rewrite rather than a flag set in place, because by the time a window can be scored
the Update-mode aggregation has stopped emitting it.

---

## The funnel

View, cart and order counts are aggregated in the same pass as revenue, and the three ratios are
derived from them. These are **window ratios, not cohort conversion rates**: the users who viewed
in a window are not necessarily the users who ordered in it. A true conversion rate needs per-user
sessionisation and a stream-stream join with a long watermark, which is a materially more expensive
job. The ratio is the number an operations dashboard actually watches; calling it what it is beats
quietly presenting it as something it is not.

The funnel is **not** published into the `metrics:` Redis namespace. The contract fixes
`dimension` to `GLOBAL`, `CATEGORY` or `REGION` and fixes the shape of the value, so inventing a
`FUNNEL` dimension would break any reader that scans that namespace. The funnel columns ride along
in the `windowed_metrics` Hive table instead.

---

## Partitioning: date and region, not region and category

Files per day in a partitioned streaming sink is roughly:

```
batches per day  x  distinct partition values touched per batch  x  tasks holding each value
```

With the 60 second trigger on `raw-events` that is 1,440 batches a day. `spark.sql.shuffle.partitions`
is set to 8 (Spark's default of 200 sizes a batch job, not a micro-batch every ten seconds, and
would multiply everything below by 25).

- **`(event_date, region)`** — 5 region directories under one date directory. On the order of
  1,440 x 5 files a day before compaction. Large, but a daily compaction job fixes it, and the two
  keys are the two things essentially every dashboard query filters on.
- **`(event_date, region, category)`** — six times as many files, each six times smaller, for no
  additional pruning on queries that were already filtering by time and region first. Once files
  fall well below the block size, Parquet's row-group statistics, dictionary encoding and predicate
  pushdown all stop earning their keep.
- **`(region, category)`, which is what the source guide used** — defensible in the abstract, wrong
  here for two specific reasons. It has **no time component**, so a query for "yesterday" reads
  every partition ever written and prunes nothing; and it is unbounded in the wrong dimension,
  because categories accumulate over a product's life while dates accumulate at a fixed rate of one
  per day.

Date first, then one low-cardinality dimension. `category` stays a regular column: filtering on a
non-partition column still works, it just costs a scan of the already-pruned partitions, and
Parquet's column statistics make that scan cheap.

`windowed_metrics` is partitioned by `(metrics_date, dimension)` — three values a day, and
`dimension` is the first thing every query against it filters on.

---

## The driver OOM trap

The usual way to write a Redis sink is:

```java
for (Row row : batch.collectAsList()) {   // <-- no
    jedis.set(key(row), json(row));
}
```

`collectAsList()` pulls the entire micro-batch onto the driver. It works perfectly in a demo and it
is a driver OOM waiting for the day the dimension cardinality grows, the trigger interval is raised,
or the job restarts and eats an hour of backlog in one batch. The driver's heap is sized for
coordination, not for data, and when it dies it takes every query in the application with it. It
also funnels the whole write through one JVM and one connection, so throughput is capped by the
driver no matter how many executors exist.

`RedisMetricsWriter` uses `foreachPartition`: each partition is written by the executor that already
holds it, in parallel, over a connection borrowed from a JVM-wide pool. Constructing a client inside
the closure instead would build one per partition per batch — at a ten second trigger with eight
partitions that is close to 200,000 connections a week — so the pool lives in a static map keyed by
host and port (`RedisConnectionPool`).

**One collect is deliberate and is not the same trap.** `MetricsBatchProcessor` pulls the
*aggregate* rows to the driver for anomaly detection. The distinction is cardinality: the events in
a batch are unbounded, while the aggregates are (dimension values) x (open windows) — six
categories plus five regions plus one global slice, times a handful of windows. Detection is
sequential and stateful across batches, so there is nothing to distribute. The collect is still
bounded by `ANOMALY_MAX_ROWS_PER_BATCH`, because "bounded by construction" stops being true the
moment somebody adds a per-product dimension, and the failure should then be a loud warning about
skipped detection rather than a dead driver.

---

## Malformed records

The contract recommends `FAILFAST` over `PERMISSIVE` parsing, and its reasoning is right:
permissive parsing turns a schema violation into a row of silent nulls that quietly corrupts the
aggregates. This job takes the same position by a different route.

`FAILFAST` inside a 24/7 stream means one malformed byte sequence from any producer, ever,
terminates the query — and keeps terminating it on every restart, because the offending offset is
replayed each time. That is a poison pill, not a safety feature.

So: parse permissively, then **validate explicitly** against the same invariants `OrderEvent`'s
constructor enforces, and route failures to a dead-letter path with the reason and the original
bytes attached. Nulls never reach an aggregate — the property `FAILFAST` was protecting — and a bad
message costs one dead-letter row instead of an outage. Rejected records are counted through a Spark
accumulator, logged every batch, and can be replayed once the producer is fixed.

`eventType` is validated strictly against `common`'s enum, exactly as the contract requires.
`category` and `region` are checked for presence but not for membership: the contract makes a new
`EventType` a breaking change and says nothing of the sort about categories, so a new product line
must not dead-letter itself.

Dead-letter records are written as JSON, not Parquet. They are read by a human, a handful at a time,
usually while working out which producer is broken, and imposing a schema on data whose defining
property is that it did not match one is not a service to anybody. They are partitioned by
*ingestion* date, because the event time of a rejected record may be missing, unparseable, or the
very reason it was rejected.

---

## Checkpoints and recovery

Every query gets its own checkpoint directory under `CHECKPOINT_LOCATION`. This is not tidiness:
the offset log, commit log and state store are per-query, and two queries sharing a directory is
corruption, not a collision.

What a checkpoint holds, and what each part does on restart:

- **`offsets/`** — the Kafka offset range of each batch, written *before* the batch runs. This is
  what makes replay deterministic.
- **`commits/`** — which batches completed. On restart, the last batch with an offset entry but no
  commit entry is re-executed from the same offsets.
- **`state/`** — the windowed aggregation state, so a restart resumes with partially-filled windows
  intact instead of starting the current minute from zero.
- **`sink-commits/`** — this job's own per-batch markers for the Hive sink.

Practical consequences:

- `startingOffsets` is consulted **only when a query has no checkpoint**. Setting it to `earliest`
  does not mean "reprocess the topic on every restart"; it means "start from the beginning the
  first time". To genuinely reprocess, delete the checkpoint — and understand that the Hive sink's
  markers are inside it, so deleting the checkpoint also re-enables duplicate archive writes.
- **Changing the query's logic can invalidate the state.** Adding a grouping key, changing the
  window length or changing the aggregation columns changes the state schema; Spark will refuse to
  restart, or restore state that no longer means what it says. A schema-affecting change is a new
  checkpoint directory and a deliberate backfill, not a redeploy.
- The job installs a shutdown hook that stops queries on SIGTERM, so a rolling restart lets the
  in-flight batch finish and commit. Nothing is lost without it — the checkpoint replays the batch —
  but every at-least-once side effect in that batch then happens twice.
- Checkpoints must live on storage that survives the driver: HDFS, S3, a PVC. A checkpoint on the
  container's local disk is a checkpoint that exists exactly until the pod is rescheduled.

---

## Backpressure

Structured Streaming has **no automatic backpressure**. The DStreams-era
`spark.streaming.backpressure.enabled` does not apply here and setting it does nothing. Left alone,
the engine pulls whatever Kafka has available into the next micro-batch, so after an outage it will
happily try to process an hour of backlog in one batch and OOM the executors doing it.

The control is `maxOffsetsPerTrigger` (`KAFKA_MAX_OFFSETS_PER_TRIGGER`), which caps records per
batch and turns recovery into bounded steps. It is off by default because the right value depends on
executor memory, and a wrong value silently throttles a healthy stream.

How to reason about it, using numbers the job actually measures
(`StreamingMetricsListener` -> `ProgressSnapshot`, logged and published to
`stream:progress:{queryName}` in Redis):

- **`processedRowsPerSecond` >= `inputRowsPerSecond`** — keeping up. The batch duration is
  irrelevant as long as this holds.
- **`processedRowsPerSecond` < `inputRowsPerSecond`, sustained** — the backlog grows without bound
  and so does the lag. Two fixes: more parallelism (executors and Kafka partitions together, since
  partitions cap useful parallelism), or less work per row.
- **`triggerExecution` approaching the trigger interval** — batches are about to start queueing.
  The trigger interval is a floor, not a schedule: Spark starts the next batch immediately if the
  previous one overran.
- **End-to-end lag** (`batchTimestamp - max event time`) is the number to alert on. It is what
  "how stale is the dashboard" actually means, and it includes time spent sitting in Kafka, which
  batch duration does not.
- **Watermark lag** is reported separately and is always larger by the allowed lateness. Merging
  the two is how somebody concludes the pipeline is five minutes behind when it is two seconds
  behind and correctly configured.

A useful counter-intuition: raising the trigger interval usually *increases* throughput (bigger
batches, less per-batch overhead) while increasing latency. Lowering it does the opposite, and below
a couple of seconds the per-batch overhead dominates and throughput falls off a cliff.

---

## Three queries, and why not one

One query whose `foreachBatch` does everything is impossible here: a windowed aggregation with a
watermark is streaming state, and the batch `Dataset` inside `foreachBatch` has none. Merging
`hot-metrics` and `final-metrics` is also not possible with these sinks, because one needs Update
semantics and the other needs each window emitted exactly once.

The cost is that the topic is consumed three times: three sets of consumers, three checkpoints,
roughly three times the ingress bandwidth. What that buys:

- **Failure isolation.** A metastore outage stops the archive; the dashboard keeps updating.
- **Independent triggers.** The archive runs on 60 seconds and writes larger files; the hot path
  runs on 10 seconds for freshness.
- **Independent replay.** The archive can be backfilled without touching the hot path's state.

The alternative worth knowing about: with a table format that supports atomic upserts (Delta,
Iceberg), `final-metrics` disappears and `hot-metrics` merges into the table directly. That is the
upgrade path, and it removes the duplicate-window problem and the `CommitMarkers` gap in one move.

---

## Configuration

Every knob comes from an environment variable with a documented default and a matching CLI flag,
resolved lowest-precedence first: default, then environment, then flag. `--help` prints the full
list; see `JobConfig` for the authoritative table.

**The Spark master is deliberately unset.** `SparkSession.Builder.master(...)` is called only when
`SPARK_MASTER_URL` or `--master` is explicitly provided. A master hardcoded in source overrides
what the operator passed to `spark-submit` and makes the artifact undeployable anywhere else.

Settings worth calling out:

| Setting | Value | Why |
|---|---|---|
| `spark.sql.session.timeZone` | `UTC` | Window boundaries are computed in the session time zone. On a driver in `Asia/Kolkata` a daily window starts at 18:30 UTC and quietly stops lining up with everyone else's. |
| `spark.sql.shuffle.partitions` | 8 | See the partitioning arithmetic above. |
| `spark.sql.streaming.metricsEnabled` | `true` | Exposes per-query metrics to Prometheus/JMX, the same numbers the listener logs. |
| `spark.sql.streaming.stateStore.providerClass` | unset | RocksDB is worth switching to when open windows x dimension values gets large; pointless overhead when it does not. |

### Submitting

```bash
spark-submit \
  --class com.analytics.streaming.StreamingJob \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  streaming-job/target/streaming-job-1.0.0-SNAPSHOT.jar \
    --bootstrap-servers kafka:29092 \
    --redis-host redis \
    --metastore-uris thrift://hive-metastore:9083 \
    --checkpoint hdfs:///checkpoints/rt-analytics
```

Spark is `provided`; the uber-jar carries only `common`, Jedis and this module. `spark-sql-kafka`
comes from `--packages`, which is why the shade plugin's `ServicesResourceTransformer` matters: it
concatenates `META-INF/services` entries instead of letting one jar's copy overwrite another's, and
without it the Kafka source fails to resolve at runtime with "Failed to find data source: kafka".

---

## Testing, and what is not tested

| Level | What it covers | Needs |
|---|---|---|
| `RollingWindowStatsTest`, `AlertDetectorTest`, `JobConfigTest`, `MetricsJsonTest`, `ProgressSnapshotTest` | All the arithmetic: z-scores, warm-up, cooldown, escalation, drop detection, the producer's burst, config precedence and validation, exact JSON bytes, lag maths | nothing |
| `EventSchemaTest` | The Spark schema against the contract, field by field | Spark on the classpath, no session |
| `MetricsCalculatorTest` | The real aggregation in local mode over a bounded batch: revenue rule, three dimensions in one pass, event-time windows, funnel ratios | local Spark |
| `StreamingPipelineLocalTest` | A real streaming query: file source, watermark, windowed state, `foreachBatch`, dead-letter routing, survival of poison records. `Trigger.AvailableNow` keeps it deterministic | local Spark |
| `StreamingJobKafkaIT` | The Kafka connector itself: offsets, casts, `earliest`, end to end | Docker, failsafe, `-DskipITs=false` |

Not covered by automated tests, and known:

- **The Redis sink's write path.** Its key construction and JSON are unit tested; the actual
  `SETEX` against a server is not. A Testcontainers Redis test is the obvious addition.
- **Recovery.** Killing a driver mid-batch and asserting that the replay neither loses nor
  duplicates is a real test worth writing and is not written here.
- **The Hive sink against a real metastore.** Exercised in local path mode only.

Local-mode Spark tests need the JDK module options that `spark-submit` normally supplies; they are
in this module's surefire and failsafe configuration. Without them a SparkSession cannot start on
JDK 17+, and the failure looks like a Spark bug rather than a missing JVM flag.
