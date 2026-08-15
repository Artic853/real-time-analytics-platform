# Runbook

How to operate this system: what to look at when it is misbehaving, which procedures are safe,
which ones cost you something, and what each component actually does when it fails.

**None of these procedures has ever been executed.** No cluster has run this stack. This is a
runbook written from the design and the source, not from an incident. Treat the *reasoning* as the
useful part — the specific commands are inferred from the manifests and the code, and the first
person to run them should expect to correct some of them. Where a step is genuinely uncertain it
says so rather than reading confidently.

Last updated: 2026-08-15.

---

## Contents

- [Triage: the first five minutes](#triage-the-first-five-minutes)
- [The stream has stalled](#the-stream-has-stalled)
- [Resetting a checkpoint](#resetting-a-checkpoint)
- [Reprocessing from an earlier offset](#reprocessing-from-an-earlier-offset)
- [Alert severities](#alert-severities)
- [Failure modes by component](#failure-modes-by-component)
- [Command appendix](#command-appendix)

---

## Triage: the first five minutes

Three questions, in this order. They are ordered so that each one's answer tells you whether the
next one is worth asking.

**1. Is the dashboard stale, or is it empty?**

```bash
curl -s localhost:8082/healthz | jq
curl -s localhost:8082/actuator/health | jq '.status, .components | keys'
```

- `healthz` returns 200 and `actuator/health` says `UP` → the API is fine. The problem is upstream.
- `actuator/health` says `DEGRADED` → a backend is unavailable but the service is deliberately
  still serving. Look at which contributor is unhappy. `hive` `DEGRADED` affects only the batch
  panel; `hotMetrics` `DEGRADED` means Redis is reachable but empty or stale, which means the
  streaming job is not writing.
- `actuator/health` says `DOWN` → Redis is unreachable. That is the one backend the API cannot
  serve around, and the pod will have been taken out of its Service by the readiness probe.
- `healthz` does not answer at all → the API process is gone. Everything else is a distraction
  until it is back.

`hotMetrics` reporting `DEGRADED` while Redis is `UP` is the important case and the one a naive
health check misses: a perfectly healthy Redis holding no `metrics:*` keys means the pipeline is
dead, and a check that reports `UP` in that state tells you the opposite of what is true.

**2. Is the streaming job running, and is it making progress?**

Running is not the same as progressing. Check both.

```bash
kubectl -n rt-analytics get sparkapplication streaming-job \
  -o jsonpath='{.status.applicationState.state}{"\n"}'
# RUNNING | SUBMITTED | FAILED | SUBMISSION_FAILED | COMPLETED

kubectl -n rt-analytics get pods -l app.kubernetes.io/component=spark-driver
kubectl -n rt-analytics get pods -l app.kubernetes.io/component=spark-executor
```

`COMPLETED` on a streaming job is a failure, not a success. `StreamingJob` blocks on
`awaitAnyTermination()`, so a clean exit means a query stopped.

Then progress, which the job publishes to Redis for exactly this purpose:

```bash
kubectl -n rt-analytics exec -it redis-0 -- redis-cli GET stream:progress:hot-metrics
kubectl -n rt-analytics exec -it redis-0 -- redis-cli GET stream:progress:raw-events
kubectl -n rt-analytics exec -it redis-0 -- redis-cli GET stream:progress:final-metrics
```

Each is a `ProgressSnapshot` written by `StreamingMetricsListener`. The fields that matter are
`inputRowsPerSecond`, `processedRowsPerSecond`, `batchId` and the lag figures.

**3. Are events actually arriving?**

```bash
kubectl -n rt-analytics exec -it kafka-0 -- \
  /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server localhost:9092 --topic ecommerce.events
```

Run it twice, thirty seconds apart. If the offsets are not moving, the problem is the producer or
the broker, and nothing downstream is worth looking at.

---

## The stream has stalled

"Stalled" is ambiguous and the ambiguity is the problem: it can mean the job is dead, the job is
alive and falling behind, or the job is perfectly healthy and something downstream is not showing
its output. Work down this list; it is ordered by how cheaply each cause is ruled out.

### 1. Is the driver alive?

If the driver pod is gone or restarting, that is the answer. The operator's `restartPolicy` is
`Always` with a 30 second retry interval, so a crash-looping driver looks like a job that is
"sometimes running".

```bash
kubectl -n rt-analytics logs -l app.kubernetes.io/component=spark-driver --tail=200
kubectl -n rt-analytics describe sparkapplication streaming-job | tail -40
```

Look for `OutOfMemoryError` first. The driver's heap is sized for coordination, not for data, and
the one deliberate per-batch collect is bounded by `ANOMALY_MAX_ROWS_PER_BATCH` — if that bound is
being hit, the job logs a loud warning about skipped detection rather than dying, so an actual
driver OOM means something else changed. A new dimension with high cardinality is the usual cause.

### 2. Is it running but not progressing?

Compare the two rates in `stream:progress:hot-metrics`:

| Observation | Meaning | Action |
|---|---|---|
| `processedRowsPerSecond` >= `inputRowsPerSecond` | Keeping up. Batch duration is irrelevant while this holds | Nothing. Look elsewhere |
| `processedRowsPerSecond` < `inputRowsPerSecond`, sustained | The backlog and the lag both grow without bound | More parallelism, or less work per row. See below |
| `triggerExecution` approaching the trigger interval | Batches are about to queue. The interval is a floor, not a schedule — Spark starts the next batch immediately if the previous overran | Same as above, sooner |
| `numInputRows` is 0 every batch | The job is fine and there is nothing to read | Go back to triage question 3 |

More parallelism means **executors and Kafka partitions together**. Partitions cap useful
parallelism: adding executors to a 3-partition topic buys nothing beyond the third.

A useful counter-intuition when tuning: raising the trigger interval usually *increases* throughput
(bigger batches, less per-batch overhead) while increasing latency. Lowering it does the opposite,
and below a couple of seconds per-batch overhead dominates and throughput falls off a cliff.

### 3. Is it recovering from an outage and drowning in backlog?

Structured Streaming has **no automatic backpressure.** The DStreams-era
`spark.streaming.backpressure.enabled` does not apply and setting it does nothing. Left unbounded,
a job that has been down for an hour will try to process the entire backlog in one micro-batch and
OOM the executors doing it — then restart, then do it again.

The control is `KAFKA_MAX_OFFSETS_PER_TRIGGER`. It is set to a non-zero value in
`kubernetes/base/configmap.yaml` specifically so that recovery is a series of bounded steps rather
than one impossible one, even though the code's own default is 0 (unlimited).

How to pick a value, given that no measurement exists yet: start from executor memory. One
executor with 2 GB of heap processing rows of this shape can hold on the order of a few hundred
thousand in a batch alongside the windowed state. Set it, watch `triggerExecution` and the executor
memory metrics for several batches, and move it. **A value that is too low silently throttles a
healthy stream**, which is worse than none at all because it looks like a slow pipeline rather than
a configuration choice.

### 4. Has Kafka aged out the offsets the checkpoint expects?

If the job has been down longer than the topic's retention (`KAFKA_LOG_RETENTION_HOURS`, 72 in the
base), the offsets its checkpoint wants no longer exist. `failOnDataLoss` is left at its default of
`true`, so the query fails loudly with a data-loss error.

**That alarm is correct. Do not turn it off.** Setting `failOnDataLoss=false` silences it and
leaves the missing revenue missing — the job resumes from the earliest surviving offset and the gap
never appears anywhere. If you hit this, the decision to make is which of the two recovery paths in
the next two sections you want, and both of them are deliberate acts.

### 5. Is the job fine and the *dashboard* the problem?

The job writes; the API reads. Confirm which half is broken before touching either:

```bash
# Is the job writing keys at all?
kubectl -n rt-analytics exec -it redis-0 -- redis-cli --scan --pattern 'metrics:*' | head

# Is the newest key recent? Keys carry a 1h TTL, so an old key is not the same as no key.
kubectl -n rt-analytics exec -it redis-0 -- redis-cli --scan --pattern 'metrics:GLOBAL:*' | \
  sort -t: -k4 -n | tail -3
```

Keys present and recent, but the dashboard is not updating → the live-push path, not the pipeline.
`GET /healthz` reports `livePushMode`: `KEYSPACE` means the server is pushing on Redis keyspace
notifications, anything else means it fell back to polling. The usual cause of a dashboard that
connects, says "live", and never updates is `analytics.websocket.redis-database` disagreeing with
`spring.data.redis.database` — the keyspace channel name embeds the database number
(`__keyevent@<db>__:set`). Both default to `${REDIS_DATABASE:0}` for exactly this reason, so a
divergence means someone set one of them.

---

## Resetting a checkpoint

**Read this before doing it.** A checkpoint is not a cache. Deleting one is a deliberate act with
consequences that are not reversible.

### What is in it

Per query, under `CHECKPOINT_LOCATION/<queryName>/`:

| Directory | Contents | What is lost if deleted |
|---|---|---|
| `offsets/` | The Kafka offset range of each batch, written *before* the batch runs | The job's place in the topic |
| `commits/` | Which batches completed | Knowledge of whether the last batch finished |
| `state/` | Windowed aggregation state | Partially-filled windows. The current window restarts from zero |
| `sink-commits/` | This job's own per-batch markers for the Hive sink | **Duplicate protection on the archive** |

That last row is the one people miss. `CommitMarkers` is what makes a replayed batch skip a Hive
append it already performed. The markers live *inside* the checkpoint directory, so deleting the
checkpoint does not just restart the query — it re-enables duplicate writes to the archive for
every batch that gets replayed.

### The three costs, stated plainly

1. **Windowed state is gone.** Any window that was still open is discarded and restarts from zero,
   so the current window's numbers will be low until it refills. This is cosmetic and self-healing.
2. **The Hive archive can gain duplicate rows.** See above. This is not self-healing.
3. **The anomaly detector's baseline is gone.** It lives in driver memory keyed by
   `(dimension, dimensionValue, metric)`, not in the checkpoint, so it is lost on any driver
   restart. With `ANOMALY_MIN_SAMPLES=8` and one-minute windows, that is roughly **eight minutes
   of blindness per key** after every restart — the detector will not alert on anything during
   warm-up. This is the cost that actually matters operationally and it applies to every restart,
   not only to a checkpoint reset.

### When it is the right call

- The query's **logic changed in a way that changes the state schema** — a new grouping key, a
  different window length, different aggregation columns. Spark will refuse to restart, or worse,
  restore state that no longer means what it says. A schema-affecting change is a new checkpoint
  directory and a deliberate backfill, not a redeploy.
- The checkpoint is corrupt and the query will not start.
- You genuinely want to reprocess (see the next section, which is usually the better route).

### Procedure

Per query, never all three at once unless you mean it. `hot-metrics` is the cheap one to reset
because the Redis sink is idempotent by key construction. `raw-events` and `final-metrics` write to
Hive and carry the duplicate risk.

```bash
# 1. Stop the job. Deleting the SparkApplication deletes the driver, which the SIGTERM hook uses
#    to stop queries cleanly so the in-flight batch commits its offsets. Nothing is lost without
#    that -- the checkpoint replays the batch -- but every at-least-once side effect then happens
#    twice, which is precisely what you are trying to avoid here.
kubectl -n rt-analytics delete sparkapplication streaming-job
kubectl -n rt-analytics wait --for=delete pod -l app.kubernetes.io/component=spark-driver --timeout=120s

# 2. Inspect before deleting. Mount the checkpoint PVC in a throwaway pod.
kubectl -n rt-analytics run ckpt-shell --rm -it --restart=Never \
  --image=busybox:1.37 \
  --overrides='{"spec":{"containers":[{"name":"ckpt-shell","image":"busybox:1.37","stdin":true,"tty":true,
    "volumeMounts":[{"name":"c","mountPath":"/checkpoints"}]}],
    "volumes":[{"name":"c","persistentVolumeClaim":{"claimName":"spark-checkpoints"}}]}}' \
  -- sh
#   ls /checkpoints/rt-analytics/
#   tail -1 /checkpoints/rt-analytics/hot-metrics/offsets/$(ls -1 .../offsets | sort -n | tail -1)

# 3. MOVE it aside. Do not delete it. Disk is cheaper than a decision you cannot undo.
#   mv /checkpoints/rt-analytics/hot-metrics /checkpoints/rt-analytics/hot-metrics.bak-$(date +%s)

# 4. Restart.
kubectl apply -k kubernetes/overlays/local
```

Step 3 is the whole point. A moved checkpoint can be moved back; a deleted one cannot.

### If you reset a Hive-writing query, deduplicate afterwards

The archive may now contain duplicate rows for the replayed range. The join key that identifies a
logical row is `(windowStart, dimension, dimensionValue)` for `windowed_metrics`, with `generatedAt`
as the tiebreaker — which is exactly why `Metrics` carries a processing-time field distinct from
the window bounds. For `raw_events` the natural key is `(orderId, eventType, event_time)`.

Deduplicating raw Parquet in place means rewriting partitions. This is the point in the design
where a table format with atomic commits (Delta, Iceberg) removes the problem entirely rather than
giving you a procedure for it, and it is the documented upgrade path.

---

## Reprocessing from an earlier offset

Usually what you actually want, and a different operation from resetting a checkpoint.

### The thing to understand first

`KAFKA_STARTING_OFFSETS` is consulted **only when a query has no checkpoint at all.** Setting it to
`earliest` does not mean "reprocess the topic on every restart"; it means "start from the beginning
the first time". Changing it on a running deployment does nothing whatsoever, and the number of
hours that has been lost to that is not small.

### Option A: a parallel backfill job (preferred)

Do not reprocess through the live job. Run a second `SparkApplication` with:

- a **different** `APP_NAME`, so query names and the `stream:progress:*` Redis keys do not collide
- a **different** `CHECKPOINT_LOCATION`, so it cannot touch the live job's state
- `KAFKA_STARTING_OFFSETS` set to `earliest` or to an offsets JSON string
- `FINAL_METRICS_ENABLED` and the Redis sink considered carefully — see below
- a different `ANALYTICS_DATABASE` or table name if you want the output isolated

`KAFKA_STARTING_OFFSETS` accepts a JSON offsets specification, which is how you reprocess a bounded
range rather than everything:

```json
{"ecommerce.events":{"0":1200000,"1":1198500,"2":1201200}}
```

**Think about the Redis sink before you start it.** The backfill will write `metrics:*` keys for
historical windows, and the live API reads that namespace. Because the key includes `windowStart`,
a backfill of *old* windows writes *old* keys and does not corrupt current ones — but it will make
old windows reappear in the dashboard's lookback. If that is not what you want, point the backfill
at a different Redis database and let it write only to Hive.

This is the preferred route because it is reversible, it does not risk the live path, and it can be
killed at any point.

### Option B: reset and replay the live job

Only when the live path's own output is wrong and must be regenerated.

1. Stop the job cleanly (see the checkpoint procedure above).
2. Move the relevant query's checkpoint aside.
3. Set `KAFKA_STARTING_OFFSETS` in `streaming-job-config` to `earliest` or to an offsets JSON.
4. Restart.
5. **Set it back to `latest` afterwards.** It is inert while a checkpoint exists, so leaving it is
   harmless right up until the day somebody resets a checkpoint for an unrelated reason and
   accidentally reprocesses the entire topic.

Bound the replay with `KAFKA_MAX_OFFSETS_PER_TRIGGER` before you start. A replay is exactly the
unbounded-backlog scenario that OOMs executors.

### What you cannot get back

Retention. If the range you want is older than `KAFKA_LOG_RETENTION_HOURS`, it is gone from Kafka
and no amount of offset manipulation retrieves it. The `raw_events` Hive table is the archive of
record for anything older than that, and recomputing metrics from it is a batch job, not a replay.

---

## Alert severities

`AlertDetector` keeps, per `(dimension, dimensionValue, metric)` key, a ring buffer of the last 30
**complete** windows and scores a candidate as `z = (value - mean) / max(sd, 0.02 * |mean|)`, with
the candidate excluded from its own baseline.

| Severity | Threshold | What it means | What to do |
|---|---|---|---|
| `WARNING` | `abs(z) >= 3.0` | Outside normal variation for this key. On a stable baseline this is roughly a 1-in-370 window, so with ~11 keys and one-minute windows, occasional WARNINGs are expected | Note it. Act only if it repeats or escalates |
| `SEVERE` | `abs(z) >= 4.5` | Very unlikely to be noise | Correlate with a deploy, a promotion, or a producer change. Check whether it is one key or many |
| `CRITICAL` | `abs(z) >= 6.0` | Something has changed. Not a statistical fluctuation | Investigate now |

All three are configurable (`ANOMALY_WARNING_Z`, `ANOMALY_SEVERE_Z`, `ANOMALY_CRITICAL_Z`) and are
validated to be strictly increasing at startup.

### Direction matters more than magnitude

`SPIKE` and `DROP` are different incidents that happen to share a scale.

- **`DROP` on revenue with `orderCount` also down** — a category or region has stopped selling.
  This is the most alertable failure in the system and the detector is specifically built to catch
  it: `advanceTo` finalises windows for keys that have gone silent, so a key that stops producing
  rows entirely is still scored rather than quietly never being evaluated again.
- **`DROP` on revenue with `orderCount` flat** — prices collapsed. A pricing bug or a bad discount
  rule, not a traffic problem.
- **`SPIKE` on `orderCount` with revenue flat** — volume without money. Bots, a retry storm, or a
  duplicate-publishing producer.
- **`SPIKE` on both, on one category** — a promotion, or the producer's deliberate burst injector
  if you are looking at the demo stack.

Revenue and order volume are scored **separately** for exactly this reason. Watching only their
product hides both of the middle two cases.

### Things that are not incidents

- **Alerts stop for ~8 minutes after any driver restart.** The baseline lives in driver memory, and
  `ANOMALY_MIN_SAMPLES=8` gates alerting until the ring buffer has 8 complete windows. Silence
  immediately after a restart is warm-up, not calm.
- **A single key alerting once and then going quiet for 10 minutes** is the per-key cooldown
  (`ANOMALY_COOLDOWN_MINUTES`), which is measured in *event* time so a replay produces the same
  alert stream as the original run. An escalation to a strictly higher severity is exempt from the
  cooldown, because suppressing an escalation is how a WARNING about a wobble hides the CRITICAL
  behind it.
- **A perfectly flat metric producing no alerts on a small change** is the standard deviation floor
  (2% of the mean). Without it, zero variance makes any change at all an infinite z-score.

### Where alerts are, and are not

Alerts are logged by the driver and set the `anomaly` boolean on the affected `Metrics` row in
Redis, which is what the dashboard's anomaly feed reads. **The z-score and the severity are not on
the wire** — the Redis value carries only the flag, because `docs/EVENT_SCHEMA.md` fixes the shape
of that value. To see the score, read the driver logs:

```bash
kubectl -n rt-analytics logs -l app.kubernetes.io/component=spark-driver | grep -i alert
```

There is no alert delivery — no PagerDuty, no webhook, no email. Alerts are a flag and a log line.
Wiring them to a notifier is a real gap and is not pretended otherwise.

---

## Failure modes by component

What each component does when it breaks, what the blast radius is, and what the recovery is.

### Kafka

| Failure | Symptom | Blast radius | Recovery |
|---|---|---|---|
| Broker down (single-node) | Producer retries forever; job fails or stalls | Total ingest stop. Existing Redis keys keep serving until their 1h TTL expires | Restart. Log recovery on start can be slow — this is why `terminationGracePeriodSeconds` is 60 |
| Disk full | Broker refuses writes, then stops | Same | Extend the PVC, or reduce `KAFKA_LOG_RETENTION_HOURS`. Retention is the bound |
| Offsets aged out under a stopped job | Query fails with a data-loss error | Job will not start | Deliberate: see [Reprocessing](#reprocessing-from-an-earlier-offset). Do **not** set `failOnDataLoss=false` |
| Cluster id mismatch | Broker refuses to open its log directory | Broker will not start | The data directory was formatted by a different cluster. Either restore the id or wipe the PVC |
| KRaft quorum cannot form (multi-broker) | Every broker hangs at startup waiting for peers | Total | Usually `KAFKA_CLUSTER_SIZE` disagreeing with `replicas`, or a NetworkPolicy blocking port 9093 between brokers |

### Redis

| Failure | Symptom | Blast radius | Recovery |
|---|---|---|---|
| Unreachable | API health `DOWN`, pods removed from the Service by readiness | Live dashboard is down. The Hive archive keeps being written — the job's queries are independent | Restart. AOF replays on start |
| Reachable but empty | API health `DEGRADED` via `hotMetrics`, dashboard shows empty panels | Live path only | The pipeline is not writing. Go to [The stream has stalled](#the-stream-has-stalled) |
| `maxmemory` reached | Keys evicted by `allkeys-lru` | The oldest windows disappear from the lookback | Acceptable by design: everything here is derived and TTL'd. If it is happening constantly, the lookback exceeds what the memory holds |
| Keyspace notifications off | Dashboard says "live" but never updates, or falls back to polling | Freshness only | `GET /healthz` reports `livePushMode`. The base manifest sets `notify-keyspace-events KEA` on the server so this does not depend on the API's `CONFIG SET` succeeding |

### The streaming job

| Failure | Symptom | Blast radius | Recovery |
|---|---|---|---|
| Driver OOM | Driver pod killed, all three queries stop together | Total pipeline stop | Operator restarts it. If it recurs, look for a new high-cardinality dimension — see the driver OOM section of `STREAMING.md` |
| Executor OOM | Task failures, then stage failure | Usually recoverable | Almost always an unbounded batch. Set or lower `KAFKA_MAX_OFFSETS_PER_TRIGGER` |
| Metastore unreachable | `raw-events` and `final-metrics` fail; **`hot-metrics` keeps running** | Archive only. Dashboard unaffected | This isolation is the reason the job runs three queries instead of one |
| Checkpoint PVC unmountable | Driver will not start | Total | Node affinity or a storage class problem. On the local overlay, everything must be on one node |
| State schema changed by a code change | Query refuses to restart, or restores meaningless state | That query | New checkpoint directory plus a deliberate backfill. Not a redeploy |
| Dead-letter rate climbing | Rejected records counted and logged every batch | Aggregates stay correct — nulls never reach them | A producer is emitting bad payloads. Read the JSON dead-letter files; they carry the reason and the original bytes |

### Hive: metastore and HiveServer2

The least verified part of the stack. See `docs/VERSIONS.md` and `kubernetes/README.md`.

| Failure | Symptom | Blast radius | Recovery |
|---|---|---|---|
| Metastore down | HiveServer2 not ready; job's archive queries fail | Batch panel and archive. Live path untouched | Restart. Check its Postgres first |
| Metastore up, Postgres unreachable | **Readiness still passes** — the probe is a TCP check on the Thrift port and cannot see this | Batch path, silently | Verify by hand: `kubectl exec` into HiveServer2 and run `beeline -u 'jdbc:hive2://localhost:10000' -e 'show databases;'`. A metastore that answers TCP and fails that query is in this state |
| Schema not initialised | Metastore `CrashLoopBackOff` on startup | Nothing else | Expected on first boot until `hive-schema-init` completes. `schematool -initSchema` is not idempotent, so the Job fails on a second run against an initialised database |
| HiveServer2 up, queries time out | API batch endpoints slow, then error | Batch panel | The client pool is deliberately small (4) because each connection is a HiveServer2 session holding cluster-side resources. A large client pool hurts the warehouse rather than going faster |
| Small-file accumulation | Queries get slower over weeks | Batch performance | The known consequence of a streaming sink writing every 60 seconds. A daily compaction job is the fix and is not written |

### analytics-api

| Failure | Symptom | Blast radius | Recovery |
|---|---|---|---|
| Pod not ready | Removed from the Service; other replicas serve | None, with 2+ replicas | Readiness covers `readinessState` + `hotMetrics`. If Redis is the cause, all replicas go unready together |
| `DEGRADED` | Batch panels report unavailable; live panels work | Batch only | By design. Restarting the API does not fix HiveServer2 |
| WebSocket sessions climbing to the cap | New dashboard connections fall back to polling | Freshness for late connectors | `max-sessions` is 200. A leak looks like sessions that never drop; `GET /healthz` reports `webSocketSessions` |
| Slow client | That client's session is closed | One client | Deliberate: per-session send-time and buffer limits exist so one slow browser cannot stall the broadcast thread |
| HPA not scaling | Replicas pinned at `minReplicas` | Latency under load | Almost always metrics-server missing. The HPA reports `<unknown>/70%` and does nothing — it does not error |

### event-producer

| Failure | Symptom | Blast radius | Recovery |
|---|---|---|---|
| Process dead | Probes fail on `/proc/1/cmdline`; pod restarts | Ingest stops. Nothing else breaks | Automatic |
| Running but not publishing | **Probes pass.** Kafka offsets stop advancing | Ingest stops, silently | This is the known gap: the probes cannot see it. Detect it from Kafka offsets or from `inputRowsPerSecond` in `stream:progress:*`. The real fix is a health endpoint in `EventProducerApp` |
| Scaled beyond 1 replica | Two independent generators, each running its own burst schedule | Duplicate anomalies at slightly different times | Do not scale it. Raise `EVENTS_PER_SECOND` instead |

---

## Command appendix

```bash
# --- Health -------------------------------------------------------------
curl -s localhost:8082/healthz | jq
curl -s localhost:8082/actuator/health | jq
kubectl -n rt-analytics get pods -o wide
kubectl -n rt-analytics get events --sort-by=.lastTimestamp | tail -30

# --- Streaming job ------------------------------------------------------
kubectl -n rt-analytics get sparkapplication streaming-job -o yaml | tail -40
kubectl -n rt-analytics logs -l app.kubernetes.io/component=spark-driver -f --tail=100
kubectl -n rt-analytics port-forward svc/streaming-job-ui-svc 4040:4040
#   UI       http://localhost:4040/StreamingQuery/
#   metrics  http://localhost:4040/metrics/prometheus

# --- Progress, per query ------------------------------------------------
for q in raw-events hot-metrics final-metrics; do
  echo "== $q"
  kubectl -n rt-analytics exec -i redis-0 -- redis-cli GET "stream:progress:$q"
done

# --- Redis --------------------------------------------------------------
kubectl -n rt-analytics exec -it redis-0 -- redis-cli INFO keyspace
kubectl -n rt-analytics exec -it redis-0 -- redis-cli --scan --pattern 'metrics:*' | wc -l
# SCAN, never KEYS. KEYS is O(N) and blocks the single-threaded server for its whole duration.

# --- Kafka --------------------------------------------------------------
kubectl -n rt-analytics exec -it kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic ecommerce.events
kubectl -n rt-analytics exec -it kafka-0 -- /opt/kafka/bin/kafka-run-class.sh \
  kafka.tools.GetOffsetShell --bootstrap-server localhost:9092 --topic ecommerce.events

# --- Hive ---------------------------------------------------------------
kubectl -n rt-analytics exec -it deploy/hive-server2 -- \
  beeline -u 'jdbc:hive2://localhost:10000/default' -e 'show tables in analytics;'
# The real metastore health check, which the readiness probe cannot perform.

# --- Manifests, without a cluster ---------------------------------------
python3 kubernetes/verify.py
kustomize build kubernetes/overlays/local | kubectl apply --dry-run=client -f -
```
