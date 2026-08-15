# The analytics API

`analytics-api` serves the hot windowed metrics the Spark job caches in Redis, the historical
aggregates it archives to Hive, and the dashboard at `/`. This document is the reference for every
endpoint, the WebSocket protocol, and the behaviour you get when a backend is missing.

Last updated: 2026-08-15. Wire types are fixed by [`EVENT_SCHEMA.md`](EVENT_SCHEMA.md), which is
normative; where this document and that one disagree, that one wins.

Base URL in `docker-compose.yml`: `http://localhost:8082`.

---

## Contents

- [What every response looks like](#what-every-response-looks-like)
- [Endpoints](#endpoints)
  - [GET /api/analytics/realtime/revenue](#get-apianalyticsrealtimerevenue)
  - [GET /api/analytics/realtime/timeseries](#get-apianalyticsrealtimetimeseries)
  - [GET /api/analytics/batch/top-products](#get-apianalyticsbatchtop-products)
  - [GET /api/analytics/alerts](#get-apianalyticsalerts)
  - [GET /healthz and /actuator/health](#get-healthz-and-actuatorhealth)
  - [GET /api/usage, POST /api/usage/visit, POST /api/usage/event](#get-apiusage-post-apiusagevisit-post-apiusageevent)
- [WS /ws/metrics](#ws-wsmetrics)
- [Why keyspace notifications and not a pub/sub channel](#why-keyspace-notifications-and-not-a-pubsub-channel)
- [Backpressure and slow clients](#backpressure-and-slow-clients)
- [Graceful degradation](#graceful-degradation)
- [SCAN, never KEYS](#scan-never-keys)
- [The `date_sub` bug and how the time bound is computed](#the-date_sub-bug-and-how-the-time-bound-is-computed)
- [Hive JDBC on a Boot 4 classpath](#hive-jdbc-on-a-boot-4-classpath)
- [Configuration](#configuration)
- [What is not verified](#what-is-not-verified)

---

## What every response looks like

Every JSON body leads with the same two fields:

| Field | Meaning |
|---|---|
| `status` | `OK`, `STALE`, `NO_DATA`, `UNAVAILABLE` or `DISABLED` |
| `message` | One sentence, written to be displayed verbatim to a human |

That is the whole graceful-degradation contract. A caller can branch on one field without knowing
which endpoint produced it, and there is nowhere in these shapes to put a zero that is not
accompanied by a status explaining what it means.

| `status` | HTTP | Meaning |
|---|---|---|
| `OK` | 200 | Real data, fresh |
| `STALE` | 200 | Real data, but the newest window is older than the staleness threshold |
| `NO_DATA` | 200 | The backend answered and holds nothing. Normal before the stream is started |
| `UNAVAILABLE` | 503 | The backend could not be reached. **No numbers are returned** |
| `DISABLED` | 200 | Switched off by configuration. Distinct from broken |

**Types on the wire.** Timestamps are strings in the contract's fixed-width UTC form
`yyyy-MM-dd'T'HH:mm:ss.SSS'Z'` — always three fractional digits, even on a whole second. Money is a
JSON **number** at scale 2, never a quoted string and never produced via a `double`. See
[`EVENT_SCHEMA.md`](EVENT_SCHEMA.md#amount--read-this-before-writing-a-consumer) for why that
matters.

Errors use one shape:

```json
{
  "status": "UNAVAILABLE",
  "message": "Redis is unreachable: Unable to connect to localhost:6379",
  "error": "redis_unavailable",
  "path": "/api/analytics/realtime/revenue",
  "asOf": "2026-08-15T09:41:02.118Z"
}
```

`error` is a stable machine-readable code: `redis_unavailable`, `hive_unavailable`,
`unsupported_query`, `invalid_parameter`, `internal_error`. **No stack trace is ever returned.**

---

## Endpoints

### `GET /api/analytics/realtime/revenue`

Hot revenue over a recent lookback, read from Redis with `SCAN`.

| Parameter | Type | Default | Notes |
|---|---|---|---|
| `category` | string | none | e.g. `ELECTRONICS`. Narrows the scan to `metrics:CATEGORY:<value>:*` |
| `region` | string | none | e.g. `AP_SOUTH`. Narrows the scan to `metrics:REGION:<value>:*` |
| `minutes` | int | `30` | Clamped to `[1, analytics.metrics.max-lookback-minutes]` (720 by default) |

**`category` and `region` cannot be combined.** The streaming job aggregates `CATEGORY`, `REGION`
and `GLOBAL` independently in a single pass; there is no `(category, region)` cell anywhere in the
contract, so the intersection is not a question this system can answer. Asking for both returns
`400 unsupported_query` rather than silently ignoring one filter or intersecting the two slices as
though that meant something.

```bash
curl -s 'http://localhost:8082/api/analytics/realtime/revenue?minutes=30' | jq
```

```json
{
  "status": "OK",
  "message": "Live from Redis over the last 30 minutes.",
  "asOf": "2026-08-15T09:41:02.118Z",
  "lookbackMinutes": 30,
  "filter": { "category": null, "region": null, "note": null },
  "freshness": {
    "newestWindowStart": "2026-08-15T09:40:00.000Z",
    "newestGeneratedAt": "2026-08-15T09:41:00.412Z",
    "stalenessSeconds": 2,
    "stalenessThresholdSeconds": 180,
    "windowSeconds": 60,
    "keysScanned": 360,
    "scanTruncated": false
  },
  "total": {
    "dimension": "GLOBAL",
    "dimensionValue": "GLOBAL",
    "windows": 30,
    "eventCount": 130150,
    "orderCount": 10374,
    "totalRevenue": 4394785.63,
    "averageOrderValue": 423.63,
    "maxUniqueUsersInAWindow": 2144,
    "anomalousWindows": 1
  },
  "byCategory": [
    {
      "dimension": "CATEGORY", "dimensionValue": "ELECTRONICS", "windows": 30,
      "eventCount": 61240, "orderCount": 4890, "totalRevenue": 2074521.90,
      "averageOrderValue": 424.24, "maxUniqueUsersInAWindow": 1102, "anomalousWindows": 1
    }
  ],
  "byRegion": [ ]
}
```

Two field names are deliberate and are worth reading before you use them:

- **`maxUniqueUsersInAWindow`, not `uniqueUsers`.** `uniqueUsers` is a sketch-based approximate
  distinct count *per window*. Adding two windows double-counts everybody active in both, so the
  sum is not a distinct count of anything. This reports the largest single-window figure, which is
  a genuine lower bound over the period, and names it so nobody reads it as something else.
- **`averageOrderValue` is derived**, from `totalRevenue / orderCount` at scale 2, so it cannot
  disagree with the two numbers beside it.

**Filtered:**

```bash
curl -s 'http://localhost:8082/api/analytics/realtime/revenue?category=ELECTRONICS'
```

```json
{
  "status": "OK",
  "filter": {
    "category": "ELECTRONICS",
    "region": null,
    "note": "Totals are for category ELECTRONICS only, not the platform."
  }
}
```

**Both filters:**

```bash
curl -s -i 'http://localhost:8082/api/analytics/realtime/revenue?category=BOOKS&region=US_EAST'
```

```
HTTP/1.1 400 Bad Request
```
```json
{
  "status": "UNAVAILABLE",
  "message": "category and region cannot be combined: the streaming job aggregates each dimension independently, so there is no (category, region) cell in Redis. Query one, or use the batch endpoints.",
  "error": "unsupported_query",
  "path": "/api/analytics/realtime/revenue",
  "asOf": "2026-08-15T09:41:02.118Z"
}
```

---

### `GET /api/analytics/realtime/timeseries`

Recent windows for charting. This is what the dashboard's line and bar charts are built from.

| Parameter | Type | Default | Notes |
|---|---|---|---|
| `dimension` | string | `CATEGORY` | `GLOBAL`, `CATEGORY` or `REGION`. Case-insensitive. Anything else is `400 unsupported_query` |
| `minutes` | int | `30` | Clamped as above |

```bash
curl -s 'http://localhost:8082/api/analytics/realtime/timeseries?dimension=CATEGORY&minutes=15' | jq
```

```json
{
  "status": "OK",
  "message": "6 series over the last 15 minutes.",
  "asOf": "2026-08-15T09:41:02.118Z",
  "dimension": "CATEGORY",
  "lookbackMinutes": 15,
  "windowStarts": [
    "2026-08-15T09:26:00.000Z",
    "2026-08-15T09:27:00.000Z"
  ],
  "freshness": { "newestWindowStart": "2026-08-15T09:40:00.000Z", "stalenessSeconds": 2,
                 "stalenessThresholdSeconds": 180, "windowSeconds": 60,
                 "keysScanned": 180, "scanTruncated": false },
  "series": [
    {
      "name": "ELECTRONICS",
      "points": [
        {
          "windowStart": "2026-08-15T09:26:00.000Z",
          "windowEnd": "2026-08-15T09:27:00.000Z",
          "dimension": "CATEGORY",
          "dimensionValue": "ELECTRONICS",
          "eventCount": 1842,
          "orderCount": 147,
          "totalRevenue": 62431.55,
          "averageOrderValue": 424.70,
          "uniqueUsers": 1203,
          "anomaly": false,
          "generatedAt": "2026-08-15T09:27:02.418Z"
        }
      ]
    }
  ]
}
```

- `windowStarts` is the union of every window with data, ascending — a shared x-axis, so a client
  does not have to reconcile series that begin at different times.
- **Series are sparse.** A slice with no events in a window has no point for that window, rather
  than a point with zero. A gap in the data is a gap; drawing it as zero invents a measurement.
- Series are ordered by total revenue descending, so a renderer assigning colours in slot order
  gives slot 1 to the largest series.

---

### `GET /api/analytics/batch/top-products`

Products ranked by revenue, from Hive over JDBC.

| Parameter | Type | Default | Notes |
|---|---|---|---|
| `hours` | int | `24` | **Hours, genuinely.** Range `[1, 2160]` (90 days). Out of range is `400 invalid_parameter` |
| `limit` | int | `10` | Clamped to `analytics.hive.max-rows` (500) |

```bash
curl -s 'http://localhost:8082/api/analytics/batch/top-products?hours=24&limit=5' | jq
```

```json
{
  "status": "OK",
  "message": "5 products over the last 24 hours (2 partition day(s) scanned).",
  "asOf": "2026-08-15T09:41:02.118Z",
  "hours": 24,
  "lowerBound": "2026-08-14 09:41:02.118",
  "partitionLowerDate": "2026-08-14",
  "table": "analytics.raw_events",
  "cached": false,
  "elapsedMillis": 412,
  "products": [
    {
      "rank": 1,
      "productId": "p-0007",
      "revenue": 148000.00,
      "units": 1168,
      "orders": 389,
      "averageOrderValue": 380.46
    }
  ]
}
```

The two bounds the query used are echoed back on purpose: they are the numbers you would check
first if the answer looked wrong, and echoing them makes the [`date_sub`
bug](#the-date_sub-bug-and-how-the-time-bound-is-computed) impossible to reintroduce unnoticed.

The SQL is one parameterised statement — nothing is interpolated except the table name, which comes
from configuration, never from a request, and is validated against a strict identifier pattern
because JDBC cannot bind an identifier:

```sql
SELECT product_id, SUM(revenue) AS revenue, SUM(quantity) AS units, COUNT(*) AS orders
FROM analytics.raw_events
WHERE event_date >= ?      -- partition pruning; the UTC date of the lower bound
  AND event_time >= ?      -- the exact instant
  AND is_order = TRUE      -- only ORDER_CREATED is revenue bearing
GROUP BY product_id
ORDER BY revenue DESC
LIMIT ?
```

`is_order` is the streaming job's materialisation of the contract's revenue rule. Summing every
event's `amount` would count `PAYMENT_COMPLETED` as well and silently double every sale.

**When Hive is down** the response is `503` with `error: "hive_unavailable"`. The realtime endpoints
are unaffected — see [graceful degradation](#graceful-degradation).

**When the batch path is switched off** (`analytics.hive.enabled=false`) the response is `200` with
`status: "DISABLED"`. That is a different answer from `UNAVAILABLE`, and the dashboard says so:
"nobody configured this" and "this is broken" call for different actions.

---

### `GET /api/analytics/alerts`

The windows the streaming job's anomaly detector flagged.

| Parameter | Type | Default | Notes |
|---|---|---|---|
| `minutes` | int | `30` | Clamped as above |
| `limit` | int | `50` | Clamped to `[1, 200]` |

**Read this before relying on it.** The detector runs on the Spark driver. It publishes its verdict
in exactly two places: it sets `anomaly: true` on the affected aggregate in Redis, and it logs a
line carrying the z-score, the baseline, the sample count and the severity. **It does not write an
alert stream anywhere this API can read.** So this endpoint reports what is genuinely on the wire —
which `(dimension, value, window)` was flagged — and computes a *local* baseline from the other,
unflagged windows of the same slice inside the lookback so that the number has context.

That baseline is **not** the detector's. The detector uses thirty complete windows, excludes the
candidate from its own baseline, and floors the standard deviation at 2% of the mean; this one is a
plain mean over whatever the lookback happens to contain. The field names say `baselineRevenue` and
`baselineWindows` and the `source` field spells the whole thing out, because a number labelled
"baseline" that quietly means something else is worse than no number at all.

`severity` is always `ANOMALY`. The `WARNING` / `SEVERE` / `CRITICAL` ladder exists in
`AlertDetector` and stays in the job's logs. Surfacing it here would need the streaming job to
publish alerts — see [the WebSocket trigger discussion](#why-keyspace-notifications-and-not-a-pubsub-channel)
for why this project deliberately does not make the writer aware of this reader.

```bash
curl -s 'http://localhost:8082/api/analytics/alerts?minutes=30&limit=10' | jq
```

```json
{
  "status": "OK",
  "message": "1 flagged window(s) in the last 30 minutes.",
  "asOf": "2026-08-15T09:41:02.118Z",
  "lookbackMinutes": 30,
  "source": "metrics:*.anomaly flag set by the streaming job's AlertDetector; z-scores and the severity ladder stay in the job's logs and are not on the wire.",
  "freshness": { "newestWindowStart": "2026-08-15T09:40:00.000Z", "stalenessSeconds": 2,
                 "stalenessThresholdSeconds": 180, "windowSeconds": 60,
                 "keysScanned": 360, "scanTruncated": false },
  "alerts": [
    {
      "dimension": "CATEGORY",
      "dimensionValue": "ELECTRONICS",
      "windowStart": "2026-08-15T09:35:00.000Z",
      "windowEnd": "2026-08-15T09:36:00.000Z",
      "severity": "ANOMALY",
      "observedRevenue": 302184.08,
      "observedOrders": 719,
      "baselineRevenue": 64212.06,
      "baselineWindows": 28,
      "deviationPercent": 370.6,
      "detectedAt": "2026-08-15T09:36:02.418Z"
    }
  ]
}
```

`baselineRevenue`, `baselineWindows` and `deviationPercent` are `null` / `0` when fewer than two
unflagged windows of that slice are inside the lookback. A one-sample "baseline" is not one.

---

### `GET /healthz` and `/actuator/health`

Two health surfaces with different jobs.

**`GET /healthz`** always returns `200` if the process is serving requests. It is for liveness and
for the free-tier hosts that recycle an instance on a non-200 health path — recycling a process
because its warehouse is unreachable fixes nothing and loses the live dashboard too.

```json
{
  "status": "ok",
  "serverTime": "2026-08-15T09:41:02.118Z",
  "livePushMode": "KEYSPACE",
  "livePushReason": "Redis keyspace notifications are enabled; updates are pushed as they are written.",
  "webSocketSessions": 3
}
```

**`GET /actuator/health`** aggregates contributors. Two are added by this module:

| Contributor | Covers | DOWN when | `DEGRADED` when |
|---|---|---|---|
| `hotMetrics` | Redis reachability **and** whether metrics are actually arriving | Redis does not answer | Redis is fine but empty or stale |
| `hive` | A pooled connection plus the validation query against HiveServer2 | never | HiveServer2 unreachable, the query fails, or the batch path is disabled |

`hotMetrics` sits beside Boot's own `redis` contributor rather than replacing it. Boot's answers
"is the server up", which is necessary and not sufficient: a perfectly healthy Redis holding no
`metrics:*` keys means the pipeline is dead, and reporting `UP` in that state tells an operator the
opposite of what is true.

**`DEGRADED` is a custom status mapped to HTTP 200**, and `hive` is excluded from the `readiness`
group. Together, that is what makes "a Hive outage does not report the whole API as down"
mechanically true rather than aspirational:

```yaml
management:
  health:
    status:
      order: DOWN,OUT_OF_SERVICE,DEGRADED,UNKNOWN,UP
      http-mapping: { DEGRADED: 200, DOWN: 503, OUT_OF_SERVICE: 503 }
  endpoint:
    health:
      group:
        readiness: { include: readinessState,hotMetrics }
        liveness:  { include: livenessState }
```

- The compose and Kubernetes checks poll `/actuator/health` and keep passing, so a warehouse outage
  does not restart-loop a working API.
- `/actuator/health/readiness` — what removes a pod from a Service — covers the hot path only.
- The status is still visible and still not `UP`. Nothing is hidden; it is reported at the right
  severity.

`Redis` unreachable **is** `DOWN`, because that one the service cannot serve around.

---

### `GET /api/usage`, `POST /api/usage/visit`, `POST /api/usage/event`

The visitor counter required by the shared design spec. Counts are real: it starts at zero, there is
no seed and no baseline offset, and when the store is unreachable the response says
`"available": false` and the dashboard **hides the badge** rather than printing a placeholder.

The spec ships a FastAPI + SQLite implementation; this service is Spring Boot, so the storage was
chosen rather than copied. It uses Redis — already a required dependency, so no new dependency, no
file to mount, nothing extra to be missing at deploy time. Unique visitors is a **Redis set**, not
a HyperLogLog: a HLL would be cheaper and is the usual reach, but it is approximate, and an
approximate visitor count on a page whose stated rule is "never fabricate a number" is a fabricated
number with extra steps.

```bash
curl -s -XPOST -H 'Content-Type: application/json' \
  -d '{"visitor_id":"0f7a...-uuid"}' http://localhost:8082/api/usage/visit
```

```json
{ "unique_visitors": 3, "total_visits": 4, "since": "2026-08-15T08:02:11.000Z",
  "events": {}, "available": true }
```

Field names are snake_case to match the spec's client contract, which every app in this family
shares. `total_visits` increments once per visitor per UTC day, matching the spec's
`UNIQUE(visitor_id, day)` behaviour, so a refresh loop cannot inflate it.

Persistence is whatever the Redis deployment gives you. This project's compose file runs Redis with
`appendonly yes`, so the counter survives a restart; on a host with an ephemeral disk it resets, and
per the spec that is documented rather than papered over.

---

## `WS /ws/metrics`

A plain WebSocket — no STOMP, no SockJS. STOMP is the right tool for many destinations, selectors
and polyglot clients; here there is one stream of one message type going to one browser page, and it
would cost a client library the design spec forbids the dashboard from loading.

Connect (same origin by default):

```javascript
const ws = new WebSocket(`ws://localhost:8082/ws/metrics`);
```

The server sends; the client only ever sends `{"type":"ping"}`. Anything a browser could send that
changed server behaviour would be an unauthenticated control channel, so there is not one.

### Frames

**`hello`** — first frame after connect.

```json
{
  "type": "hello",
  "mode": "KEYSPACE",
  "reason": "Redis keyspace notifications are enabled; updates are pushed as they are written.",
  "windowSeconds": 60,
  "flushIntervalMillis": 500,
  "heartbeatIntervalMillis": 20000,
  "serverTime": "2026-08-15T09:41:02.118Z"
}
```

`mode` is one of `STARTING`, `KEYSPACE`, `POLLING`, `UNAVAILABLE`. It is the server's honest
description of how it is learning about new data, and the dashboard's connection indicator repeats
it verbatim.

**`snapshot-begin`** — immediately after `hello`, followed by the current lookback as `metrics`
frames. Without it, a visitor arriving mid-window sees a blank dashboard for up to a minute and
reasonably concludes it is broken.

```json
{ "type": "snapshot-begin", "lookbackMinutes": 30, "count": 360, "empty": false,
  "message": "360 windows from the last 30 minutes.",
  "serverTime": "2026-08-15T09:41:02.118Z" }
```

If Redis is unreachable at that moment, `empty` is `true`, `message` says so, and **the socket stays
open** — it starts pushing as soon as Redis returns, which beats a connection that refuses to
establish.

**`metrics`** — the payload frame. `metrics[]` entries have exactly the shape of a
`timeseries` point.

```json
{
  "type": "metrics",
  "mode": "KEYSPACE",
  "count": 12,
  "coalesced": 4,
  "serverTime": "2026-08-15T09:41:02.618Z",
  "metrics": [
    { "windowStart": "2026-08-15T09:41:00.000Z", "windowEnd": "2026-08-15T09:42:00.000Z",
      "dimension": "CATEGORY", "dimensionValue": "ELECTRONICS",
      "eventCount": 1842, "orderCount": 147, "totalRevenue": 62431.55,
      "averageOrderValue": 424.70, "uniqueUsers": 1203, "anomaly": false,
      "generatedAt": "2026-08-15T09:41:02.418Z" }
  ]
}
```

`coalesced` is how many updates were merged away for *this* client since its last frame. It is
reported rather than hidden: a client seeing a high number is being served correctly but is behind.

**Every frame is an idempotent snapshot of a window**, exactly as Redis holds it. Dropping an
intermediate frame loses nothing a later frame does not restate. That property comes from the
streaming job writing snapshots rather than deltas (see
[`STREAMING.md`](STREAMING.md#delivery-semantics-what-this-actually-guarantees)); a delta-based push
could not be coalesced or dropped at all.

**`mode`** — sent whenever the server changes how it is learning about data.

```json
{ "type": "mode", "mode": "POLLING",
  "reason": "No keyspace notification arrived for 32s but Redis has new windows, so notifications are not being delivered. Switched to polling.",
  "serverTime": "2026-08-15T09:41:34.000Z" }
```

**`heartbeat`** — every 20s. A quiet stream and a dead socket look identical to a browser; this
tells them apart, so the indicator can say "live, no new windows" instead of guessing.

**`pong`**, **`error`** — replies to a client ping, and the connection-limit refusal.

---

## Why keyspace notifications and not a pub/sub channel

The streaming job does not call this API. It writes `SETEX metrics:...` straight into Redis, which
is the right design — the API being down must not stop the pipeline — but it leaves the API with no
idea when new data lands. Something has to bridge the two, and there were two candidates.

**Redis pub/sub** (`PUBLISH metrics.updates <json>` next to each `SETEX`) is the more robust
mechanism in isolation. It needs no server configuration, carries the value itself so no follow-up
`GET` is required, and works identically on Redis Cluster.

**It was rejected because it requires changing the writer.** The streaming job's contract, fixed in
`EVENT_SCHEMA.md`, is that it writes keys; nothing in it says the job knows a reader exists. Adding
a publish would:

- put knowledge of the dashboard into a Spark job that is deployed and versioned separately;
- give that job a second side effect per micro-batch to keep idempotent, in a sink whose
  exactly-once story is currently "the key is deterministic, so a replay overwrites";
- make this API's liveness a property of somebody else's release.

The entire reason Redis sits between them is that neither has to know about the other. Reaching
across that boundary to make the dashboard slightly simpler is the wrong trade.

**Keyspace notifications need no cooperation from the writer at all.** Redis itself announces
`__keyevent@0__:set` with the key name as the payload whenever a `SETEX` lands. The costs are real,
and each one is handled rather than hidden:

| Cost | How it is handled |
|---|---|
| **Off by default.** Redis ships `notify-keyspace-events` empty and this project's `docker-compose.yml` does not set it | The bridge issues `CONFIG SET` at startup, **merging** the flags it needs (`E` for key-event channels, `$` for the string-command class that `SET`/`SETEX` belong to) into whatever is already configured. It never replaces: another consumer may depend on flags this service does not use, and silently switching off somebody else's notifications is a very hard bug to trace back here. `A` is recognised as already implying `$` |
| **`CONFIG SET` may be forbidden.** Managed Redis routinely disables it | Not an error. It is logged and the bridge starts in `POLLING` mode. Set `analytics.websocket.keyspace-notifications=false` to skip the attempt entirely |
| **Pub/sub is fire and forget.** Redis documents plainly that events delivered while a subscriber is disconnected are lost and never replayed | Notifications are treated as a *hint that something changed*, never as the system of record. A reconciling `SCAN` runs on a timer in **both** modes, and the REST endpoints read Redis directly and are unaffected by any of this |
| **The event carries only the key** | The value is fetched with a `GET`. A key that expired in between simply produces nothing, rather than a fabricated row |
| **Cluster mode is node-local.** Redis does not broadcast keyspace events across cluster nodes | Recorded here rather than discovered later. This deployment is a single node; a clustered one needs a subscriber per node |
| **Notifications could silently stop** | A watchdog on the same timer: in `KEYSPACE` mode, if nothing has arrived for `max(15s, 5 × poll interval)`, it scans anyway. If that scan finds windows the clients have not seen, notifications are evidently not being delivered, so the bridge downgrades itself to `POLLING` **and tells every client**. If the scan finds nothing new, the stream is simply quiet and the mode is left alone |

That last distinction is the point of the whole design. A dashboard that says "live" while silently
receiving nothing is exactly the failure this bridge exists to avoid.

The runtime `CONFIG SET` does not survive a Redis restart. For a permanent deployment, put
`notify-keyspace-events E$` in `redis.conf` — the bridge will then find it already sufficient and
leave it alone.

---

## Backpressure and slow clients

A browser tab that is throttled, suspended or on a bad connection stops reading its socket. TCP
windows close, writes block, and the naive design — "on every update, write to every session" —
turns one stalled tab into unbounded server memory *and* head-of-line blocking for every other
client sharing the sending thread. Three independent mechanisms, because one is not enough:

1. **Coalescing, not queueing.** Each session holds a map keyed by the aggregate's Redis key, not a
   queue of messages. A second update for the same `(dimension, value, window)` **replaces** the
   first. A client a hundred updates behind still receives one frame containing the current state of
   each key, because the older values are states the dashboard no longer wants to draw. Memory is
   therefore bounded by the size of the keyspace — six categories plus five regions plus one global
   slice, times the windows still inside the watermark — and not by the update rate.
2. **One flush in flight per session.** The ticker never starts a second flush for a session whose
   previous flush has not returned, and sends run on a separate small pool rather than on the
   ticker. A slow client accumulates coalesced *state*, not tasks, and cannot delay anybody else's
   flush.
3. **Hard limits, then disconnect.** Each session is wrapped in
   `ConcurrentWebSocketSessionDecorator` with a send-time limit (5s) and a send-buffer limit (256
   KiB) under `OverflowStrategy.DROP`, so an overflowing buffer drops its oldest messages instead of
   terminating instantly. A session still stuck past twice the send-time limit, or whose pending map
   outgrows `max-pending-keys-per-session`, is closed with `SESSION_NOT_RELIABLE`. Closing a
   hopeless client is the honest outcome — the dashboard reconnects, and its indicator says so.

New connections past `analytics.websocket.max-sessions` (200) are refused with an `error` frame and
`SERVICE_OVERLOAD`, and the dashboard falls back to polling.

**Client-side fallback.** If the socket cannot be opened or closes, the dashboard polls the REST
endpoints every 5 seconds and retries the socket with exponential backoff (1s → 30s). The connection
indicator has four honest states:

| Indicator | When |
|---|---|
| **Live over WebSocket** | Socket open. The detail line repeats the server's own `mode` |
| **Polling fallback** | Socket unavailable, REST answering |
| **Disconnected** | REST not answering either. Nothing on the page is being updated, and it says so |
| **Connecting…** | Before the first outcome |

---

## Graceful degradation

The two halves of this API fail independently, on purpose.

| Situation | Realtime endpoints | Batch endpoint | Dashboard |
|---|---|---|---|
| Nothing running yet | `200 NO_DATA`, no numbers | `200 NO_DATA` or `503` | "Waiting for the stream", with the commands to start it |
| Redis down | `503 redis_unavailable` | unaffected | "The API is not answering" on the realtime panels; the batch panel still renders |
| Hive down | unaffected | `503 hive_unavailable` | "Hive is unavailable", and it says the realtime panels are unaffected and why |
| Hive disabled | unaffected | `200 DISABLED` | "Batch path switched off" |
| Stream stopped | `200 STALE` with the age in seconds | unaffected | The staleness line under each chart |
| Redis reachable, keyspace notifications unavailable | unaffected | unaffected | "Socket is live, but the server is polling Redis internally" |

Three rules hold throughout:

- **Never a fabricated number.** An empty backend produces `null` totals and an empty list, never
  `0.00`. Zero revenue in a live minute is a real and different answer, and rendering the two
  identically is lying by omission.
- **Never a 500 with a stack trace.** Every failure path returns the documented `ApiError` shape;
  the detail goes to the log.
- **Never a silently partial answer.** When the Redis scan hits its key cap, `scanTruncated` is
  `true` and the response says the view is partial.

The dashboard follows the same rules. Its empty state names what is missing and lists the commands
that fix it; its failure state distinguishes "the API is not answering" from "the stream is idle",
because those are different problems with different owners.

---

## SCAN, never KEYS

`KEYS` appears nowhere in this module's main sources, and that is not a style preference. Redis
executes commands on a single thread, and `KEYS pattern` walks the entire keyspace inside one
command: for the duration of that walk every other client is blocked, including the Spark job trying
to write the next window. On a few dozen keys it is invisible; on a production keyspace it is a
multi-second stall of the whole database, triggered by an unauthenticated HTTP request. The guide
this project came from used `KEYS metrics:*` on the dashboard's hottest endpoint.

`SCAN` is a cursor: bounded work per call, other clients run between iterations. Its costs are
handled rather than ignored:

- It guarantees only that keys present throughout the iteration are returned **at least** once, so
  duplicates are possible and results are collected into a map keyed by the Redis key.
- `COUNT` is a per-iteration hint, not a total limit, so `RedisMetricsRepository` keeps its own hard
  cap (`analytics.metrics.scan-max-keys`, 20 000) and **reports** when it was hit via
  `freshness.scanTruncated` instead of silently truncating.
- `MATCH` filters after keys are read from the keyspace, so a narrow pattern reduces what crosses
  the wire but not what Redis walks. Patterns are still built from the caller's filter — it is worth
  doing — and the cap exists anyway.
- Values are fetched with batched `MGET`, not one command for everything: a single reply holding
  twenty thousand values is a large allocation in Redis and a large frame on the wire, which is
  exactly the latency spike that makes an "optimisation" a regression.

Keys are parsed with `MetricKey.parse`, which rejects rather than guesses — the streaming job also
writes `stream:progress:*` into the same database — and values with `MetricsCodec`, which skips and
logs a malformed document. Neither becomes a 500, and neither becomes a fabricated row.

---

## The `date_sub` bug and how the time bound is computed

The guide this project is modelled on filtered "last N hours" with:

```sql
WHERE event_time >= date_sub(current_timestamp(), 24)   -- wrong
```

Hive's `date_sub(start, num_days)` subtracts **days**. "Last 24 hours" therefore meant the last 24
*days*: a query that never errored, returned a plausible ranking, and was computed over roughly
twenty-four times too much data. It also truncates its argument to a date, so the "hourly" window
had day granularity to begin with.

The fix is not a different Hive function. `TimeBounds` computes the bound in Java, where the unit is
in the type system (`Duration.ofHours(n)`), and it is passed as a bound `PreparedStatement`
parameter. The SQL then contains no arithmetic to get wrong and no string formatting for an
injection to hide in.

The query carries **two** bounds, and the order matters:

- `event_date >= ?` — the partition predicate. `analytics.raw_events` is partitioned by
  `(event_date, region)` and Hive cannot infer a partition bound from `event_time`, so without this
  the query reads every partition ever written. Its value is the UTC **date** of the lower bound and
  is therefore deliberately *looser*; rounding it up would prune away real rows.
- `event_time >= ?` — the exact instant, which removes the extra rows the looser filter let through.

Loose-then-exact is the only safe order. Exact-only is slow; loose-only over-reports.

Both are bound as **strings** rather than `java.sql.Date` / `java.sql.Timestamp`: those convert
through the JVM's default time zone, and the warehouse is written by a Spark job pinned to
`spark.sql.session.timeZone=UTC`. A container running in `Asia/Kolkata` would otherwise shift every
bound by five and a half hours, silently.

`TimeBoundsTest` asserts all of this, including that a 90-day window spans 91 partition dates —
`Period.getDays()` returns the days left over after whole months, which is how a "days scanned"
figure quietly becomes a number in the twenties.

---

## Hive JDBC on a Boot 4 classpath

`VERSIONS.md` flags `hive-jdbc` as this project's largest dependency risk: it drags in Hadoop,
Jetty, a second logging backend and older servlet APIs, any of which can collide with Boot 4's
managed versions. The exclusions the scaffold put in `analytics-api/pom.xml` are **kept as written**
— Jetty, `javax.servlet`, `slf4j-log4j12`, both log4j-to-slf4j bridges, `hive-shims`.

**If those exclusions ever stop being enough, switch to the `standalone` classifier rather than
adding more exclusions.** `hive-jdbc:standalone` shades its transitive tree into one artifact, so
the classpath conflict cannot happen at all. The cost is roughly 48 MB in the image and a jar whose
contents cannot be audited for CVEs at the dependency level. The plain artifact with exclusions is
kept as the default because it keeps the tree visible and auditable, but **the standalone classifier
is the safer choice the moment a `LinkageError` or a duplicate SLF4J binding appears** — a shaded
jar that starts beats a slim one that does not, and chasing the next exclusion is an unbounded game.

The pool is HikariCP, configured by hand rather than through `spring.datasource`:

| Setting | Value | Why |
|---|---|---|
| `connectionTestQuery` | `SELECT 1` | Hive's driver does not implement `Connection.isValid` usefully. Without this the pool hands out connections whose HiveServer2 session was already reaped, and a request fails with a confusing "Invalid SessionHandle" instead of being retried |
| `initializationFailTimeout` | `-1` | The pool must not open a connection at startup. With the default, an unreachable HiveServer2 stops the whole application from starting — a Hive outage would take the Redis-backed live dashboard down with it |
| `maximumPoolSize` | `4` | Each pooled connection is a HiveServer2 session holding cluster-side resources. A big client pool does not make Hive faster |
| `minimumIdle` | `0` | A dashboard nobody is looking at should not hold sessions open |
| `readOnly` | **not set** | It would be the honest description, but `HiveConnection.setReadOnly(true)` throws, which would turn every connection acquisition into an exception. The intent is enforced by only ever issuing `SELECT`s |

`spring-boot-starter-jdbc` is deliberately **not** a dependency: it would bring `DataSource`
auto-configuration, transaction management, `JdbcTemplate` and a JDBC health contributor, all of
which are wrong for a Thrift query engine that is not this application's datastore. HikariCP is
declared directly; its version (7.0.2) is managed by `spring-boot-dependencies:4.1.0`.

A cache sits in front of the batch queries — `analytics.hive.cache-ttl-seconds`, 60 by default,
keyed by query and parameters. Short on purpose: the batch tables are written by a streaming query
on a 60-second trigger, so a longer TTL hides new data and a shorter one lets a page refresh re-run
a warehouse scan. A **failed** load is never cached, because caching a failure replays one Hive
hiccup to every caller for the rest of the TTL, long after Hive has recovered. `cached: true` in the
response says honestly where the answer came from.

---

## Configuration

Everything below is settable through `application.yml` or an environment variable.

| Property | Env | Default | Meaning |
|---|---|---|---|
| `spring.data.redis.host` / `.port` / `.database` | `REDIS_HOST`, `REDIS_PORT`, `REDIS_DATABASE` | `localhost`, `6379`, `0` | Hot metrics store |
| `analytics.hive.enabled` | `HIVE_ENABLED` | `true` | Turns the batch path off cleanly |
| `analytics.hive.jdbc-url` | `HIVE_JDBC_URL` | `jdbc:hive2://localhost:10000/default` | |
| `analytics.hive.raw-events-table` | `HIVE_RAW_EVENTS_TABLE` | `analytics.raw_events` | Must match the job's `DATABASE`/`RAW_EVENTS_TABLE` |
| `analytics.hive.query-timeout-seconds` | | `30` | Statement timeout |
| `analytics.hive.pool-max-size` | | `4` | HiveServer2 sessions |
| `analytics.hive.cache-ttl-seconds` | | `60` | Batch result cache |
| `analytics.metrics.window-seconds` | | `60` | Must match the job's `WINDOW_DURATION` |
| `analytics.metrics.staleness-threshold-seconds` | | `180` | Age past which the hot path is `STALE` |
| `analytics.metrics.default-lookback-minutes` | | `30` | |
| `analytics.metrics.max-lookback-minutes` | | `720` | Caller lookbacks are clamped to this |
| `analytics.metrics.scan-count` | | `512` | `SCAN COUNT` hint |
| `analytics.metrics.scan-max-keys` | | `20000` | Hard cap; sets `freshness.scanTruncated` |
| `analytics.websocket.keyspace-notifications` | `WS_KEYSPACE_NOTIFICATIONS` | `true` | Attempt `CONFIG SET` at startup |
| `analytics.websocket.allowed-origins` | `WS_ALLOWED_ORIGINS` | empty | Empty means same-origin only |
| `analytics.websocket.poll-interval-millis` | | `2000` | Polling / reconciliation interval |
| `analytics.websocket.flush-interval-millis` | | `500` | Coalesced fan-out interval |
| `analytics.websocket.send-time-limit-millis` | | `5000` | Per-session send-time limit |
| `analytics.websocket.buffer-size-limit-bytes` | | `262144` | Per-session send-buffer limit |
| `analytics.websocket.max-sessions` | | `200` | Connection limit |

`analytics.websocket.redis-database` must equal `spring.data.redis.database`: the keyspace channel
name embeds it (`__keyevent@<db>__:set`), and the two diverging produces a dashboard that connects,
says "live", and never updates. Both default to `${REDIS_DATABASE:0}` for that reason.

---

## What is not verified

Stated plainly, because a reader deserves to know which claims here are tested and which are
reasoned.

**Verified on the machine this was written on:**

- Every `.java` file in the module parses under the real javac 21 grammar (`JavacTask.parse()`).
- Every main and test source type-checks under `javac -Xlint:all` against hand-written stubs of the
  Spring, Spring Data Redis, Hikari, JUnit, Mockito and Testcontainers APIs. That proves imports,
  generics, overload resolution and checked exceptions are consistent; it does **not** prove the
  stubs match the real libraries.
- The Redis key layout, round-tripped programmatically against `common`'s `Metrics.redisKey` and
  against `streaming-job`'s `MetricsJson.toJson` — both are pure JDK, so both were compiled and
  executed here. 409 assertions, including byte-identical JSON.
- The dashboard, rendered in Chromium against a mock server that serves these exact response shapes
  and this WebSocket protocol: light and dark at 1280px and 390px, the empty state, the polling
  fallback and the disconnected state; no console errors, no horizontal overflow, table toggles,
  hover tooltips, theme toggle and lookback control all exercised.

**Not verified, and therefore a risk:**

- **Nothing was compiled against real Spring Boot 4.1.** Maven Central is unreachable from the build
  environment used here. Every framework API was checked against the official 4.1 / Framework 7
  javadoc, but a signature that changed without the javadoc being fetched would fail in CI.
- **No Spring context was ever started.** Bean wiring, `@ConfigurationProperties` binding, actuator
  status mapping and health-group configuration are unexercised.
- **No connection was made to a real Redis or HiveServer2.** The Testcontainers integration test
  exists and runs in CI behind `-DskipITs=false`; it has not run here.
- **The Hive SQL has never been executed.** Column names come from `streaming-job`'s `EventSchema`
  and the partition layout from `STREAMING.md`, but Hive's acceptance of `LIMIT ?` as a bound
  parameter, and of a string bound compared against a `DATE` partition column, is inferred from the
  JDBC specification rather than observed.
- **`hive-jdbc`'s transitive tree has not been resolved.** The exclusions are inherited from the
  scaffold and are reasoned, not tested.
