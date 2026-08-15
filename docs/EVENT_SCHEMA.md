# Event Schema — the wire contract

**Status: normative.** The producer, the Spark Structured Streaming job and the Spring Boot API are
developed independently. This document, not any one module's source, is the agreement between them.
Changing anything here is a breaking change.

Last updated: 2026-08-14

---

## Why the contract lives in a document

`common` contains `OrderEvent` and `Metrics` as plain Java records with **no serialization
annotations at all**, and no dependencies. That is deliberate:

- `streaming-job` runs on Apache Spark 4.2.0, which brings **Jackson 2** (`com.fasterxml.jackson`).
- `analytics-api` runs on Spring Boot 4.1, which uses **Jackson 3** (`tools.jackson`).

If `common` carried a Jackson annotation, it would bind to one of those two and drag that Jackson
version onto *both* classpaths. So `common` stays neutral, each side does its own binding, and this
document is what keeps the bindings identical.

---

## Topic

| Property | Value |
|---|---|
| Topic name | `ecommerce.events` |
| Key | `orderId`, UTF-8 string |
| Value | UTF-8 JSON object, one event per record |
| Key/value serializer | `StringSerializer` (JSON is produced as a string) |
| Compression | `lz4` |

**The key is the `orderId` on purpose.** Kafka guarantees ordering only within a partition, and
partition is chosen by key. Keying on `orderId` keeps every event for a given order
(`ORDER_CREATED` → `PAYMENT_COMPLETED` → `ORDER_SHIPPED`) on one partition and therefore in order.
Keying on anything else, or using a null key, breaks per-order sequencing.

---

## `OrderEvent` JSON

### Example

```json
{
  "orderId": "o-3f2a9c14-77bd-4a6e-9d21-8c0b5e1a4f77",
  "userId": "u-000042",
  "productId": "p-0007",
  "quantity": 3,
  "amount": 149.99,
  "category": "ELECTRONICS",
  "eventType": "ORDER_CREATED",
  "timestamp": "2026-08-14T10:15:30.123Z",
  "region": "AP_SOUTH"
}
```

### Fields

All nine fields are **required**. There are no optional fields and no nulls. A payload missing a
field, or carrying an unknown `eventType`, must be rejected — not defaulted, and not silently
bucketed.

| Field | JSON type | Java type | Constraint |
|---|---|---|---|
| `orderId` | string | `String` | Non-blank. Format `o-<uuid>`. Also the Kafka message key |
| `userId` | string | `String` | Non-blank. Format `u-%06d` |
| `productId` | string | `String` | Non-blank. Format `p-%04d` |
| `quantity` | number (integer) | `int` | Strictly positive |
| `amount` | number (decimal) | `BigDecimal` | Non-negative, **scale exactly 2** |
| `category` | string | `String` | One of the enumerated categories below |
| `eventType` | string | `EventType` | One of the six enumerated event types below |
| `timestamp` | string | `Instant` | ISO-8601 UTC, **exactly 3 fractional digits**, literal `Z` |
| `region` | string | `String` | One of the enumerated regions below |

### `amount` — read this before writing a consumer

`amount` is a **JSON number**, never a quoted string, and always at **scale 2**.

Every consumer must bind it to `BigDecimal`. Binding to `double` is a defect, not a style choice:
binary floating point cannot represent most decimal currency values exactly, so summing millions of
`double` amounts accumulates error and produces revenue figures that do not reconcile against the
source data.

- **Jackson 2 / Jackson 3:** enable `DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS`, or parse
  the raw token text into `BigDecimal` as `OrderEventJson` does.
- **Spark:** declare the column as `DecimalType(12, 2)`. Do **not** use `DoubleType`.

Events that carry no money (`PRODUCT_VIEWED`, `CART_ADDED`) still include the field, with value
`0.00`.

### `timestamp` — read this before writing a consumer

Format: `yyyy-MM-dd'T'HH:mm:ss.SSS'Z'`, always UTC, **always exactly three fractional digits**,
even on a whole second (`2026-08-14T10:15:00.000Z`).

This fixed width is intentional. `DateTimeFormatter.ISO_INSTANT` emits a variable number of
fractional digits and omits the fraction entirely on a whole second, which forces every consumer to
handle a format that changes shape depending on the value. Fixed width removes that class of bug.

Sub-millisecond precision is **truncated**, not rounded.

This is **event time** — when the event occurred. It is not ingestion time. The Spark job must
window on this field and apply a watermark to it, otherwise late-arriving records are silently
attributed to the wrong window.

- **Spark:** `to_timestamp(col("timestamp"))` parses this format directly.

### `eventType`

Exactly the enum constant name, uppercase, unquoted variations not accepted on the producing side.
Consumers may parse case-insensitively (`EventType.fromWire` does), but must reject unknown values.

| Value | Revenue-bearing | Notes |
|---|---|---|
| `ORDER_CREATED` | **yes** | The only event summed into gross revenue |
| `PAYMENT_COMPLETED` | no | Carries an `amount`, but counting it would double every sale |
| `ORDER_SHIPPED` | no | `amount` is `0.00` |
| `ORDER_CANCELLED` | no | Handled as a separate reversal metric, not a negative addition |
| `PRODUCT_VIEWED` | no | Browsing funnel, `amount` is `0.00` |
| `CART_ADDED` | no | Browsing funnel, `amount` is `0.00` |

**Only `ORDER_CREATED` counts toward revenue.** `PAYMENT_COMPLETED` repeats the amount of an order
that was already counted. Summing both is the single easiest way to silently double all revenue in
this system. `OrderEvent.revenueContribution()` encodes this rule; use it rather than
reimplementing the check.

### Enumerated values

**Categories:** `ELECTRONICS`, `FASHION`, `HOME_KITCHEN`, `BOOKS`, `SPORTS`, `GROCERY`

**Regions:** `AP_SOUTH`, `US_EAST`, `US_WEST`, `EU_WEST`, `AP_SOUTHEAST`

---

## Spark schema

```java
StructType schema = new StructType()
    .add("orderId",   DataTypes.StringType,          false)
    .add("userId",    DataTypes.StringType,          false)
    .add("productId", DataTypes.StringType,          false)
    .add("quantity",  DataTypes.IntegerType,         false)
    .add("amount",    DataTypes.createDecimalType(12, 2), false)
    .add("category",  DataTypes.StringType,          false)
    .add("eventType", DataTypes.StringType,          false)
    .add("timestamp", DataTypes.TimestampType,       false)
    .add("region",    DataTypes.StringType,          false);
```

Read the Kafka `value` column as a string, then `from_json(col("value"), schema)`. Prefer
`FAILFAST` mode over the default `PERMISSIVE`: permissive parsing turns a schema violation into a
row of silent nulls, which then quietly corrupts the aggregates instead of failing the job.

---

## `Metrics` JSON

Produced by the Spark job, cached in Redis, served by the API.

```json
{
  "windowStart": "2026-08-14T10:15:00.000Z",
  "windowEnd": "2026-08-14T10:16:00.000Z",
  "dimension": "CATEGORY",
  "dimensionValue": "ELECTRONICS",
  "eventCount": 1842,
  "orderCount": 147,
  "totalRevenue": 62431.55,
  "uniqueUsers": 1203,
  "anomaly": false,
  "generatedAt": "2026-08-14T10:16:02.418Z"
}
```

| Field | JSON type | Java type | Constraint |
|---|---|---|---|
| `windowStart` | string | `Instant` | Inclusive window start, event time |
| `windowEnd` | string | `Instant` | Exclusive window end. Strictly after `windowStart` |
| `dimension` | string | `String` | `GLOBAL`, `CATEGORY` or `REGION` |
| `dimensionValue` | string | `String` | The slice value; `GLOBAL` when dimension is `GLOBAL` |
| `eventCount` | number (integer) | `long` | Non-negative, all event types |
| `orderCount` | number (integer) | `long` | Non-negative, `<= eventCount` |
| `totalRevenue` | number (decimal) | `BigDecimal` | Non-negative, scale 2 |
| `uniqueUsers` | number (integer) | `long` | Non-negative, approximate (sketch-based) |
| `anomaly` | boolean | `boolean` | Set by the anomaly detector |
| `generatedAt` | string | `Instant` | Processing time of emission, **not** event time |

`averageOrderValue` is **derived, not transmitted**. Call `Metrics.averageOrderValue()`. Storing it
would let it disagree with `totalRevenue` and `orderCount`.

Timestamps use the same fixed-width format as `OrderEvent.timestamp`.

---

## Redis key layout

```
metrics:{dimension}:{dimensionValue}:{windowStartEpochMillis}
```

Example: `metrics:CATEGORY:ELECTRONICS:1786702500000`
(`1786702500000` is `2026-08-14T10:15:00.000Z`, the `windowStart` in the example above.)

Both sides must use `Metrics.redisKey()` (or the static
`Metrics.redisKey(dimension, dimensionValue, windowStart)`) rather than formatting the string
locally. The streaming job writes it, the API reads it, and a divergence here produces an API that
returns empty results with no error anywhere.

The value is the `Metrics` JSON above. Keys should carry a TTL comfortably longer than the
dashboard's lookback window.

---

## Compatibility rules

- Adding a new **optional** field is backwards compatible; consumers must ignore unknown fields.
- Adding a new `EventType` is **breaking**: consumers reject unknown types by design.
- Renaming or retyping any field is **breaking**.
- Any breaking change requires a new topic name (e.g. `ecommerce.events.v2`), not an in-place edit.
