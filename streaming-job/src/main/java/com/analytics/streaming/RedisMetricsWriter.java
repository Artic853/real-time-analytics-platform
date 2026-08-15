package com.analytics.streaming;

import com.analytics.common.Metrics;
import org.apache.spark.api.java.function.ForeachPartitionFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.util.LongAccumulator;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.io.Serializable;
import java.time.Instant;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Writes windowed metrics to Redis, where the API reads them from.
 *
 * <h2>The mistake this class exists to not make</h2>
 * The usual way this sink is written is:
 *
 * <pre>{@code
 * for (Row row : batch.collectAsList()) {   // <-- do not do this
 *     jedis.set(key(row), json(row));
 * }
 * }</pre>
 *
 * {@code collectAsList()} pulls <b>the entire micro-batch onto the driver</b>. It works
 * beautifully in a demo with a dozen rows, and it is a driver OOM waiting for the day the
 * dimension cardinality grows, the trigger interval is raised, or the job restarts and processes
 * an hour of backlog in one batch. The driver's heap is sized for coordination, not for data, and
 * when it dies it takes every query in the application with it. It also serialises the whole
 * write through one JVM and one connection, so throughput is capped by the driver no matter how
 * many executors are running.
 *
 * <p>This writes with {@code foreachPartition} instead: each partition is written by the executor
 * that already holds it, in parallel, over a pooled connection that outlives the task
 * ({@link RedisConnectionPool}). Nothing but counters ever crosses back to the driver.
 *
 * <h2>Idempotence and TTL</h2>
 * Every write is a {@code SETEX} on a key derived deterministically from
 * (dimension, dimensionValue, windowStart) through {@link Metrics#redisKey()}. Replaying a batch
 * therefore rewrites the same keys with the same or newer values: last write wins, no key is
 * created twice, no counter is incremented twice. That is what makes an at-least-once sink safe
 * here, and it is why the value is a full snapshot rather than a delta. A delta-based sink
 * ({@code INCRBY}) would double-count on every replayed batch, and Structured Streaming's
 * {@code foreachBatch} explicitly does not promise a batch runs only once.
 *
 * <p>The TTL is applied on every write, so a key's lifetime is measured from its last update
 * rather than from its creation. Without it the key space grows without bound, one key per window
 * per dimension value for as long as the job runs, and Redis eventually starts evicting whatever
 * it likes, including the freshest data.
 */
public final class RedisMetricsWriter implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String host;
    private final int port;
    private final int ttlSeconds;
    private final int poolMaxTotal;
    private final int timeoutMillis;

    /**
     * Creates a writer from the job configuration.
     *
     * @param config the resolved configuration
     */
    public RedisMetricsWriter(JobConfig config) {
        Objects.requireNonNull(config, "config must not be null");
        this.host = config.redisHost();
        this.port = config.redisPort();
        this.ttlSeconds = config.redisTtlSeconds();
        this.poolMaxTotal = config.redisPoolMaxTotal();
        this.timeoutMillis = config.redisTimeoutMillis();
    }

    /**
     * Writes one micro-batch of aggregates.
     *
     * @param metrics          rows produced by {@link MetricsCalculator#aggregate(Dataset)}
     * @param anomalousKeys    Redis keys the detector flagged, as produced by
     *                         {@link Alert#redisKey()}
     * @param generatedAt      processing-time instant stamped on every row of this batch
     * @param written          counter of keys written, or null
     */
    public void write(Dataset<Row> metrics,
                      Set<String> anomalousKeys,
                      Instant generatedAt,
                      LongAccumulator written) {
        Objects.requireNonNull(metrics, "metrics must not be null");
        Objects.requireNonNull(generatedAt, "generatedAt must not be null");

        // Locals, not fields, so the closure captures exactly these values and not the enclosing
        // object graph. Copied into a HashSet because the caller's Set may not be serializable.
        final String redisHost = this.host;
        final int redisPort = this.port;
        final int ttl = this.ttlSeconds;
        final int maxTotal = this.poolMaxTotal;
        final int timeout = this.timeoutMillis;
        final HashSet<String> flagged = anomalousKeys == null
                ? new HashSet<>()
                : new HashSet<>(anomalousKeys);
        final Instant stamp = generatedAt;

        metrics.foreachPartition((ForeachPartitionFunction<Row>) rows -> {
            if (!rows.hasNext()) {
                return;
            }
            JedisPool pool = RedisConnectionPool.get(redisHost, redisPort, maxTotal, timeout);
            long count = 0L;
            try (Jedis jedis = pool.getResource()) {
                while (rows.hasNext()) {
                    Row row = rows.next();
                    Metrics candidate = MetricsCalculator.toMetrics(row, false, stamp);
                    Metrics m = MetricsCalculator.withAnomaly(
                            candidate, flagged.contains(candidate.redisKey()));
                    // Metrics.redisKey() and not a locally formatted string: the API reads these
                    // keys with the same method, and a divergence in the key layout produces an
                    // API that returns empty results with no error anywhere in either process.
                    jedis.setex(m.redisKey(), ttl, MetricsJson.toJson(m));
                    count++;
                }
            }
            if (written != null) {
                written.add(count);
            }
        });
    }

    /**
     * Writes a small progress document so the dashboard can show measured throughput and lag.
     *
     * <p>Called from the driver, once per batch, with one document. This is a single tiny key, so
     * it does not need, and should not have, the distributed write path above.
     *
     * @param snapshot the batch's progress
     */
    public void writeProgress(ProgressSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        JedisPool pool = RedisConnectionPool.get(host, port, poolMaxTotal, timeoutMillis);
        try (Jedis jedis = pool.getResource()) {
            jedis.setex(progressKey(snapshot.queryName()), ttlSeconds, snapshot.toJson());
        }
    }

    /**
     * The Redis key a query's progress document is written under.
     *
     * <p>A namespace of its own, outside {@code metrics:}. {@code docs/EVENT_SCHEMA.md} fixes the
     * layout and the value type of {@code metrics:*}, and putting a differently-shaped document
     * in that namespace would break any reader that scans it.
     *
     * @param queryName the streaming query name
     * @return the key
     */
    public static String progressKey(String queryName) {
        return "stream:progress:" + queryName;
    }

    /**
     * Convenience for tests and for the dead-letter counter: writes an arbitrary key with the
     * configured TTL.
     *
     * @param key   the key
     * @param value the value
     */
    public void put(String key, String value) {
        JedisPool pool = RedisConnectionPool.get(host, port, poolMaxTotal, timeoutMillis);
        try (Jedis jedis = pool.getResource()) {
            jedis.setex(key, ttlSeconds, value);
        }
    }
}
