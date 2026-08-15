package com.analytics.streaming;

import com.analytics.common.Metrics;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The body of the hot metrics {@code foreachBatch}: score each batch for anomalies, then write it
 * to Redis.
 *
 * <h2>What is collected to the driver, and why that is not the OOM trap</h2>
 * {@link RedisMetricsWriter} exists precisely to avoid pulling a batch onto the driver. This class
 * does pull rows onto the driver, and the distinction is worth being explicit about rather than
 * quietly inconsistent:
 *
 * <ul>
 *   <li>The <b>events</b> in a micro-batch are unbounded. Their number depends on the arrival
 *       rate, the trigger interval, and how much backlog a restart has to work through. Collecting
 *       them is the trap.</li>
 *   <li>The <b>aggregates</b> are bounded by construction: (dimension values) x (open windows).
 *       Here that is six categories plus five regions plus one global slice, times the handful of
 *       windows still inside the watermark. A dozen or so rows a batch, whatever the traffic.</li>
 * </ul>
 *
 * Anomaly detection is inherently sequential and stateful across batches, so it belongs on the
 * driver; there is nothing to distribute. The collect is nonetheless bounded by
 * {@link JobConfig#anomalyMaxRowsPerBatch()}, because "bounded by construction" stops being true
 * the moment somebody adds a per-product or per-user dimension, and the failure should then be a
 * loud warning about skipped detection rather than a dead driver.
 *
 * <h2>Why a flagged window is rewritten rather than flagged in place</h2>
 * A window is only scored once it is complete, which is normally one window after the batch that
 * last updated it. By then the Update-mode aggregation has stopped emitting it, so there is no row
 * left to carry the flag. The last aggregate seen for each key is therefore kept in a small LRU
 * cache and re-published with {@code anomaly = true} when the alert fires. The rewrite is a plain
 * {@code SETEX} of the same deterministic key, so it is idempotent like every other write here.
 */
public final class MetricsBatchProcessor implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final Logger log = LoggerFactory.getLogger(MetricsBatchProcessor.class);

    /**
     * How many recent aggregates to keep so that a late-firing alert can rewrite one.
     *
     * <p>Twelve dimension values times a few windows, with generous headroom. Sized in entries
     * rather than time because the map is on the driver's heap and a bound in entries is the one
     * that actually protects it.
     */
    private static final int RECENT_CACHE_SIZE = 1024;

    private final JobConfig config;
    private final AlertDetector detector;
    private final RedisMetricsWriter redis;
    private final LongAccumulator alertCount;
    private final LongAccumulator writtenCount;

    private final LinkedHashMap<String, Metrics> recent = new LinkedHashMap<>(64, 0.75f, true) {
        private static final long serialVersionUID = 1L;

        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Metrics> eldest) {
            return size() > RECENT_CACHE_SIZE;
        }
    };

    /**
     * Creates a processor.
     *
     * @param config       the resolved configuration
     * @param detector     the anomaly detector; owned by this processor for the life of the query
     * @param redis        the Redis sink
     * @param alertCount   accumulator of alerts raised, or null
     * @param writtenCount accumulator of keys written, or null
     */
    public MetricsBatchProcessor(JobConfig config,
                                 AlertDetector detector,
                                 RedisMetricsWriter redis,
                                 LongAccumulator alertCount,
                                 LongAccumulator writtenCount) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.detector = Objects.requireNonNull(detector, "detector must not be null");
        this.redis = Objects.requireNonNull(redis, "redis must not be null");
        this.alertCount = alertCount;
        this.writtenCount = writtenCount;
    }

    /**
     * Processes one micro-batch of aggregates.
     *
     * @param batch   the aggregate rows for this batch
     * @param batchId the micro-batch id
     * @return the alerts raised while processing it
     */
    public List<Alert> process(Dataset<Row> batch, long batchId) {
        Objects.requireNonNull(batch, "batch must not be null");

        // Cached because the batch is traversed twice: once collected for detection, once written
        // out per partition. Without the cache the second traversal re-executes the entire
        // aggregation, including the Kafka read behind it.
        batch.persist();
        try {
            Instant generatedAt = Instant.now();
            List<Alert> alerts = detect(batch, generatedAt);

            HashSet<String> flaggedKeys = new HashSet<>();
            for (Alert alert : alerts) {
                flaggedKeys.add(alert.redisKey());
            }

            redis.write(batch, flaggedKeys, generatedAt, writtenCount);
            republishFlagged(alerts);

            if (!alerts.isEmpty() && alertCount != null) {
                alertCount.add(alerts.size());
            }
            return alerts;
        } finally {
            batch.unpersist();
        }
    }

    private List<Alert> detect(Dataset<Row> batch, Instant generatedAt) {
        int limit = config.anomalyMaxRowsPerBatch();
        List<Row> rows = batch.limit(limit + 1).collectAsList();
        if (rows.size() > limit) {
            log.warn("Aggregate batch has more than {} rows; anomaly detection skipped for this batch. "
                    + "Dimension cardinality has outgrown driver-side detection.", limit);
            return List.of();
        }

        List<Alert> alerts = new ArrayList<>();
        Instant newestWindow = null;

        for (Row row : rows) {
            Metrics metrics = MetricsCalculator.toMetrics(row, false, generatedAt);
            recent.put(metrics.redisKey(), metrics);

            Instant windowStart = metrics.windowStart();
            if (newestWindow == null || windowStart.isAfter(newestWindow)) {
                newestWindow = windowStart;
            }

            String dimension = metrics.dimension();
            String value = metrics.dimensionValue();

            // Revenue and order volume are scored separately on purpose. A pricing bug moves
            // revenue without moving volume; a bot moves volume without moving revenue. Watching
            // only their product hides both.
            detector.observe(dimension, value, AlertDetector.METRIC_REVENUE, windowStart,
                    toDouble(metrics.totalRevenue())).ifPresent(alerts::add);
            detector.observe(dimension, value, AlertDetector.METRIC_ORDER_COUNT, windowStart,
                    metrics.orderCount()).ifPresent(alerts::add);
        }

        if (newestWindow != null) {
            // Finalise every key whose newest window is older than the newest window anywhere in
            // this batch. Without this a key that stops producing rows entirely is never scored,
            // and "this category has stopped selling" is the alert most worth having.
            alerts.addAll(detector.advanceTo(newestWindow));
            detector.evictIdleBefore(newestWindow.minusSeconds(24L * 3600L));
        }

        for (Alert alert : alerts) {
            log.warn("ANOMALY {}", alert.describe());
        }
        return alerts;
    }

    private void republishFlagged(List<Alert> alerts) {
        for (Alert alert : alerts) {
            Metrics cached = recent.get(alert.redisKey());
            if (cached == null) {
                // The window aged out of the cache before its alert fired. The alert is still
                // logged; only the cached aggregate's flag is lost.
                log.debug("No cached aggregate to flag for {}", alert.redisKey());
                continue;
            }
            Metrics flagged = MetricsCalculator.withAnomaly(cached, true);
            recent.put(flagged.redisKey(), flagged);
            // Written from the driver deliberately: this is one key per alert, and alerts are
            // rare. Spinning up a distributed job to write a single key would cost more than the
            // write.
            redis.put(flagged.redisKey(), MetricsJson.toJson(flagged));
        }
    }

    private static double toDouble(BigDecimal value) {
        return value == null ? 0.0 : value.doubleValue();
    }
}
