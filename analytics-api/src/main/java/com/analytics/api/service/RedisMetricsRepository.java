package com.analytics.api.service;

import com.analytics.api.config.AnalyticsProperties;
import com.analytics.api.support.MetricKey;
import com.analytics.api.support.MetricsCodec;
import com.analytics.common.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Reads the hot windowed metrics the Spark job caches in Redis.
 *
 * <h2>SCAN, never KEYS</h2>
 * <b>{@code KEYS} is never used here, and that is not a style preference.</b> Redis executes
 * commands on a single thread, and {@code KEYS pattern} walks the entire keyspace inside one
 * command: for the duration of that walk, every other client — including the Spark job trying to
 * write the next window — is blocked. On a keyspace of a few dozen keys it is invisible; on a
 * production keyspace it is a multi-second stall of the whole database, triggered by an
 * unauthenticated HTTP request.
 *
 * <p>The guide this project is modelled on used {@code KEYS metrics:*} on the dashboard's hottest
 * endpoint. {@code SCAN} is the fix: it is a cursor, it returns a bounded slice per call, and other
 * clients run between iterations. The costs are real and are handled here rather than ignored:
 * <ul>
 *   <li>{@code SCAN} guarantees only that keys present for the whole iteration are returned at
 *       least once. Duplicates are possible, so results are collected into a map keyed by the Redis
 *       key.</li>
 *   <li>{@code COUNT} is a hint per iteration, not a limit on the total, so this class keeps its
 *       own hard cap ({@code analytics.metrics.scan-max-keys}) and reports when it was hit rather
 *       than silently returning a partial answer.</li>
 *   <li>{@code MATCH} filters after keys are read from the keyspace, so a narrow pattern reduces
 *       what crosses the wire but not what Redis walks. That is why the pattern is built from the
 *       caller's filter — it is still worth doing — and why the cap exists anyway.</li>
 * </ul>
 *
 * <h2>Keys are parsed, not trusted</h2>
 * Every key is parsed with {@link MetricKey#parse(String)} and every value with
 * {@link MetricsCodec}, both of which reject rather than guess. A key this API did not expect
 * (the streaming job also writes {@code stream:progress:*} into the same database) is skipped, and
 * a value that is not a valid {@code Metrics} document is logged and skipped. Neither turns into a
 * 500, and neither turns into a fabricated row.
 */
@Repository
public class RedisMetricsRepository {

    private static final Logger log = LoggerFactory.getLogger(RedisMetricsRepository.class);

    private final StringRedisTemplate redis;
    private final AnalyticsProperties properties;

    /**
     * Creates the repository.
     *
     * @param redis      the string-serialised template; the streaming job writes plain UTF-8 JSON,
     *                   so any other serializer here would read back mojibake
     * @param properties scan bounds and thresholds
     */
    public RedisMetricsRepository(StringRedisTemplate redis, AnalyticsProperties properties) {
        this.redis = Objects.requireNonNull(redis, "redis must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    /**
     * The outcome of one scan.
     *
     * @param metrics     the aggregates found, oldest window first
     * @param keysScanned how many keys the cursor returned, including skipped ones
     * @param truncated   true when the hard key cap stopped the scan early
     * @param malformed   how many values failed to parse
     */
    public record ScanResult(List<Metrics> metrics, int keysScanned, boolean truncated, int malformed) {

        /** An empty result, for the paths that short-circuit. */
        public static final ScanResult EMPTY = new ScanResult(List.of(), 0, false, 0);
    }

    /**
     * Scans for every cached window of a dimension slice at or after {@code from}.
     *
     * @param dimension      the dimension to match, or null for every dimension
     * @param dimensionValue the slice to match, or null for every slice
     * @param from           inclusive lower bound on {@code windowStart}
     * @return the aggregates found
     * @throws BackendUnavailableException if Redis cannot be reached
     */
    public ScanResult scan(String dimension, String dimensionValue, Instant from) {
        Objects.requireNonNull(from, "from must not be null");

        String pattern = MetricKey.scanPattern(dimension, dimensionValue);
        int maxKeys = properties.getMetrics().getScanMaxKeys();
        ScanOptions options = ScanOptions.scanOptions()
                .match(pattern)
                .count(properties.getMetrics().getScanCount())
                .build();

        // LinkedHashMap: SCAN may return the same key twice within one iteration, and de-duplicating
        // by key is cheaper and more obviously correct than trying to reason about when it will not.
        Map<String, MetricKey> wanted = new LinkedHashMap<>();
        int scanned = 0;
        boolean truncated = false;

        try (Cursor<String> cursor = redis.scan(options)) {
            while (cursor.hasNext()) {
                if (scanned >= maxKeys) {
                    truncated = true;
                    log.warn("SCAN of '{}' hit the {} key cap; the response will say it is partial",
                            pattern, maxKeys);
                    break;
                }
                String key = cursor.next();
                scanned++;
                MetricKey parsed = MetricKey.parse(key).orElse(null);
                if (parsed == null) {
                    continue;   // not ours: stream:progress:*, or a key from another writer
                }
                if (parsed.windowStart().isBefore(from)) {
                    continue;   // outside the lookback; the TTL keeps older windows around
                }
                wanted.put(key, parsed);
            }
        } catch (DataAccessException e) {
            throw new BackendUnavailableException("redis", "Redis is unreachable: " + e.getMessage(), e);
        }

        if (wanted.isEmpty()) {
            return new ScanResult(List.of(), scanned, truncated, 0);
        }

        List<Metrics> found = fetch(new ArrayList<>(wanted.keySet()));
        int malformed = wanted.size() - found.size();
        found.sort((a, b) -> {
            int byWindow = a.windowStart().compareTo(b.windowStart());
            if (byWindow != 0) {
                return byWindow;
            }
            int byDimension = a.dimension().compareTo(b.dimension());
            return byDimension != 0 ? byDimension : a.dimensionValue().compareTo(b.dimensionValue());
        });
        return new ScanResult(found, scanned, truncated, malformed);
    }

    /**
     * Reads one key.
     *
     * @param key the Redis key
     * @return the aggregate, or empty when the key is gone or its value is malformed
     * @throws BackendUnavailableException if Redis cannot be reached
     */
    public Optional<Metrics> get(String key) {
        Objects.requireNonNull(key, "key must not be null");
        String value;
        try {
            value = redis.opsForValue().get(key);
        } catch (DataAccessException e) {
            throw new BackendUnavailableException("redis", "Redis is unreachable: " + e.getMessage(), e);
        }
        if (value == null) {
            // Expired between the SCAN and the GET. Normal: keys carry a TTL.
            return Optional.empty();
        }
        try {
            return Optional.of(MetricsCodec.parse(value));
        } catch (MetricsCodec.MalformedMetricsException e) {
            log.warn("Skipping malformed metrics value at key {}: {}", key, e.getMessage());
            return Optional.empty();
        }
    }

    /**
     * Fetches many keys in bounded batches.
     *
     * <p>Batched rather than one {@code MGET} for everything: a single command asking for twenty
     * thousand values is one very large reply built in Redis's memory and one very large frame on
     * the wire, which is exactly the kind of latency spike that makes an "optimisation" a
     * regression.
     *
     * @param keys the keys, in the order they should be attempted
     * @return the aggregates that were present and parseable
     * @throws BackendUnavailableException if Redis cannot be reached
     */
    public List<Metrics> fetch(List<String> keys) {
        Objects.requireNonNull(keys, "keys must not be null");
        List<Metrics> out = new ArrayList<>(keys.size());
        int batch = Math.max(1, properties.getMetrics().getFetchBatchSize());

        for (int start = 0; start < keys.size(); start += batch) {
            List<String> slice = keys.subList(start, Math.min(keys.size(), start + batch));
            List<String> values;
            try {
                values = redis.opsForValue().multiGet(slice);
            } catch (DataAccessException e) {
                throw new BackendUnavailableException("redis", "Redis is unreachable: " + e.getMessage(), e);
            }
            if (values == null) {
                continue;
            }
            for (int i = 0; i < values.size(); i++) {
                String value = values.get(i);
                if (value == null) {
                    continue;   // expired between SCAN and MGET
                }
                try {
                    out.add(MetricsCodec.parse(value));
                } catch (MetricsCodec.MalformedMetricsException e) {
                    log.warn("Skipping malformed metrics value at key {}: {}",
                            slice.get(i), e.getMessage());
                }
            }
        }
        return out;
    }

    /** The key the liveness probe reads. It is never written; only the round trip matters. */
    static final String PROBE_KEY = "analytics:api:probe";

    /**
     * A cheap liveness probe used by the health indicator.
     *
     * <p>A {@code GET} of a key that does not exist rather than a {@code PING}. Both prove the same
     * thing — a command reached the server and a reply came back — but {@code GET} goes through
     * {@code ValueOperations}, which is stable API, whereas reaching {@code PING} means going down
     * to {@code RedisConnection}, whose command-delegation methods Spring Data has been moving
     * behind {@code serverCommands()} / {@code connectionCommands()} accessors across versions.
     * A health check is the last place that should break on a driver upgrade.
     *
     * @return true when Redis answers
     */
    public boolean ping() {
        try {
            redis.opsForValue().get(PROBE_KEY);
            return true;
        } catch (DataAccessException | IllegalStateException e) {
            log.debug("Redis liveness probe failed: {}", e.getMessage());
            return false;
        }
    }
}
