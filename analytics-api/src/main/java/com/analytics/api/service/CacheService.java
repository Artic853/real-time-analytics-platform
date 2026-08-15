package com.analytics.api.service;

import com.analytics.api.config.AnalyticsProperties;
import com.analytics.api.support.TtlCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A small time-to-live cache in front of the expensive batch queries.
 *
 * <h2>What is cached, and what is not</h2>
 * Only the Hive path. The Redis path is already a cache — it is the whole reason the streaming job
 * writes there — and putting a second cache in front of it would add staleness to the one part of
 * the system whose entire job is being fresh.
 *
 * <p>The TTL is short by design ({@code analytics.hive.cache-ttl-seconds}, one minute by default).
 * The batch tables are written by a streaming query on a sixty second trigger, so a longer TTL
 * would hide new data, and a much shorter one would let a page refresh re-run a full warehouse
 * scan. The cache is keyed by the query and its parameters, so two callers asking different
 * questions do not share an answer.
 *
 * <h2>Why a failure is never cached</h2>
 * {@link TtlCache} propagates a failing loader instead of storing the failure. Caching an
 * exception means one Hive hiccup is replayed to every caller for the rest of the TTL, long after
 * Hive has recovered — the cache turns a five second outage into a one minute one.
 */
@Service
public class CacheService {

    private static final Logger log = LoggerFactory.getLogger(CacheService.class);

    private final TtlCache<Object> batchCache;
    private final Duration ttl;

    /**
     * Creates the service.
     *
     * @param properties supplies the TTL and the entry bound
     */
    public CacheService(AnalyticsProperties properties) {
        Objects.requireNonNull(properties, "properties must not be null");
        this.ttl = Duration.ofSeconds(Math.max(1, properties.getHive().getCacheTtlSeconds()));
        this.batchCache = new TtlCache<>(ttl, Math.max(1, properties.getHive().getCacheMaxEntries()));
        log.info("Batch query cache: ttl={}s, maxEntries={}", ttl.toSeconds(),
                properties.getHive().getCacheMaxEntries());
    }

    /**
     * Returns a cached batch result, computing it on a miss.
     *
     * @param key    identifies the query and every parameter that changes its answer
     * @param type   the expected value type; the cache is heterogeneous, so the cast is checked
     * @param loader runs the query
     * @param <T>    the value type
     * @return the cached or freshly computed value
     */
    public <T> T batch(String key, Class<T> type, Supplier<T> loader) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(type, "type must not be null");
        return type.cast(batchCache.get(key, loader::get));
    }

    /**
     * Whether a key is currently cached and fresh.
     *
     * <p>Used only to tell the caller whether the answer it got came from Hive or from here, which
     * the response reports honestly rather than pretending every read was live.
     *
     * @param key the cache key
     * @return true when a fresh entry exists
     */
    public boolean isCached(String key) {
        return batchCache.peek(key).isPresent();
    }

    /** Drops every cached batch result. */
    public void clear() {
        batchCache.clear();
    }

    /**
     * Cache counters for the actuator info endpoint.
     *
     * @return hits, misses and size
     */
    public Map<String, Long> stats() {
        return batchCache.stats();
    }

    /**
     * @return the configured entry lifetime
     */
    public Duration ttl() {
        return ttl;
    }
}
