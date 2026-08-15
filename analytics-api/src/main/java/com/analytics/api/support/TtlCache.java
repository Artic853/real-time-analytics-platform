package com.analytics.api.support;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * A small time-to-live cache with single-flight loading and a bounded entry count.
 *
 * <h2>Why not {@code @Cacheable}</h2>
 * Spring's cache abstraction is the obvious reach, but its only zero-dependency backend
 * ({@code ConcurrentMapCacheManager}) has <b>no TTL at all</b>. A batch dashboard query cached
 * forever is worse than one not cached: it goes stale invisibly, and the only sign is that
 * yesterday's number never changes. Getting a TTL means adding Caffeine or Redis as a cache
 * backend, which is a heavier dependency than the fifty lines below and, in Redis's case, would
 * mean this API cached its Hive results in the same store the streaming job writes to.
 *
 * <h2>Single flight</h2>
 * The load happens inside {@link ConcurrentHashMap#compute}, so concurrent callers asking for the
 * same key block on that key's bin rather than all launching the same expensive Hive query. This
 * is deliberate: the failure mode of a naive get-then-load cache is a thundering herd exactly when
 * the system is slowest, because a cold cache and a slow backend arrive together. Different keys
 * are not blocked by each other.
 *
 * <h2>What is not cached</h2>
 * A failed load is not cached. Caching a failure means one Hive hiccup is served for the whole TTL
 * after Hive recovers.
 *
 * <p>Pure JDK, so the eviction and expiry logic is unit tested with an injected clock rather than
 * with {@code Thread.sleep}.
 *
 * @param <V> the cached value type
 */
public final class TtlCache<V> {

    private record Entry<V>(V value, Instant expiresAt) {
    }

    private final ConcurrentHashMap<String, Entry<V>> entries = new ConcurrentHashMap<>();
    private final Duration ttl;
    private final int maxEntries;
    private final Supplier<Instant> clock;
    private final AtomicLong hits = new AtomicLong();
    private final AtomicLong misses = new AtomicLong();

    /**
     * Creates a cache with the system clock.
     *
     * @param ttl        how long an entry stays fresh
     * @param maxEntries hard bound on entries; the cache is cleared when it is exceeded
     */
    public TtlCache(Duration ttl, int maxEntries) {
        this(ttl, maxEntries, Instant::now);
    }

    /**
     * Creates a cache with an injectable clock, for tests.
     *
     * @param ttl        how long an entry stays fresh
     * @param maxEntries hard bound on entries
     * @param clock      supplies the current instant
     */
    public TtlCache(Duration ttl, int maxEntries, Supplier<Instant> clock) {
        this.ttl = Objects.requireNonNull(ttl, "ttl must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        if (ttl.isNegative() || ttl.isZero()) {
            throw new IllegalArgumentException("ttl must be positive, got " + ttl);
        }
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive, got " + maxEntries);
        }
        this.maxEntries = maxEntries;
    }

    /**
     * Returns the cached value for {@code key}, loading it if absent or expired.
     *
     * @param key    the cache key
     * @param loader computes the value on a miss; must not return null
     * @return the cached or freshly loaded value
     */
    public V get(String key, Supplier<V> loader) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(loader, "loader must not be null");

        Instant now = clock.get();
        Entry<V> existing = entries.get(key);
        if (existing != null && existing.expiresAt().isAfter(now)) {
            hits.incrementAndGet();
            return existing.value();
        }

        // A crude bound rather than an LRU: the key space here is (endpoint, parameters) for a
        // handful of dashboard queries, so it is small by construction and a bound only has to stop
        // a pathological caller from growing the heap. Clearing is cheaper and simpler than
        // maintaining recency, and the cost of a cleared cache is one extra query per key.
        if (entries.size() >= maxEntries) {
            entries.clear();
        }

        Entry<V> loaded = entries.compute(key, (k, current) -> {
            Instant at = clock.get();
            if (current != null && current.expiresAt().isAfter(at)) {
                return current;   // another thread won the race while this one waited
            }
            V value = loader.get();
            Objects.requireNonNull(value, "loader must not return null for key " + k);
            return new Entry<>(value, at.plus(ttl));
        });
        misses.incrementAndGet();
        return loaded.value();
    }

    /**
     * Returns the cached value only if it is present and fresh, without loading.
     *
     * @param key the cache key
     * @return the value, or empty
     */
    public Optional<V> peek(String key) {
        Entry<V> entry = entries.get(key);
        if (entry == null || !entry.expiresAt().isAfter(clock.get())) {
            return Optional.empty();
        }
        return Optional.of(entry.value());
    }

    /** Drops every entry. */
    public void clear() {
        entries.clear();
    }

    /**
     * Cache counters, for the actuator info endpoint and for tests.
     *
     * @return hits, misses and current size
     */
    public Map<String, Long> stats() {
        return Map.of(
                "hits", hits.get(),
                "misses", misses.get(),
                "size", (long) entries.size());
    }
}
