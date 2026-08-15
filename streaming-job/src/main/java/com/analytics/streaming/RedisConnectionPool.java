package com.analytics.streaming;

import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One Jedis connection pool per (host, port) per JVM.
 *
 * <h2>Why a static holder rather than a field</h2>
 * A Spark executor is a long-lived JVM that runs many tasks, and a {@code foreachPartition}
 * closure is deserialised fresh for every task. Anything the closure constructs is therefore
 * constructed once per partition per micro-batch: at a ten second trigger with eight partitions
 * that is nearly 200,000 TCP connections a week, all of them opened and dropped again after
 * writing a few keys. Redis notices, and so does the socket layer's TIME_WAIT table.
 *
 * <p>Holding the pool in a static map means the closure looks up a pool that already exists, the
 * connections stay warm across batches, and pool size stays bounded per executor rather than per
 * task. The map is keyed by host and port so that a job writing to two Redis instances does not
 * silently share one pool between them.
 *
 * <p>{@link ConcurrentHashMap#computeIfAbsent} does the construction, so two tasks starting at
 * the same instant on the same executor cannot both build a pool and leak one of them.
 *
 * <p>This class has no Spark imports on purpose: it is ordinary JVM-scoped resource management
 * and nothing about it should depend on the executor model.
 */
final class RedisConnectionPool {

    private static final Map<String, JedisPool> POOLS = new ConcurrentHashMap<>();

    static {
        // Executors are killed rather than shut down politely often enough that this is not a
        // guarantee, but when the JVM does exit cleanly the pools close instead of leaving
        // connections for Redis to time out on its own.
        Runtime.getRuntime().addShutdownHook(new Thread(RedisConnectionPool::closeAll, "redis-pool-shutdown"));
    }

    private RedisConnectionPool() {
    }

    /**
     * Returns the pool for a Redis endpoint, creating it on first use.
     *
     * @param host          Redis host
     * @param port          Redis port
     * @param maxTotal      maximum connections this JVM will open to that endpoint
     * @param timeoutMillis connect and socket timeout
     * @return the shared pool
     */
    static JedisPool get(String host, int port, int maxTotal, int timeoutMillis) {
        String key = host + ":" + port;
        return POOLS.computeIfAbsent(key, k -> build(host, port, maxTotal, timeoutMillis));
    }

    private static JedisPool build(String host, int port, int maxTotal, int timeoutMillis) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(maxTotal);
        poolConfig.setMaxIdle(maxTotal);
        // Keep one connection warm. An executor that goes quiet between batches would otherwise
        // pay the full connect cost again on the next one.
        poolConfig.setMinIdle(1);
        // Block rather than fail when every connection is busy: a task that waits two seconds is
        // recoverable, a task that throws takes the whole micro-batch down with it.
        poolConfig.setBlockWhenExhausted(true);
        poolConfig.setMaxWait(java.time.Duration.ofMillis(timeoutMillis));
        // Validate on borrow. Redis restarts, and a stale socket handed to a task surfaces as a
        // mid-batch write failure that Spark retries as a whole task.
        poolConfig.setTestOnBorrow(true);
        return new JedisPool(poolConfig, host, port, timeoutMillis);
    }

    /** Closes every pool this JVM opened. Idempotent. */
    static void closeAll() {
        for (Map.Entry<String, JedisPool> entry : POOLS.entrySet()) {
            try {
                entry.getValue().close();
            } catch (RuntimeException ignored) {
                // Shutdown path: nothing useful to do with a failure to close a pool.
            }
        }
        POOLS.clear();
    }
}
