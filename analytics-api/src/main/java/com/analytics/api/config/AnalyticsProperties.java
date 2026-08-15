package com.analytics.api.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Everything under the {@code analytics.*} prefix in {@code application.yml}.
 *
 * <h2>Why JavaBean binding rather than a record</h2>
 * Constructor binding on a record is tidier, but it needs {@code @DefaultValue} on every optional
 * parameter or the binder produces nulls for unset properties, and a null timeout on a JDBC pool is
 * the kind of defect that only shows up under load. Plain fields with initialisers mean every
 * default is visible in one place and applies whether or not the key is present in the environment,
 * which matters because this service is configured from three directions: the bundled
 * {@code application.yml}, docker-compose environment variables, and a Kubernetes ConfigMap.
 */
@ConfigurationProperties(prefix = "analytics")
public class AnalyticsProperties {

    private final Hive hive = new Hive();
    private final Metrics metrics = new Metrics();
    private final Websocket websocket = new Websocket();

    /**
     * @return the Hive JDBC settings
     */
    public Hive getHive() {
        return hive;
    }

    /**
     * @return the hot-metrics settings
     */
    public Metrics getMetrics() {
        return metrics;
    }

    /**
     * @return the WebSocket push settings
     */
    public Websocket getWebsocket() {
        return websocket;
    }

    /** Hive JDBC settings for the batch query path. */
    public static class Hive {

        /**
         * Whether the batch endpoints are wired at all.
         *
         * <p>Turning this off is not the same as Hive being down: the endpoints then report
         * {@code DISABLED} rather than {@code UNAVAILABLE}, which is the difference between "nobody
         * configured this" and "this is broken", and the dashboard says so.
         */
        private boolean enabled = true;

        private String jdbcUrl = "jdbc:hive2://localhost:10000/default";
        private String username = "hive";
        private String password = "";

        /** Fully qualified raw event table written by the streaming job's archive query. */
        private String rawEventsTable = "analytics.raw_events";

        /** Fully qualified windowed metrics table written by the streaming job's final query. */
        private String metricsTable = "analytics.windowed_metrics";

        /**
         * Statement timeout. A dashboard request that has been waiting 30 seconds has already
         * failed from the user's point of view; letting it run only ties up a pool connection.
         */
        private int queryTimeoutSeconds = 30;

        /** How long a connection attempt may take before the request is failed. */
        private int connectionTimeoutMillis = 5_000;

        /**
         * Pool size. Small on purpose: HiveServer2 opens a session per connection and each one
         * costs real resources on the cluster, so a large client pool is a way to hurt the
         * warehouse rather than a way to go faster.
         */
        private int poolMaxSize = 4;

        /** Idle connections are closed after this long. */
        private int idleTimeoutMillis = 60_000;

        /** Connections are retired after this long, whether idle or not. */
        private int maxLifetimeMillis = 900_000;

        /**
         * Validation query.
         *
         * <p>Explicit because Hive's JDBC driver does not implement {@code Connection.isValid} in a
         * way a pool can rely on; without a test query, a pool hands out connections whose
         * HiveServer2 session has already been reaped.
         */
        private String validationQuery = "SELECT 1";

        /** Hard cap on rows returned by any batch query. */
        private int maxRows = 500;

        /** How long a batch result is cached before the query is run again. */
        private int cacheTtlSeconds = 60;

        /** Hard bound on distinct cached batch queries. */
        private int cacheMaxEntries = 128;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getJdbcUrl() {
            return jdbcUrl;
        }

        public void setJdbcUrl(String jdbcUrl) {
            this.jdbcUrl = jdbcUrl;
        }

        public String getUsername() {
            return username;
        }

        public void setUsername(String username) {
            this.username = username;
        }

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }

        public String getRawEventsTable() {
            return rawEventsTable;
        }

        public void setRawEventsTable(String rawEventsTable) {
            this.rawEventsTable = rawEventsTable;
        }

        public String getMetricsTable() {
            return metricsTable;
        }

        public void setMetricsTable(String metricsTable) {
            this.metricsTable = metricsTable;
        }

        public int getQueryTimeoutSeconds() {
            return queryTimeoutSeconds;
        }

        public void setQueryTimeoutSeconds(int queryTimeoutSeconds) {
            this.queryTimeoutSeconds = queryTimeoutSeconds;
        }

        public int getConnectionTimeoutMillis() {
            return connectionTimeoutMillis;
        }

        public void setConnectionTimeoutMillis(int connectionTimeoutMillis) {
            this.connectionTimeoutMillis = connectionTimeoutMillis;
        }

        public int getPoolMaxSize() {
            return poolMaxSize;
        }

        public void setPoolMaxSize(int poolMaxSize) {
            this.poolMaxSize = poolMaxSize;
        }

        public int getIdleTimeoutMillis() {
            return idleTimeoutMillis;
        }

        public void setIdleTimeoutMillis(int idleTimeoutMillis) {
            this.idleTimeoutMillis = idleTimeoutMillis;
        }

        public int getMaxLifetimeMillis() {
            return maxLifetimeMillis;
        }

        public void setMaxLifetimeMillis(int maxLifetimeMillis) {
            this.maxLifetimeMillis = maxLifetimeMillis;
        }

        public String getValidationQuery() {
            return validationQuery;
        }

        public void setValidationQuery(String validationQuery) {
            this.validationQuery = validationQuery;
        }

        public int getMaxRows() {
            return maxRows;
        }

        public void setMaxRows(int maxRows) {
            this.maxRows = maxRows;
        }

        public int getCacheTtlSeconds() {
            return cacheTtlSeconds;
        }

        public void setCacheTtlSeconds(int cacheTtlSeconds) {
            this.cacheTtlSeconds = cacheTtlSeconds;
        }

        public int getCacheMaxEntries() {
            return cacheMaxEntries;
        }

        public void setCacheMaxEntries(int cacheMaxEntries) {
            this.cacheMaxEntries = cacheMaxEntries;
        }
    }

    /** Settings for the hot path served out of Redis. */
    public static class Metrics {

        /** Must match {@code WINDOW_DURATION} in the streaming job, default one minute. */
        private int windowSeconds = 60;

        /**
         * Age past which the newest window in Redis is reported as stale.
         *
         * <p>Three windows of headroom at the default: the hot query triggers every ten seconds,
         * so anything older than three minutes means the stream has stopped, not that a batch is
         * late.
         */
        private int stalenessThresholdSeconds = 180;

        /** Lookback used when the caller does not ask for one. */
        private int defaultLookbackMinutes = 30;

        /** Largest lookback a caller may ask for. */
        private int maxLookbackMinutes = 720;

        /**
         * {@code COUNT} hint per {@code SCAN} iteration. A hint, not a limit: Redis may return more
         * or fewer. Larger values mean fewer round trips and longer individual commands.
         */
        private int scanCount = 512;

        /**
         * Hard cap on keys examined in one request.
         *
         * <p>{@code SCAN} is incremental and non-blocking, but an unbounded loop over a very large
         * keyspace still turns one HTTP request into thousands of Redis round trips. When the cap
         * is hit the response says so rather than silently truncating.
         */
        private int scanMaxKeys = 20_000;

        /** How many values to fetch per {@code MGET}. */
        private int fetchBatchSize = 256;

        public int getWindowSeconds() {
            return windowSeconds;
        }

        public void setWindowSeconds(int windowSeconds) {
            this.windowSeconds = windowSeconds;
        }

        public int getStalenessThresholdSeconds() {
            return stalenessThresholdSeconds;
        }

        public void setStalenessThresholdSeconds(int stalenessThresholdSeconds) {
            this.stalenessThresholdSeconds = stalenessThresholdSeconds;
        }

        public int getDefaultLookbackMinutes() {
            return defaultLookbackMinutes;
        }

        public void setDefaultLookbackMinutes(int defaultLookbackMinutes) {
            this.defaultLookbackMinutes = defaultLookbackMinutes;
        }

        public int getMaxLookbackMinutes() {
            return maxLookbackMinutes;
        }

        public void setMaxLookbackMinutes(int maxLookbackMinutes) {
            this.maxLookbackMinutes = maxLookbackMinutes;
        }

        public int getScanCount() {
            return scanCount;
        }

        public void setScanCount(int scanCount) {
            this.scanCount = scanCount;
        }

        public int getScanMaxKeys() {
            return scanMaxKeys;
        }

        public void setScanMaxKeys(int scanMaxKeys) {
            this.scanMaxKeys = scanMaxKeys;
        }

        public int getFetchBatchSize() {
            return fetchBatchSize;
        }

        public void setFetchBatchSize(int fetchBatchSize) {
            this.fetchBatchSize = fetchBatchSize;
        }
    }

    /** Settings for the WebSocket push path. */
    public static class Websocket {

        /** Endpoint path the dashboard connects to. */
        private String path = "/ws/metrics";

        /**
         * Allowed origins. The dashboard is served by this same application, so same-origin is the
         * normal case; the default is deliberately restrictive rather than {@code *}.
         */
        private String[] allowedOrigins = {};

        /**
         * Whether to attempt {@code CONFIG SET notify-keyspace-events} at startup.
         *
         * <p>Set false for a managed Redis where {@code CONFIG} is disabled, so the service goes
         * straight to the polling bridge instead of logging a failure every boot.
         */
        private boolean keyspaceNotifications = true;

        /**
         * Redis logical database the keyspace channel is scoped to. Must match
         * {@code spring.data.redis.database}; the channel name embeds it
         * ({@code __keyevent@0__:set}).
         */
        private int redisDatabase = 0;

        /** Interval of the polling bridge, used when keyspace notifications are unavailable. */
        private long pollIntervalMillis = 2_000;

        /** How often coalesced updates are flushed to clients. */
        private long flushIntervalMillis = 500;

        /** Heartbeat interval, so a client can tell a quiet stream from a dead socket. */
        private long heartbeatIntervalMillis = 20_000;

        /** Per-session send-time limit handed to {@code ConcurrentWebSocketSessionDecorator}. */
        private int sendTimeLimitMillis = 5_000;

        /** Per-session send-buffer limit in bytes. */
        private int bufferSizeLimitBytes = 256 * 1024;

        /** Refuse connections past this many concurrent sessions. */
        private int maxSessions = 200;

        /** Drop a session whose coalescing queue exceeds this many distinct pending keys. */
        private int maxPendingKeysPerSession = 2_000;

        public String getPath() {
            return path;
        }

        public void setPath(String path) {
            this.path = path;
        }

        public String[] getAllowedOrigins() {
            return allowedOrigins.clone();
        }

        public void setAllowedOrigins(String[] allowedOrigins) {
            this.allowedOrigins = allowedOrigins == null ? new String[0] : allowedOrigins.clone();
        }

        public boolean isKeyspaceNotifications() {
            return keyspaceNotifications;
        }

        public void setKeyspaceNotifications(boolean keyspaceNotifications) {
            this.keyspaceNotifications = keyspaceNotifications;
        }

        public int getRedisDatabase() {
            return redisDatabase;
        }

        public void setRedisDatabase(int redisDatabase) {
            this.redisDatabase = redisDatabase;
        }

        public long getPollIntervalMillis() {
            return pollIntervalMillis;
        }

        public void setPollIntervalMillis(long pollIntervalMillis) {
            this.pollIntervalMillis = pollIntervalMillis;
        }

        public long getFlushIntervalMillis() {
            return flushIntervalMillis;
        }

        public void setFlushIntervalMillis(long flushIntervalMillis) {
            this.flushIntervalMillis = flushIntervalMillis;
        }

        public long getHeartbeatIntervalMillis() {
            return heartbeatIntervalMillis;
        }

        public void setHeartbeatIntervalMillis(long heartbeatIntervalMillis) {
            this.heartbeatIntervalMillis = heartbeatIntervalMillis;
        }

        public int getSendTimeLimitMillis() {
            return sendTimeLimitMillis;
        }

        public void setSendTimeLimitMillis(int sendTimeLimitMillis) {
            this.sendTimeLimitMillis = sendTimeLimitMillis;
        }

        public int getBufferSizeLimitBytes() {
            return bufferSizeLimitBytes;
        }

        public void setBufferSizeLimitBytes(int bufferSizeLimitBytes) {
            this.bufferSizeLimitBytes = bufferSizeLimitBytes;
        }

        public int getMaxSessions() {
            return maxSessions;
        }

        public void setMaxSessions(int maxSessions) {
            this.maxSessions = maxSessions;
        }

        public int getMaxPendingKeysPerSession() {
            return maxPendingKeysPerSession;
        }

        public void setMaxPendingKeysPerSession(int maxPendingKeysPerSession) {
            this.maxPendingKeysPerSession = maxPendingKeysPerSession;
        }
    }
}
