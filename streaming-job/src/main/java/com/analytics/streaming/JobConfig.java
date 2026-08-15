package com.analytics.streaming;

import java.io.Serializable;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Immutable runtime configuration for {@link StreamingJob}.
 *
 * <p>Resolution order, lowest precedence first: built-in default, then environment variable, then
 * command line flag. Environment variables suit container deployment, flags suit ad-hoc
 * {@code spark-submit} runs, and a flag must always be able to override the environment it was
 * launched in. This mirrors {@code com.analytics.producer.ProducerOptions} on purpose: two
 * deployables in one system should not have two different configuration idioms.
 *
 * <p><b>There is deliberately no default for the Spark master.</b> {@link #sparkMaster()} is empty
 * unless explicitly set, and {@link StreamingJob} only calls
 * {@code SparkSession.Builder.master(...)} when it is non-empty. Hardcoding a master in source
 * (a {@code k8s://...} or {@code spark://...} URL, or {@code local[*]}) makes the jar undeployable
 * anywhere else and silently overrides what {@code spark-submit --master} was told. The launcher
 * owns that decision; this job only accepts an override for local debugging.
 *
 * <p>This class has <b>no Spark, Kafka or Redis imports</b>. That is what lets it be compiled and
 * unit tested without a cluster, which matters because configuration parsing is exactly the kind
 * of code that is never exercised until a 3am deploy.
 *
 * @param sparkMaster              Spark master URL; empty means "whatever spark-submit says"
 * @param appName                  Spark application name, also the prefix of the query names
 * @param kafkaBootstrapServers    Kafka bootstrap servers
 * @param kafkaTopic               source topic
 * @param startingOffsets          {@code earliest}, {@code latest}, or an offsets JSON string.
 *                                 Only consulted when a query has no checkpoint yet
 * @param maxOffsetsPerTrigger     rate limit per micro-batch; 0 means unlimited
 * @param checkpointLocation       root directory for per-query checkpoints
 * @param warehouseLocation        {@code spark.sql.warehouse.dir}
 * @param hiveEnabled              whether to enable Hive support and write through the metastore
 * @param hiveMetastoreUris        thrift URI of the metastore; empty leaves Spark's default
 * @param database                 Hive database for the output tables
 * @param rawEventsTable           table name for the raw event archive
 * @param metricsTable             table name for the finalised windowed metrics
 * @param deadLetterLocation       path for records that failed to parse or validate
 * @param redisHost                Redis host for the hot metrics cache
 * @param redisPort                Redis port
 * @param redisTtlSeconds          TTL applied to every metrics key
 * @param redisPoolMaxTotal        max pooled Jedis connections per executor JVM
 * @param redisTimeoutMillis       socket/connect timeout for Redis
 * @param windowDuration           tumbling window length, Spark duration syntax
 * @param watermarkDelay           allowed lateness, Spark duration syntax
 * @param metricsTriggerInterval   trigger interval of the hot metrics query
 * @param rawTriggerInterval       trigger interval of the raw archive query
 * @param shufflePartitions        {@code spark.sql.shuffle.partitions}
 * @param stateStoreProvider       optional state store provider class name; empty keeps the default
 * @param finalMetricsEnabled      whether to run the append-mode query that archives final windows
 * @param anomalyBaselineWindows   how many past windows form the anomaly baseline
 * @param anomalyMinSamples        minimum baseline samples before any alert can fire
 * @param anomalyWarningZ          |z| at which a WARNING fires
 * @param anomalySevereZ           |z| at which a SEVERE fires
 * @param anomalyCriticalZ         |z| at which a CRITICAL fires
 * @param anomalyCooldownMinutes   per-key event-time cooldown between alerts
 * @param anomalyMaxRowsPerBatch   safety bound on rows pulled to the driver for detection
 */
public record JobConfig(
        String sparkMaster,
        String appName,
        String kafkaBootstrapServers,
        String kafkaTopic,
        String startingOffsets,
        long maxOffsetsPerTrigger,
        String checkpointLocation,
        String warehouseLocation,
        boolean hiveEnabled,
        String hiveMetastoreUris,
        String database,
        String rawEventsTable,
        String metricsTable,
        String deadLetterLocation,
        String redisHost,
        int redisPort,
        int redisTtlSeconds,
        int redisPoolMaxTotal,
        int redisTimeoutMillis,
        String windowDuration,
        String watermarkDelay,
        String metricsTriggerInterval,
        String rawTriggerInterval,
        int shufflePartitions,
        String stateStoreProvider,
        boolean finalMetricsEnabled,
        int anomalyBaselineWindows,
        int anomalyMinSamples,
        double anomalyWarningZ,
        double anomalySevereZ,
        double anomalyCriticalZ,
        int anomalyCooldownMinutes,
        int anomalyMaxRowsPerBatch) implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String DEFAULT_APP_NAME = "rt-analytics-streaming";
    public static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    public static final String DEFAULT_TOPIC = "ecommerce.events";
    public static final String DEFAULT_STARTING_OFFSETS = "latest";
    public static final String DEFAULT_CHECKPOINT_LOCATION = "/tmp/rt-analytics/checkpoints";
    public static final String DEFAULT_WAREHOUSE_LOCATION = "/tmp/rt-analytics/warehouse";
    public static final String DEFAULT_DATABASE = "analytics";
    public static final String DEFAULT_RAW_EVENTS_TABLE = "raw_events";
    public static final String DEFAULT_METRICS_TABLE = "windowed_metrics";
    public static final String DEFAULT_DEAD_LETTER_LOCATION = "/tmp/rt-analytics/dead-letter";
    public static final String DEFAULT_REDIS_HOST = "localhost";
    public static final int DEFAULT_REDIS_PORT = 6379;

    /**
     * Default Redis TTL, one hour.
     *
     * <p>Comfortably longer than the dashboard's lookback window, as {@code docs/EVENT_SCHEMA.md}
     * requires, and short enough that a job that stops writing does not leave a dashboard showing
     * stale numbers forever. Without a TTL the key space grows without bound: one key per window
     * per dimension value, for as long as the job runs.
     */
    public static final int DEFAULT_REDIS_TTL_SECONDS = 3600;

    public static final int DEFAULT_REDIS_POOL_MAX_TOTAL = 8;
    public static final int DEFAULT_REDIS_TIMEOUT_MILLIS = 2000;

    /**
     * Default tumbling window, one minute.
     *
     * <p>Matches the {@code Metrics} example in {@code docs/EVENT_SCHEMA.md}
     * (10:15:00 to 10:16:00).
     */
    public static final String DEFAULT_WINDOW_DURATION = "1 minute";

    /** Default allowed lateness. */
    public static final String DEFAULT_WATERMARK_DELAY = "5 minutes";

    public static final String DEFAULT_METRICS_TRIGGER_INTERVAL = "10 seconds";
    public static final String DEFAULT_RAW_TRIGGER_INTERVAL = "60 seconds";

    /**
     * Default shuffle partitions.
     *
     * <p>Spark's default of 200 is wrong for this job by two orders of magnitude. Every micro-batch
     * would produce 200 tasks and, on the Hive sink, up to 200 files per partition directory per
     * batch. On a stream with a 10 second trigger that is millions of tiny files a week.
     */
    public static final int DEFAULT_SHUFFLE_PARTITIONS = 8;

    public static final int DEFAULT_ANOMALY_BASELINE_WINDOWS = 30;
    public static final int DEFAULT_ANOMALY_MIN_SAMPLES = 8;
    public static final double DEFAULT_ANOMALY_WARNING_Z = 3.0;
    public static final double DEFAULT_ANOMALY_SEVERE_Z = 4.5;
    public static final double DEFAULT_ANOMALY_CRITICAL_Z = 6.0;
    public static final int DEFAULT_ANOMALY_COOLDOWN_MINUTES = 10;
    public static final int DEFAULT_ANOMALY_MAX_ROWS_PER_BATCH = 5000;

    /**
     * Spark's interval syntax as this job accepts it: a positive integer and a time unit, for
     * example {@code 30 seconds} or {@code 1 minute}. Validated here rather than left to Spark,
     * because an unparseable interval string otherwise surfaces as an
     * {@code IllegalArgumentException} thrown from deep inside query planning, minutes after
     * launch, with no hint that a configuration value was at fault.
     */
    private static final Pattern DURATION_PATTERN =
            Pattern.compile("\\d+\\s+(millisecond|second|minute|hour|day)s?", Pattern.CASE_INSENSITIVE);

    /** Validates the configuration. */
    public JobConfig {
        Objects.requireNonNull(sparkMaster, "sparkMaster must not be null");
        Objects.requireNonNull(hiveMetastoreUris, "hiveMetastoreUris must not be null");
        Objects.requireNonNull(stateStoreProvider, "stateStoreProvider must not be null");

        requireText(appName, "appName");
        requireText(kafkaBootstrapServers, "kafkaBootstrapServers");
        requireText(kafkaTopic, "kafkaTopic");
        requireText(startingOffsets, "startingOffsets");
        requireText(checkpointLocation, "checkpointLocation");
        requireText(warehouseLocation, "warehouseLocation");
        requireText(database, "database");
        requireText(rawEventsTable, "rawEventsTable");
        requireText(metricsTable, "metricsTable");
        requireText(deadLetterLocation, "deadLetterLocation");
        requireText(redisHost, "redisHost");

        requireDuration(windowDuration, "windowDuration");
        requireDuration(watermarkDelay, "watermarkDelay");
        requireDuration(metricsTriggerInterval, "metricsTriggerInterval");
        requireDuration(rawTriggerInterval, "rawTriggerInterval");

        if (maxOffsetsPerTrigger < 0) {
            throw new IllegalArgumentException(
                    "maxOffsetsPerTrigger must not be negative, got " + maxOffsetsPerTrigger);
        }
        requirePositive(redisPort, "redisPort");
        if (redisPort > 65535) {
            throw new IllegalArgumentException("redisPort must be a valid port, got " + redisPort);
        }
        requirePositive(redisTtlSeconds, "redisTtlSeconds");
        requirePositive(redisPoolMaxTotal, "redisPoolMaxTotal");
        requirePositive(redisTimeoutMillis, "redisTimeoutMillis");
        requirePositive(shufflePartitions, "shufflePartitions");
        requirePositive(anomalyBaselineWindows, "anomalyBaselineWindows");
        requirePositive(anomalyMinSamples, "anomalyMinSamples");
        requirePositive(anomalyMaxRowsPerBatch, "anomalyMaxRowsPerBatch");

        if (anomalyMinSamples > anomalyBaselineWindows) {
            throw new IllegalArgumentException("anomalyMinSamples (" + anomalyMinSamples
                    + ") must not exceed anomalyBaselineWindows (" + anomalyBaselineWindows + ")");
        }
        if (anomalyCooldownMinutes < 0) {
            throw new IllegalArgumentException(
                    "anomalyCooldownMinutes must not be negative, got " + anomalyCooldownMinutes);
        }
        if (!(anomalyWarningZ > 0)) {
            throw new IllegalArgumentException("anomalyWarningZ must be positive, got " + anomalyWarningZ);
        }
        if (!(anomalySevereZ > anomalyWarningZ) || !(anomalyCriticalZ > anomalySevereZ)) {
            throw new IllegalArgumentException("anomaly z thresholds must be strictly increasing, got warning="
                    + anomalyWarningZ + " severe=" + anomalySevereZ + " critical=" + anomalyCriticalZ);
        }
    }

    /** @return the fully qualified name of the raw event table */
    public String qualifiedRawEventsTable() {
        return database + "." + rawEventsTable;
    }

    /** @return the fully qualified name of the windowed metrics table */
    public String qualifiedMetricsTable() {
        return database + "." + metricsTable;
    }

    /**
     * Checkpoint directory for one named query.
     *
     * <p>Every query gets its own subdirectory. Two queries sharing a checkpoint directory is not
     * a tidiness problem, it is corruption: the offset and commit logs are per-query and the
     * second query will read the first one's offsets.
     *
     * @param queryName the query name
     * @return the checkpoint path for that query
     */
    public String checkpointFor(String queryName) {
        requireText(queryName, "queryName");
        return trimTrailingSlash(checkpointLocation) + "/" + queryName;
    }

    /**
     * Directory holding the commit markers that make the Hive sink skip already-applied batches.
     *
     * @param queryName the query name
     * @return the marker directory path
     */
    public String commitMarkerDirFor(String queryName) {
        return checkpointFor(queryName) + "/sink-commits";
    }

    /** @return the path the raw event table is stored at when Hive support is disabled */
    public String rawEventsPath() {
        return trimTrailingSlash(warehouseLocation) + "/" + database + ".db/" + rawEventsTable;
    }

    /** @return the path the metrics table is stored at when Hive support is disabled */
    public String metricsPath() {
        return trimTrailingSlash(warehouseLocation) + "/" + database + ".db/" + metricsTable;
    }

    /**
     * Parses configuration from command line arguments and an environment map.
     *
     * @param args command line arguments as forwarded by spark-submit
     * @param env  the environment, normally {@code System.getenv()}
     * @return the resolved configuration
     * @throws IllegalArgumentException if a flag is unknown, a value is missing, or a value does
     *                                  not parse or validate
     */
    public static JobConfig parse(String[] args, Map<String, String> env) {
        Objects.requireNonNull(args, "args must not be null");
        Objects.requireNonNull(env, "env must not be null");

        String sparkMaster = envOr(env, "SPARK_MASTER_URL", "");
        String appName = envOr(env, "APP_NAME", DEFAULT_APP_NAME);
        String bootstrap = envOr(env, "KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS);
        String topic = envOr(env, "KAFKA_TOPIC", DEFAULT_TOPIC);
        String startingOffsets = envOr(env, "KAFKA_STARTING_OFFSETS", DEFAULT_STARTING_OFFSETS);
        long maxOffsets = parseLong(envOr(env, "KAFKA_MAX_OFFSETS_PER_TRIGGER", "0"),
                "KAFKA_MAX_OFFSETS_PER_TRIGGER");
        String checkpoint = envOr(env, "CHECKPOINT_LOCATION", DEFAULT_CHECKPOINT_LOCATION);
        String warehouse = envOr(env, "WAREHOUSE_LOCATION", DEFAULT_WAREHOUSE_LOCATION);
        boolean hiveEnabled = parseBoolean(envOr(env, "HIVE_ENABLED", "true"), "HIVE_ENABLED");
        String metastoreUris = envOr(env, "HIVE_METASTORE_URIS", "");
        String database = envOr(env, "ANALYTICS_DATABASE", DEFAULT_DATABASE);
        String rawTable = envOr(env, "RAW_EVENTS_TABLE", DEFAULT_RAW_EVENTS_TABLE);
        String metricsTable = envOr(env, "METRICS_TABLE", DEFAULT_METRICS_TABLE);
        String deadLetter = envOr(env, "DEAD_LETTER_LOCATION", DEFAULT_DEAD_LETTER_LOCATION);
        String redisHost = envOr(env, "REDIS_HOST", DEFAULT_REDIS_HOST);
        int redisPort = parseInt(envOr(env, "REDIS_PORT", Integer.toString(DEFAULT_REDIS_PORT)), "REDIS_PORT");
        int redisTtl = parseInt(envOr(env, "REDIS_TTL_SECONDS",
                Integer.toString(DEFAULT_REDIS_TTL_SECONDS)), "REDIS_TTL_SECONDS");
        int redisPool = parseInt(envOr(env, "REDIS_POOL_MAX_TOTAL",
                Integer.toString(DEFAULT_REDIS_POOL_MAX_TOTAL)), "REDIS_POOL_MAX_TOTAL");
        int redisTimeout = parseInt(envOr(env, "REDIS_TIMEOUT_MILLIS",
                Integer.toString(DEFAULT_REDIS_TIMEOUT_MILLIS)), "REDIS_TIMEOUT_MILLIS");
        String window = envOr(env, "WINDOW_DURATION", DEFAULT_WINDOW_DURATION);
        String watermark = envOr(env, "WATERMARK_DELAY", DEFAULT_WATERMARK_DELAY);
        String metricsTrigger = envOr(env, "METRICS_TRIGGER_INTERVAL", DEFAULT_METRICS_TRIGGER_INTERVAL);
        String rawTrigger = envOr(env, "RAW_TRIGGER_INTERVAL", DEFAULT_RAW_TRIGGER_INTERVAL);
        int shufflePartitions = parseInt(envOr(env, "SHUFFLE_PARTITIONS",
                Integer.toString(DEFAULT_SHUFFLE_PARTITIONS)), "SHUFFLE_PARTITIONS");
        String stateStoreProvider = envOr(env, "STATE_STORE_PROVIDER", "");
        boolean finalMetrics = parseBoolean(envOr(env, "FINAL_METRICS_ENABLED", "true"),
                "FINAL_METRICS_ENABLED");
        int baselineWindows = parseInt(envOr(env, "ANOMALY_BASELINE_WINDOWS",
                Integer.toString(DEFAULT_ANOMALY_BASELINE_WINDOWS)), "ANOMALY_BASELINE_WINDOWS");
        int minSamples = parseInt(envOr(env, "ANOMALY_MIN_SAMPLES",
                Integer.toString(DEFAULT_ANOMALY_MIN_SAMPLES)), "ANOMALY_MIN_SAMPLES");
        double warningZ = parseDouble(envOr(env, "ANOMALY_WARNING_Z",
                Double.toString(DEFAULT_ANOMALY_WARNING_Z)), "ANOMALY_WARNING_Z");
        double severeZ = parseDouble(envOr(env, "ANOMALY_SEVERE_Z",
                Double.toString(DEFAULT_ANOMALY_SEVERE_Z)), "ANOMALY_SEVERE_Z");
        double criticalZ = parseDouble(envOr(env, "ANOMALY_CRITICAL_Z",
                Double.toString(DEFAULT_ANOMALY_CRITICAL_Z)), "ANOMALY_CRITICAL_Z");
        int cooldown = parseInt(envOr(env, "ANOMALY_COOLDOWN_MINUTES",
                Integer.toString(DEFAULT_ANOMALY_COOLDOWN_MINUTES)), "ANOMALY_COOLDOWN_MINUTES");
        int maxRows = parseInt(envOr(env, "ANOMALY_MAX_ROWS_PER_BATCH",
                Integer.toString(DEFAULT_ANOMALY_MAX_ROWS_PER_BATCH)), "ANOMALY_MAX_ROWS_PER_BATCH");

        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            switch (flag) {
                case "--master" -> sparkMaster = value(args, ++i, flag);
                case "--app-name" -> appName = value(args, ++i, flag);
                case "--bootstrap-servers" -> bootstrap = value(args, ++i, flag);
                case "--topic" -> topic = value(args, ++i, flag);
                case "--starting-offsets" -> startingOffsets = value(args, ++i, flag);
                case "--max-offsets-per-trigger" -> maxOffsets = parseLong(value(args, ++i, flag), flag);
                case "--checkpoint" -> checkpoint = value(args, ++i, flag);
                case "--warehouse" -> warehouse = value(args, ++i, flag);
                case "--hive" -> hiveEnabled = parseBoolean(value(args, ++i, flag), flag);
                case "--metastore-uris" -> metastoreUris = value(args, ++i, flag);
                case "--database" -> database = value(args, ++i, flag);
                case "--raw-table" -> rawTable = value(args, ++i, flag);
                case "--metrics-table" -> metricsTable = value(args, ++i, flag);
                case "--dead-letter" -> deadLetter = value(args, ++i, flag);
                case "--redis-host" -> redisHost = value(args, ++i, flag);
                case "--redis-port" -> redisPort = parseInt(value(args, ++i, flag), flag);
                case "--redis-ttl" -> redisTtl = parseInt(value(args, ++i, flag), flag);
                case "--redis-pool-max" -> redisPool = parseInt(value(args, ++i, flag), flag);
                case "--redis-timeout" -> redisTimeout = parseInt(value(args, ++i, flag), flag);
                case "--window" -> window = value(args, ++i, flag);
                case "--watermark" -> watermark = value(args, ++i, flag);
                case "--metrics-trigger" -> metricsTrigger = value(args, ++i, flag);
                case "--raw-trigger" -> rawTrigger = value(args, ++i, flag);
                case "--shuffle-partitions" -> shufflePartitions = parseInt(value(args, ++i, flag), flag);
                case "--state-store-provider" -> stateStoreProvider = value(args, ++i, flag);
                case "--final-metrics" -> finalMetrics = parseBoolean(value(args, ++i, flag), flag);
                case "--anomaly-baseline-windows" -> baselineWindows = parseInt(value(args, ++i, flag), flag);
                case "--anomaly-min-samples" -> minSamples = parseInt(value(args, ++i, flag), flag);
                case "--anomaly-warning-z" -> warningZ = parseDouble(value(args, ++i, flag), flag);
                case "--anomaly-severe-z" -> severeZ = parseDouble(value(args, ++i, flag), flag);
                case "--anomaly-critical-z" -> criticalZ = parseDouble(value(args, ++i, flag), flag);
                case "--anomaly-cooldown-minutes" -> cooldown = parseInt(value(args, ++i, flag), flag);
                case "--anomaly-max-rows" -> maxRows = parseInt(value(args, ++i, flag), flag);
                default -> throw new IllegalArgumentException(
                        "Unknown argument: '" + flag + "'.\n" + usage());
            }
        }

        return new JobConfig(
                sparkMaster.trim(), appName, bootstrap, topic, startingOffsets, maxOffsets,
                checkpoint, warehouse, hiveEnabled, metastoreUris.trim(), database, rawTable,
                metricsTable, deadLetter, redisHost, redisPort, redisTtl, redisPool, redisTimeout,
                window, watermark, metricsTrigger, rawTrigger, shufflePartitions,
                stateStoreProvider.trim(), finalMetrics, baselineWindows, minSamples,
                warningZ, severeZ, criticalZ, cooldown, maxRows);
    }

    /**
     * Human readable usage text, listing every flag and the environment variable behind it.
     *
     * @return the usage string
     */
    public static String usage() {
        return """
                Usage: spark-submit --class com.analytics.streaming.StreamingJob \\
                         --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \\
                         streaming-job-1.0.0-SNAPSHOT.jar [options]

                Source
                  --bootstrap-servers <host:port>  Kafka bootstrap servers   (env KAFKA_BOOTSTRAP_SERVERS, default localhost:9092)
                  --topic <name>                   Source topic              (env KAFKA_TOPIC, default ecommerce.events)
                  --starting-offsets <spec>        earliest|latest|json      (env KAFKA_STARTING_OFFSETS, default latest)
                  --max-offsets-per-trigger <n>    Per-batch rate limit, 0=off (env KAFKA_MAX_OFFSETS_PER_TRIGGER, default 0)

                Runtime
                  --master <url>                   Spark master; NORMALLY UNSET so spark-submit decides (env SPARK_MASTER_URL)
                  --app-name <name>                Application name          (env APP_NAME, default rt-analytics-streaming)
                  --checkpoint <path>              Checkpoint root           (env CHECKPOINT_LOCATION, default /tmp/rt-analytics/checkpoints)
                  --shuffle-partitions <n>         spark.sql.shuffle.partitions (env SHUFFLE_PARTITIONS, default 8)
                  --state-store-provider <class>   Optional state store class (env STATE_STORE_PROVIDER, default Spark's own)

                Windowing
                  --window <duration>              Tumbling window           (env WINDOW_DURATION, default '1 minute')
                  --watermark <duration>           Allowed lateness          (env WATERMARK_DELAY, default '5 minutes')
                  --metrics-trigger <duration>     Hot metrics trigger       (env METRICS_TRIGGER_INTERVAL, default '10 seconds')
                  --raw-trigger <duration>         Raw archive trigger       (env RAW_TRIGGER_INTERVAL, default '60 seconds')

                Sinks
                  --redis-host <host>              Redis host                (env REDIS_HOST, default localhost)
                  --redis-port <port>              Redis port                (env REDIS_PORT, default 6379)
                  --redis-ttl <seconds>            TTL on metrics keys       (env REDIS_TTL_SECONDS, default 3600)
                  --redis-pool-max <n>             Pool size per executor    (env REDIS_POOL_MAX_TOTAL, default 8)
                  --redis-timeout <millis>         Redis socket timeout      (env REDIS_TIMEOUT_MILLIS, default 2000)
                  --hive <true|false>              Enable Hive support       (env HIVE_ENABLED, default true)
                  --metastore-uris <thrift://...>  Metastore URI             (env HIVE_METASTORE_URIS, default unset)
                  --warehouse <path>               spark.sql.warehouse.dir   (env WAREHOUSE_LOCATION, default /tmp/rt-analytics/warehouse)
                  --database <name>                Output database           (env ANALYTICS_DATABASE, default analytics)
                  --raw-table <name>               Raw event table           (env RAW_EVENTS_TABLE, default raw_events)
                  --metrics-table <name>           Windowed metrics table    (env METRICS_TABLE, default windowed_metrics)
                  --dead-letter <path>             Unparseable records       (env DEAD_LETTER_LOCATION, default /tmp/rt-analytics/dead-letter)
                  --final-metrics <true|false>     Archive finalised windows (env FINAL_METRICS_ENABLED, default true)

                Anomaly detection
                  --anomaly-baseline-windows <n>   Baseline length in windows (env ANOMALY_BASELINE_WINDOWS, default 30)
                  --anomaly-min-samples <n>        Warm-up before alerting    (env ANOMALY_MIN_SAMPLES, default 8)
                  --anomaly-warning-z <z>          WARNING threshold          (env ANOMALY_WARNING_Z, default 3.0)
                  --anomaly-severe-z <z>           SEVERE threshold           (env ANOMALY_SEVERE_Z, default 4.5)
                  --anomaly-critical-z <z>         CRITICAL threshold         (env ANOMALY_CRITICAL_Z, default 6.0)
                  --anomaly-cooldown-minutes <n>   Per-key alert cooldown     (env ANOMALY_COOLDOWN_MINUTES, default 10)
                  --anomaly-max-rows <n>           Driver-side row bound      (env ANOMALY_MAX_ROWS_PER_BATCH, default 5000)

                  --help                           Print this text and exit
                """;
    }

    private static String trimTrailingSlash(String path) {
        String p = path.trim();
        while (p.length() > 1 && p.endsWith("/")) {
            p = p.substring(0, p.length() - 1);
        }
        return p;
    }

    private static void requireText(String value, String what) {
        Objects.requireNonNull(value, what + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(what + " must not be blank");
        }
    }

    private static void requirePositive(int value, String what) {
        if (value <= 0) {
            throw new IllegalArgumentException(what + " must be positive, got " + value);
        }
    }

    private static void requireDuration(String value, String what) {
        requireText(value, what);
        if (!DURATION_PATTERN.matcher(value.trim()).matches()) {
            throw new IllegalArgumentException(what + " must look like '30 seconds' or '1 minute', got '"
                    + value + "'");
        }
    }

    private static String envOr(Map<String, String> env, String key, String fallback) {
        String v = env.get(key);
        return (v == null || v.isBlank()) ? fallback : v.trim();
    }

    private static String value(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Flag " + flag + " requires a value");
        }
        return args[index];
    }

    private static int parseInt(String raw, String what) {
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Value for " + what + " is not an integer: '" + raw + "'", e);
        }
    }

    private static long parseLong(String raw, String what) {
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Value for " + what + " is not a long: '" + raw + "'", e);
        }
    }

    private static double parseDouble(String raw, String what) {
        try {
            return Double.parseDouble(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Value for " + what + " is not a number: '" + raw + "'", e);
        }
    }

    /**
     * Strict boolean parsing.
     *
     * <p>{@link Boolean#parseBoolean(String)} maps every unrecognised string to {@code false},
     * so a typo such as {@code HIVE_ENABLED=ture} silently disables Hive. This rejects it instead.
     */
    private static boolean parseBoolean(String raw, String what) {
        String v = raw.trim().toLowerCase(Locale.ROOT);
        return switch (v) {
            case "true", "yes", "1", "on" -> true;
            case "false", "no", "0", "off" -> false;
            default -> throw new IllegalArgumentException(
                    "Value for " + what + " is not a boolean: '" + raw + "'");
        };
    }
}
