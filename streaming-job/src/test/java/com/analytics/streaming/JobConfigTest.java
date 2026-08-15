package com.analytics.streaming;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobConfigTest {

    private static JobConfig parse(String... args) {
        return JobConfig.parse(args, Map.of());
    }

    @Test
    @DisplayName("defaults match the documented ones")
    void defaults() {
        JobConfig config = parse();

        assertEquals(JobConfig.DEFAULT_BOOTSTRAP_SERVERS, config.kafkaBootstrapServers());
        assertEquals(JobConfig.DEFAULT_TOPIC, config.kafkaTopic());
        assertEquals(JobConfig.DEFAULT_WINDOW_DURATION, config.windowDuration());
        assertEquals(JobConfig.DEFAULT_WATERMARK_DELAY, config.watermarkDelay());
        assertEquals(JobConfig.DEFAULT_REDIS_TTL_SECONDS, config.redisTtlSeconds());
        assertEquals(JobConfig.DEFAULT_SHUFFLE_PARTITIONS, config.shufflePartitions());
        assertEquals(0L, config.maxOffsetsPerTrigger());
        assertTrue(config.finalMetricsEnabled());
    }

    @Test
    @DisplayName("the Spark master is empty by default so spark-submit decides")
    void masterIsNotHardcoded() {
        // The single most important default here. A master baked into the source overrides what
        // the operator passed to spark-submit and makes the artifact undeployable elsewhere.
        assertTrue(parse().sparkMaster().isEmpty());
        assertEquals("local[2]", parse("--master", "local[2]").sparkMaster());
    }

    @Test
    @DisplayName("environment variables override defaults")
    void environmentOverridesDefaults() {
        JobConfig config = JobConfig.parse(new String[0], Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092",
                "KAFKA_TOPIC", "other.topic",
                "REDIS_HOST", "redis",
                "REDIS_PORT", "6380",
                "WINDOW_DURATION", "30 seconds",
                "HIVE_ENABLED", "false"));

        assertEquals("kafka:29092", config.kafkaBootstrapServers());
        assertEquals("other.topic", config.kafkaTopic());
        assertEquals("redis", config.redisHost());
        assertEquals(6380, config.redisPort());
        assertEquals("30 seconds", config.windowDuration());
        assertFalse(config.hiveEnabled());
    }

    @Test
    @DisplayName("a command line flag beats the environment it was launched in")
    void flagsOverrideEnvironment() {
        JobConfig config = JobConfig.parse(
                new String[]{"--topic", "from.flag", "--redis-port", "7000"},
                Map.of("KAFKA_TOPIC", "from.env", "REDIS_PORT", "6379"));

        assertEquals("from.flag", config.kafkaTopic());
        assertEquals(7000, config.redisPort());
    }

    @Test
    @DisplayName("blank environment values fall back to the default rather than blanking the config")
    void blankEnvironmentValuesAreIgnored() {
        JobConfig config = JobConfig.parse(new String[0], Map.of("KAFKA_TOPIC", "   "));
        assertEquals(JobConfig.DEFAULT_TOPIC, config.kafkaTopic());
    }

    @Test
    @DisplayName("each query gets its own checkpoint directory")
    void checkpointPaths() {
        JobConfig config = parse("--checkpoint", "/data/checkpoints/");

        // Two queries sharing a checkpoint is corruption, not untidiness: the offset and commit
        // logs are per-query.
        assertEquals("/data/checkpoints/hot-metrics", config.checkpointFor("hot-metrics"));
        assertEquals("/data/checkpoints/raw-events", config.checkpointFor("raw-events"));
        assertEquals("/data/checkpoints/raw-events/sink-commits", config.commitMarkerDirFor("raw-events"));
    }

    @Test
    @DisplayName("table names and fallback paths are derived consistently")
    void tableNamesAndPaths() {
        JobConfig config = parse("--database", "analytics", "--warehouse", "/wh");

        assertEquals("analytics.raw_events", config.qualifiedRawEventsTable());
        assertEquals("analytics.windowed_metrics", config.qualifiedMetricsTable());
        assertEquals("/wh/analytics.db/raw_events", config.rawEventsPath());
        assertEquals("/wh/analytics.db/windowed_metrics", config.metricsPath());
    }

    @Test
    @DisplayName("an unparseable duration is rejected at startup, not at query planning time")
    void durationValidation() {
        assertThrows(IllegalArgumentException.class, () -> parse("--window", "1m"));
        assertThrows(IllegalArgumentException.class, () -> parse("--window", "soon"));
        assertThrows(IllegalArgumentException.class, () -> parse("--watermark", ""));

        assertEquals("90 seconds", parse("--watermark", "90 seconds").watermarkDelay());
        assertEquals("2 hours", parse("--window", "2 hours").windowDuration());
    }

    @Test
    @DisplayName("a mistyped boolean is an error, not a silent false")
    void strictBooleanParsing() {
        // Boolean.parseBoolean maps everything it does not recognise to false, so HIVE_ENABLED=ture
        // would quietly disable the warehouse sink and nothing would say why.
        assertThrows(IllegalArgumentException.class, () -> parse("--hive", "ture"));
        assertTrue(parse("--hive", "yes").hiveEnabled());
        assertFalse(parse("--hive", "off").hiveEnabled());
    }

    @Test
    @DisplayName("out of range and nonsensical values are rejected")
    void valueValidation() {
        assertThrows(IllegalArgumentException.class, () -> parse("--redis-port", "0"));
        assertThrows(IllegalArgumentException.class, () -> parse("--redis-port", "70000"));
        assertThrows(IllegalArgumentException.class, () -> parse("--redis-ttl", "0"));
        assertThrows(IllegalArgumentException.class, () -> parse("--shuffle-partitions", "-1"));
        assertThrows(IllegalArgumentException.class, () -> parse("--max-offsets-per-trigger", "-5"));
        assertThrows(IllegalArgumentException.class, () -> parse("--redis-port", "not-a-number"));
    }

    @Test
    @DisplayName("anomaly thresholds must be strictly increasing and the warm-up must fit the baseline")
    void anomalyValidation() {
        assertThrows(IllegalArgumentException.class,
                () -> parse("--anomaly-warning-z", "5", "--anomaly-severe-z", "4"));
        assertThrows(IllegalArgumentException.class,
                () -> parse("--anomaly-baseline-windows", "5", "--anomaly-min-samples", "10"));
        assertThrows(IllegalArgumentException.class, () -> parse("--anomaly-cooldown-minutes", "-1"));
    }

    @Test
    @DisplayName("an unknown flag fails loudly with the usage text")
    void unknownFlag() {
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> parse("--not-a-flag", "x"));
        assertTrue(e.getMessage().contains("--not-a-flag"));
        assertTrue(e.getMessage().contains("Usage"));
    }

    @Test
    @DisplayName("a flag without its value fails rather than swallowing the next flag")
    void missingValue() {
        assertThrows(IllegalArgumentException.class, () -> parse("--topic"));
    }

    @Test
    @DisplayName("the usage text documents every environment variable")
    void usageMentionsEveryEnvironmentVariable() {
        String usage = JobConfig.usage();
        for (String key : new String[]{
                "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC", "KAFKA_STARTING_OFFSETS",
                "KAFKA_MAX_OFFSETS_PER_TRIGGER", "SPARK_MASTER_URL", "APP_NAME", "CHECKPOINT_LOCATION",
                "SHUFFLE_PARTITIONS", "STATE_STORE_PROVIDER", "WINDOW_DURATION", "WATERMARK_DELAY",
                "METRICS_TRIGGER_INTERVAL", "RAW_TRIGGER_INTERVAL", "REDIS_HOST", "REDIS_PORT",
                "REDIS_TTL_SECONDS", "REDIS_POOL_MAX_TOTAL", "REDIS_TIMEOUT_MILLIS", "HIVE_ENABLED",
                "HIVE_METASTORE_URIS", "WAREHOUSE_LOCATION", "ANALYTICS_DATABASE", "RAW_EVENTS_TABLE",
                "METRICS_TABLE", "DEAD_LETTER_LOCATION", "FINAL_METRICS_ENABLED",
                "ANOMALY_BASELINE_WINDOWS", "ANOMALY_MIN_SAMPLES", "ANOMALY_WARNING_Z",
                "ANOMALY_SEVERE_Z", "ANOMALY_CRITICAL_Z", "ANOMALY_COOLDOWN_MINUTES",
                "ANOMALY_MAX_ROWS_PER_BATCH"}) {
            assertTrue(usage.contains(key), "usage text should document " + key);
        }
    }
}
