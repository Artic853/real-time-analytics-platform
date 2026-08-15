package com.analytics.streaming;

import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Entry point for the Spark Structured Streaming job: Kafka to Redis (hot) and Hive/Parquet
 * (batch), with anomaly detection on the way through.
 *
 * <p><b>This is a plain Spark application, not a Spring bean.</b> It is submitted with
 * {@code spark-submit} and runs as its own deployable, in its own JVM, on the cluster's driver.
 * There is no application context, no dependency injection container and no embedded web server:
 * those belong to {@code analytics-api}, which is a separate process with a separate lifecycle.
 * Wiring a Spark job into a Spring container gets the worst of both, because the container's
 * lifecycle and the driver's do not agree about who owns shutdown.
 *
 * <p><b>The master is never hardcoded.</b> {@link SparkSession.Builder#master(String)} is only
 * called when {@link JobConfig#sparkMaster()} is explicitly set, which it is not by default. The
 * submitting environment decides: {@code spark-submit --master k8s://...} in production,
 * {@code --master local[*]} on a laptop. A master baked into the source silently overrides what
 * the operator asked for and makes the artifact undeployable anywhere else.
 *
 * <h2>Submitting</h2>
 * <pre>{@code
 * spark-submit \
 *   --class com.analytics.streaming.StreamingJob \
 *   --master spark://spark-master:7077 \
 *   --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
 *   --conf spark.sql.shuffle.partitions=8 \
 *   streaming-job/target/streaming-job-1.0.0-SNAPSHOT.jar \
 *   --bootstrap-servers kafka:29092 --redis-host redis --checkpoint hdfs:///checkpoints/rt
 * }</pre>
 *
 * <h2>Three queries, and why not one</h2>
 * <ol>
 *   <li>{@link #RAW_QUERY_NAME}: parse, archive valid events to Hive/Parquet, dead-letter the
 *       rest. No aggregation, so it can run on a slow trigger and write large files.</li>
 *   <li>{@link #METRICS_QUERY_NAME}: windowed aggregation in {@code Update} mode, feeding Redis
 *       and the anomaly detector. Update mode publishes a window while it is still filling, which
 *       is what makes the dashboard live; the alternative, {@code Append}, would hold every
 *       window back until the watermark passed it, so a "real-time" dashboard would run five
 *       minutes behind by construction.</li>
 *   <li>{@link #FINAL_METRICS_QUERY_NAME}: the same aggregation in {@code Append} mode, archiving
 *       each window to Hive exactly once, after the watermark declares it closed. The
 *       update-mode query cannot do this job: it emits a window many times, so appending its
 *       output would leave the table with several contradictory rows per window.</li>
 * </ol>
 *
 * <p>Each query is an independent Structured Streaming query with its own checkpoint and its own
 * Kafka consumers, so the topic is read three times. That is the honest cost of this design, and
 * it buys failure isolation (a metastore outage stops the archive, not the dashboard) and correct
 * semantics on each path. The alternative, a single query whose {@code foreachBatch} does
 * everything, cannot work: a windowed aggregation with a watermark is streaming state, and the
 * batch {@code Dataset} inside {@code foreachBatch} has none. Collapsing queries 2 and 3 into one
 * would need a sink with atomic upserts, i.e. Delta or Iceberg rather than plain Parquet.
 *
 * @see JobConfig for every knob and its environment variable
 * @see com.analytics.common.OrderEvent the input contract
 * @see com.analytics.common.Metrics the output contract
 */
public final class StreamingJob {

    private static final Logger log = LoggerFactory.getLogger(StreamingJob.class);

    /** Name and checkpoint subdirectory of the raw archive query. */
    public static final String RAW_QUERY_NAME = "raw-events";

    /** Name and checkpoint subdirectory of the hot metrics query. */
    public static final String METRICS_QUERY_NAME = "hot-metrics";

    /** Name and checkpoint subdirectory of the finalised metrics query. */
    public static final String FINAL_METRICS_QUERY_NAME = "final-metrics";

    private StreamingJob() {
    }

    /**
     * Job entry point.
     *
     * @param args command line arguments, forwarded by spark-submit; see {@link JobConfig#usage()}
     */
    public static void main(String[] args) {
        for (String arg : args) {
            if ("--help".equals(arg) || "-h".equals(arg)) {
                System.out.println(JobConfig.usage());
                return;
            }
        }

        JobConfig config;
        try {
            config = JobConfig.parse(args, System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println("Configuration error: " + e.getMessage());
            System.err.println();
            System.err.println(JobConfig.usage());
            System.exit(2);
            return;
        }

        SparkSession spark = buildSession(config);
        try {
            run(spark, config);
        } catch (Exception e) {
            log.error("Streaming job failed", e);
            System.exit(1);
        } finally {
            spark.stop();
        }
    }

    /**
     * Builds the Spark session.
     *
     * <p>The settings that are not defaults, and why:
     * <ul>
     *   <li><b>{@code spark.sql.session.timeZone = UTC}.</b> Windows are event-time windows, and
     *       their boundaries are computed in the session time zone. On a driver running in
     *       {@code Asia/Kolkata} a "1 minute" window is still one minute, but a "1 day" window
     *       starts at 18:30 UTC, and the aggregates silently stop lining up with everyone else's.
     *       The contract is UTC end to end, so the session is too.</li>
     *   <li><b>{@code spark.sql.shuffle.partitions}.</b> Spark's default of 200 sizes a batch job,
     *       not a micro-batch arriving every ten seconds. It costs 200 tasks per batch and, on the
     *       file sinks, up to 200 files per partition directory per batch.</li>
     *   <li><b>Hive support</b>, only when configured. It is what makes the archive queryable by
     *       {@code analytics-api} through HiveServer2 rather than being a directory of Parquet
     *       files nobody has a catalog for.</li>
     * </ul>
     *
     * @param config the resolved configuration
     * @return the session
     */
    static SparkSession buildSession(JobConfig config) {
        SparkSession.Builder builder = SparkSession.builder()
                .appName(config.appName())
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.shuffle.partitions", Integer.toString(config.shufflePartitions()))
                .config("spark.sql.warehouse.dir", config.warehouseLocation())
                // Exposes per-query metrics through Spark's own metrics system, so a Prometheus
                // or JMX scrape sees the same numbers the listener logs.
                .config("spark.sql.streaming.metricsEnabled", "true");

        // Only when explicitly asked. Unset means "whatever spark-submit was told", which is the
        // correct default for a deployable artifact.
        if (!config.sparkMaster().isEmpty()) {
            builder = builder.master(config.sparkMaster());
        }
        if (!config.stateStoreProvider().isEmpty()) {
            // RocksDB keeps window state off the JVM heap. Worth switching to when the number of
            // open windows times dimension values gets large; pointless overhead when it does not.
            builder = builder.config("spark.sql.streaming.stateStore.providerClass",
                    config.stateStoreProvider());
        }
        if (config.hiveEnabled()) {
            if (!config.hiveMetastoreUris().isEmpty()) {
                builder = builder.config("hive.metastore.uris", config.hiveMetastoreUris());
            }
            builder = builder.enableHiveSupport();
        }
        return builder.getOrCreate();
    }

    /**
     * Wires and starts the queries, then blocks until one of them terminates.
     *
     * @param spark  the session
     * @param config the resolved configuration
     * @throws Exception if a query fails to start or terminates with an error
     */
    static void run(SparkSession spark, JobConfig config) throws Exception {
        log.info("Starting {}: topic={} bootstrap={} window={} watermark={} redis={}:{} hive={} checkpoint={}",
                config.appName(), config.kafkaTopic(), config.kafkaBootstrapServers(),
                config.windowDuration(), config.watermarkDelay(), config.redisHost(), config.redisPort(),
                config.hiveEnabled(), config.checkpointLocation());

        EventSchema.registerUdfs(spark);

        LongAccumulator rejectedCount = spark.sparkContext().longAccumulator("deadLetterRecords");
        LongAccumulator alertCount = spark.sparkContext().longAccumulator("anomalyAlerts");
        LongAccumulator redisWrites = spark.sparkContext().longAccumulator("redisKeysWritten");

        EventParser parser = new EventParser(config);
        MetricsCalculator calculator = new MetricsCalculator(config);
        RedisMetricsWriter redis = new RedisMetricsWriter(config);
        HiveEventWriter hive = new HiveEventWriter(config);
        DeadLetterWriter deadLetter = new DeadLetterWriter(config);
        AlertDetector detector = AlertDetector.fromConfig(config);
        MetricsBatchProcessor metricsProcessor =
                new MetricsBatchProcessor(config, detector, redis, alertCount, redisWrites);

        hive.ensureDatabase(spark);
        spark.streams().addListener(new StreamingMetricsListener(redis));

        Dataset<Row> decoded = parser.decode(parser.readStream(spark));
        Dataset<Row> validEvents = EventParser.validEvents(decoded);
        Dataset<Row> aggregates = calculator.aggregate(calculator.withWatermark(validEvents));

        List<StreamingQuery> queries = new ArrayList<>();

        queries.add(decoded.writeStream()
                .queryName(RAW_QUERY_NAME)
                .outputMode(OutputMode.Append())
                .option("checkpointLocation", config.checkpointFor(RAW_QUERY_NAME))
                .trigger(Trigger.ProcessingTime(config.rawTriggerInterval()))
                .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, batchId) ->
                        archiveBatch(spark, config, hive, deadLetter, rejectedCount, batch, batchId))
                .start());

        queries.add(aggregates.writeStream()
                .queryName(METRICS_QUERY_NAME)
                .outputMode(OutputMode.Update())
                .option("checkpointLocation", config.checkpointFor(METRICS_QUERY_NAME))
                .trigger(Trigger.ProcessingTime(config.metricsTriggerInterval()))
                .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, batchId) ->
                        metricsProcessor.process(batch, batchId))
                .start());

        if (config.finalMetricsEnabled()) {
            queries.add(aggregates.writeStream()
                    .queryName(FINAL_METRICS_QUERY_NAME)
                    .outputMode(OutputMode.Append())
                    .option("checkpointLocation", config.checkpointFor(FINAL_METRICS_QUERY_NAME))
                    .trigger(Trigger.ProcessingTime(config.metricsTriggerInterval()))
                    .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, batchId) -> {
                        if (hive.writeMetrics(spark, batch, batchId)) {
                            log.debug("Archived finalised metrics batch {}", batchId);
                        }
                    })
                    .start());
        }

        registerShutdownHook(queries);

        for (StreamingQuery query : queries) {
            log.info("Query started: name={} id={}", query.name(), query.id());
        }

        // Blocks until any query stops. A query that dies takes the job down rather than leaving
        // a half-running application whose dashboard keeps showing stale numbers as if they were
        // current; the orchestrator restarts the job, and the checkpoints resume it.
        spark.streams().awaitAnyTermination();
    }

    /**
     * Archives one micro-batch: valid events to Hive/Parquet, rejects to the dead-letter path.
     *
     * <p>The batch is cached first because it is traversed three times, and each traversal of an
     * uncached streaming micro-batch re-executes the whole plan underneath it, Kafka read
     * included.
     */
    private static void archiveBatch(SparkSession spark,
                                     JobConfig config,
                                     HiveEventWriter hive,
                                     DeadLetterWriter deadLetter,
                                     LongAccumulator rejectedCount,
                                     Dataset<Row> batch,
                                     long batchId) {
        batch.persist();
        try {
            boolean written = hive.writeRawEvents(spark, EventParser.validEvents(batch), batchId);
            if (!written) {
                log.info("Batch {} was already committed to {}; skipping replay",
                        batchId, config.qualifiedRawEventsTable());
            }
            long rejected = deadLetter.write(spark, EventParser.invalidRecords(batch), batchId, rejectedCount);
            if (rejected > 0) {
                // Worth a warning every time. A dead-letter path that fills up quietly is a
                // data-loss mechanism with extra steps.
                log.warn("Batch {}: {} record(s) failed validation and were written to {}",
                        batchId, rejected, config.deadLetterLocation());
            }
        } finally {
            batch.unpersist();
        }
    }

    /**
     * Stops the queries on SIGTERM so the in-flight micro-batch finishes and commits its offsets.
     *
     * <p>Without this, a rolling restart kills the driver mid-batch. Nothing is lost, because the
     * checkpoint replays the batch, but every at-least-once side effect in that batch happens
     * twice, and the recovery is slower than simply letting the batch finish.
     */
    private static void registerShutdownHook(List<StreamingQuery> queries) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown requested, stopping {} streaming query/queries", queries.size());
            for (StreamingQuery query : queries) {
                try {
                    if (query.isActive()) {
                        query.stop();
                    }
                } catch (Exception e) {
                    log.warn("Failed to stop query {}", query.name(), e);
                }
            }
        }, "streaming-job-shutdown"));
    }
}
