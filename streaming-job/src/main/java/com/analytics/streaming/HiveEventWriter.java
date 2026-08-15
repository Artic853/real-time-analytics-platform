package com.analytics.streaming;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

import java.io.Serializable;
import java.util.Objects;

/**
 * Appends events and finalised metrics to Hive/Parquet for the batch query path.
 *
 * <h2>Partitioning: date and region, not region and category</h2>
 * Partition columns are chosen by arithmetic, not by taste. A partition directory's contents are
 * written by however many tasks hold data for it, so with {@code S} shuffle partitions a single
 * micro-batch can create up to {@code S} files in <i>every</i> partition it touches. Files per day
 * is therefore roughly:
 *
 * <pre>
 *   batches per day  x  distinct partition values touched per batch  x  tasks holding each value
 * </pre>
 *
 * With a 60 second trigger that is 1,440 batches a day. Partitioning by
 * {@code (event_date, region)} gives five region directories under one date directory, so a day
 * costs on the order of 1,440 x 5 files before compaction: large, but a single daily compaction
 * job fixes it. Adding {@code category} multiplies that by six for no gain in pruning, because
 * essentially every dashboard query filters on a time range first and the region second. Worse,
 * each of those files gets smaller, and Parquet's row-group statistics, dictionary encoding and
 * predicate pushdown all stop working once files fall well below the block size. The result is
 * the classic small-file problem: a metastore full of partitions, a namenode or object store full
 * of tiny objects, and full scans that spend all their time opening files.
 *
 * <p>The source this project is modelled on partitioned by {@code (region, category)}. That is
 * defensible in the abstract, and it is wrong here for two specific reasons: it has <b>no time
 * component</b>, so a query for "yesterday" has to read every partition ever written and Parquet
 * cannot prune a thing; and it is unbounded in the wrong dimension, because categories are added
 * over a product's life while dates are added at a fixed rate of one per day. Date first, then
 * one low-cardinality dimension, is the layout that stays correct as the table grows.
 *
 * <p>Category remains a normal column. Filtering on a non-partition column still works, it just
 * costs a scan of the pruned partitions, and Parquet's column statistics make that scan cheap.
 *
 * @see CommitMarkers for the idempotence mechanism and its limits
 */
public final class HiveEventWriter implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Partition columns of the raw event table. */
    public static final String[] RAW_PARTITION_COLUMNS = {EventSchema.EVENT_DATE, EventSchema.REGION};

    /** Event-time date of a window, the coarse partition key of the metrics table. */
    public static final String METRICS_DATE = "metrics_date";

    /** Partition columns of the windowed metrics table. */
    public static final String[] METRICS_PARTITION_COLUMNS = {METRICS_DATE, MetricsCalculator.DIMENSION};

    private final JobConfig config;

    /**
     * Creates a writer.
     *
     * @param config the resolved job configuration
     */
    public HiveEventWriter(JobConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
    }

    /**
     * Creates the output database if Hive support is on.
     *
     * @param spark the session
     */
    public void ensureDatabase(SparkSession spark) {
        if (config.hiveEnabled()) {
            spark.sql("CREATE DATABASE IF NOT EXISTS " + config.database());
        }
    }

    /**
     * Appends one micro-batch of raw events, skipping the batch if it was already written.
     *
     * @param spark   the session
     * @param events  flattened valid events for this batch
     * @param batchId the micro-batch id
     * @return true if rows were written, false if the batch was skipped as already committed
     */
    public boolean writeRawEvents(SparkSession spark, Dataset<Row> events, long batchId) {
        Objects.requireNonNull(spark, "spark must not be null");
        Objects.requireNonNull(events, "events must not be null");

        String markerDir = config.commitMarkerDirFor(StreamingJob.RAW_QUERY_NAME);
        if (CommitMarkers.alreadyCommitted(spark, markerDir, batchId)) {
            return false;
        }
        write(events, RAW_PARTITION_COLUMNS, config.qualifiedRawEventsTable(), config.rawEventsPath());
        CommitMarkers.markCommitted(spark, markerDir, batchId);
        return true;
    }

    /**
     * Appends one micro-batch of finalised windowed metrics.
     *
     * <p>Fed from the append-mode query, so each window appears exactly once: appending from the
     * update-mode query that feeds Redis would write a row per partial update and leave the table
     * with several contradictory rows per window.
     *
     * @param spark   the session
     * @param metrics aggregate rows for this batch
     * @param batchId the micro-batch id
     * @return true if rows were written, false if the batch was skipped as already committed
     */
    public boolean writeMetrics(SparkSession spark, Dataset<Row> metrics, long batchId) {
        Objects.requireNonNull(spark, "spark must not be null");
        Objects.requireNonNull(metrics, "metrics must not be null");

        String markerDir = config.commitMarkerDirFor(StreamingJob.FINAL_METRICS_QUERY_NAME);
        if (CommitMarkers.alreadyCommitted(spark, markerDir, batchId)) {
            return false;
        }
        Dataset<Row> withDate = metrics.withColumn(METRICS_DATE,
                functions.to_date(functions.col(MetricsCalculator.WINDOW_START)));
        write(withDate, METRICS_PARTITION_COLUMNS, config.qualifiedMetricsTable(), config.metricsPath());
        CommitMarkers.markCommitted(spark, markerDir, batchId);
        return true;
    }

    private void write(Dataset<Row> data, String[] partitionColumns, String table, String path) {
        DataFrameWriter<Row> writer = data.write()
                .format("parquet")
                .mode(SaveMode.Append)
                // Snappy: fast enough that it does not become the bottleneck of a micro-batch,
                // and splittable, which gzip is not. A non-splittable codec forces one task per
                // file on the read side no matter how large the file is.
                .option("compression", "snappy")
                .partitionBy(partitionColumns);

        if (config.hiveEnabled()) {
            writer.saveAsTable(table);
        } else {
            // Path-based output, for a local run or a test with no metastore. Same files, same
            // partition layout, just no catalog entry.
            writer.save(path);
        }
    }
}
