package com.analytics.streaming;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.util.LongAccumulator;

import java.io.Serializable;
import java.util.Objects;

/**
 * Writes records that could not be parsed or did not satisfy the contract.
 *
 * <h2>Why JSON and not Parquet</h2>
 * The rest of the pipeline writes Parquet, and this one sink writes JSON on purpose. A
 * dead-letter record is read by a human, at most a handful at a time, usually with
 * {@code cat} while working out which producer is broken. Text wins for that; columnar storage
 * wins for nothing at that volume. Parquet would also impose a schema on data whose defining
 * property is that it did not match one.
 *
 * <p>Records are partitioned by ingestion date, which is the only timestamp a rejected record is
 * guaranteed to have: its event time may be missing, unparseable, or the very reason it was
 * rejected. Partitioning by a field that is null for the worst records would put the most
 * interesting failures in a {@code __HIVE_DEFAULT_PARTITION__} directory.
 *
 * <h2>Counting matters as much as storing</h2>
 * A dead-letter path nobody looks at is a silent data-loss mechanism with extra steps. The count
 * goes through a Spark accumulator so it reaches the driver, gets logged every batch and can be
 * alerted on. The number to watch is the <i>rate</i>: a steady trickle is a producer bug, a step
 * change is a deployment that broke the contract, and zero forever probably means the validation
 * is not actually running.
 */
public final class DeadLetterWriter implements Serializable {

    private static final long serialVersionUID = 1L;

    private final JobConfig config;

    /**
     * Creates a writer.
     *
     * @param config the resolved job configuration
     */
    public DeadLetterWriter(JobConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
    }

    /**
     * Writes the rejected records of one micro-batch, if there are any.
     *
     * @param spark    the session
     * @param rejected rows shaped by {@link EventParser#invalidRecords(Dataset)}
     * @param batchId  the micro-batch id
     * @param counter  accumulator to add the rejected count to, or null
     * @return how many records were written
     */
    public long write(SparkSession spark, Dataset<Row> rejected, long batchId, LongAccumulator counter) {
        Objects.requireNonNull(spark, "spark must not be null");
        Objects.requireNonNull(rejected, "rejected must not be null");

        // Counting forces one pass over the batch, which is why the caller caches it: without the
        // cache, count() and write() would each re-read Kafka and re-parse everything.
        long count = rejected.count();
        if (count == 0) {
            return 0L;
        }

        String markerDir = config.commitMarkerDirFor(StreamingJob.RAW_QUERY_NAME) + "/dead-letter";
        if (!CommitMarkers.alreadyCommitted(spark, markerDir, batchId)) {
            rejected.write()
                    .format("json")
                    .mode(SaveMode.Append)
                    .partitionBy("ingest_date")
                    .save(config.deadLetterLocation());
            CommitMarkers.markCommitted(spark, markerDir, batchId);
        }

        if (counter != null) {
            counter.add(count);
        }
        return count;
    }
}
