package com.analytics.streaming;

/**
 * Entry point for the Spark Structured Streaming job.
 *
 * <p><b>Skeleton. Implementation is owned by the streaming agent.</b> This class exists so the
 * module compiles, so the shaded jar has a valid {@code Main-Class}, and so the intended shape of
 * the job is written down before anyone starts.
 *
 * <p>Intended pipeline:
 * <ol>
 *   <li>Read the {@code ecommerce.events} topic with the {@code kafka} source. Structured
 *       Streaming only; there are no DStreams in this project.</li>
 *   <li>Parse the JSON value against the schema in {@code docs/EVENT_SCHEMA.md}. Bind
 *       {@code amount} to {@code DecimalType(12, 2)} and never to a double, and use
 *       {@code timestamp} as the event time column.</li>
 *   <li>Apply a watermark, then aggregate into tumbling event-time windows grouped by category
 *       and by region, producing rows shaped like {@link com.analytics.common.Metrics}.</li>
 *   <li>Write hot windowed metrics to Redis with {@code foreachBatch}, keyed by
 *       {@link com.analytics.common.Metrics#redisKey()} so the API can read them back without
 *       either side inventing its own key format.</li>
 *   <li>Append the raw and aggregated data to Hive/Parquet for the batch query path.</li>
 *   <li>Flag anomalous windows so the burst injected by {@code --burst} in the producer is
 *       actually detected.</li>
 * </ol>
 *
 * <p>Submit with:
 * <pre>{@code
 * spark-submit \
 *   --class com.analytics.streaming.StreamingJob \
 *   --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
 *   streaming-job/target/streaming-job-1.0.0-SNAPSHOT.jar
 * }</pre>
 *
 * @see com.analytics.common.OrderEvent the input contract
 * @see com.analytics.common.Metrics the output contract
 */
public final class StreamingJob {

    private StreamingJob() {
    }

    /**
     * Job entry point.
     *
     * @param args command line arguments, forwarded by spark-submit
     */
    public static void main(String[] args) {
        throw new UnsupportedOperationException(
                "StreamingJob is a scaffold and has not been implemented yet. "
                        + "See the class javadoc for the intended pipeline.");
    }
}
