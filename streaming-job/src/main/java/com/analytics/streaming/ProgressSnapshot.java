package com.analytics.streaming;

import java.io.Serializable;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * One micro-batch's throughput and lag, extracted from a Spark
 * {@code StreamingQueryProgress} and reduced to plain Java.
 *
 * <p>Split out of {@link StreamingMetricsListener} so the two things that are easy to get wrong,
 * the lag arithmetic and the JSON encoding, are testable without a Spark session. The listener
 * itself becomes a thin adapter: read Spark's numbers, build one of these, log it, cache it.
 *
 * <h2>The two lags, and why both are reported</h2>
 * <ul>
 *   <li><b>End-to-end lag</b> ({@link #endToEndLagMillis()}) is
 *       {@code batchTimestamp - maxEventTime}: how far behind the newest event the pipeline is,
 *       measured in the only clock a dashboard cares about. This is the number to alert on. It
 *       includes time the event spent sitting in Kafka, so it is the real answer to "how stale is
 *       the dashboard".</li>
 *   <li><b>Watermark lag</b> ({@link #watermarkLagMillis()}) is
 *       {@code batchTimestamp - watermark}. It is always larger, by the configured allowed
 *       lateness, because the watermark deliberately trails the newest event time. Reporting it
 *       separately stops somebody concluding that the pipeline is five minutes behind when in
 *       fact five minutes is the watermark they configured.</li>
 * </ul>
 *
 * <p>Both are {@link OptionalLong}: a query with no event-time column (the raw archive query, for
 * example) reports no event time at all, and inventing a zero there would put a fake data point on
 * the lag chart.
 *
 * @param queryName          the streaming query's name
 * @param batchId            monotonically increasing micro-batch id
 * @param numInputRows       rows read in this batch
 * @param inputRowsPerSecond arrival rate at the source
 * @param processedRowsPerSecond rate the engine actually processed at
 * @param triggerExecutionMillis wall-clock duration of the batch
 * @param batchTimestamp     when the batch was triggered, processing time
 * @param maxEventTime       largest event time seen in the batch, or null if the query has none
 * @param watermark          the watermark after this batch, or null if the query has none
 */
public record ProgressSnapshot(
        String queryName,
        long batchId,
        long numInputRows,
        double inputRowsPerSecond,
        double processedRowsPerSecond,
        long triggerExecutionMillis,
        Instant batchTimestamp,
        Instant maxEventTime,
        Instant watermark) implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Validates the snapshot. */
    public ProgressSnapshot {
        Objects.requireNonNull(queryName, "queryName must not be null");
        Objects.requireNonNull(batchTimestamp, "batchTimestamp must not be null");
        if (numInputRows < 0) {
            throw new IllegalArgumentException("numInputRows must not be negative, got " + numInputRows);
        }
    }

    /**
     * How far behind the newest event this batch was, in milliseconds of event time.
     *
     * <p>Clamped at zero. A negative value means an event carried a timestamp from the future,
     * which happens when a producer's clock is ahead; reporting "minus four seconds of lag" would
     * be nonsense on a chart, and the clock skew shows up in the raw event time anyway.
     *
     * @return the lag, or empty when the query has no event-time column
     */
    public OptionalLong endToEndLagMillis() {
        if (maxEventTime == null) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(Math.max(0L, batchTimestamp.toEpochMilli() - maxEventTime.toEpochMilli()));
    }

    /**
     * How far behind the watermark this batch was, in milliseconds.
     *
     * @return the lag, or empty when the query has no watermark
     */
    public OptionalLong watermarkLagMillis() {
        if (watermark == null) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(Math.max(0L, batchTimestamp.toEpochMilli() - watermark.toEpochMilli()));
    }

    /**
     * Whether the engine is keeping up.
     *
     * <p>True when the processing rate is at least the arrival rate. Sustained false is the
     * definition of an unhealthy stream: the backlog, and therefore the lag, grows without bound
     * until the job is rate limited or given more executors.
     *
     * <p>An idle batch (no input rows) counts as keeping up, because Spark reports
     * {@code NaN} for both rates when there was nothing to process and a NaN comparison would
     * otherwise report a healthy idle stream as falling behind.
     *
     * @return true if the pipeline is not falling behind
     */
    public boolean keepingUp() {
        if (numInputRows == 0) {
            return true;
        }
        if (Double.isNaN(inputRowsPerSecond) || Double.isNaN(processedRowsPerSecond)) {
            return true;
        }
        return processedRowsPerSecond >= inputRowsPerSecond;
    }

    /**
     * A compact JSON encoding, small enough to park in Redis so a dashboard can show measured
     * numbers instead of invented ones.
     *
     * @return the JSON object
     */
    public String toJson() {
        StringBuilder sb = new StringBuilder(256);
        sb.append('{');
        sb.append("\"queryName\":\"");
        MetricsJson.escape(sb, queryName);
        sb.append("\",");
        sb.append("\"batchId\":").append(batchId).append(',');
        sb.append("\"numInputRows\":").append(numInputRows).append(',');
        sb.append("\"inputRowsPerSecond\":").append(finite(inputRowsPerSecond)).append(',');
        sb.append("\"processedRowsPerSecond\":").append(finite(processedRowsPerSecond)).append(',');
        sb.append("\"triggerExecutionMillis\":").append(triggerExecutionMillis).append(',');
        sb.append("\"batchTimestamp\":\"").append(MetricsJson.format(batchTimestamp)).append("\",");
        sb.append("\"maxEventTime\":").append(quotedOrNull(maxEventTime)).append(',');
        sb.append("\"watermark\":").append(quotedOrNull(watermark)).append(',');
        sb.append("\"endToEndLagMillis\":").append(numberOrNull(endToEndLagMillis())).append(',');
        sb.append("\"watermarkLagMillis\":").append(numberOrNull(watermarkLagMillis())).append(',');
        sb.append("\"keepingUp\":").append(keepingUp());
        sb.append('}');
        return sb.toString();
    }

    /**
     * A single log line.
     *
     * @return the human readable description
     */
    public String describe() {
        return String.format(Locale.ROOT,
                "query=%s batch=%d rows=%d in=%.1f/s out=%.1f/s trigger=%dms lag=%s watermarkLag=%s keepingUp=%s",
                queryName, batchId, numInputRows, finite(inputRowsPerSecond), finite(processedRowsPerSecond),
                triggerExecutionMillis, describeLag(endToEndLagMillis()), describeLag(watermarkLagMillis()),
                keepingUp());
    }

    private static String describeLag(OptionalLong lag) {
        return lag.isPresent() ? lag.getAsLong() + "ms" : "n/a";
    }

    /**
     * Spark reports {@code NaN} rates for an idle batch. NaN is not valid JSON and would make the
     * whole document unparseable for the API, so it is mapped to zero.
     */
    private static double finite(double value) {
        return Double.isFinite(value) ? value : 0.0;
    }

    private static String quotedOrNull(Instant instant) {
        return instant == null ? "null" : "\"" + MetricsJson.format(instant) + "\"";
    }

    private static String numberOrNull(OptionalLong value) {
        return value.isPresent() ? Long.toString(value.getAsLong()) : "null";
    }
}
