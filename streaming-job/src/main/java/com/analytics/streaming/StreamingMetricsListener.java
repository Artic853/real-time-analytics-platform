package com.analytics.streaming;

import org.apache.spark.sql.streaming.StreamingQueryListener;
import org.apache.spark.sql.streaming.StreamingQueryProgress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Turns Spark's own query progress into measured throughput and lag numbers.
 *
 * <p>The point is that the dashboard's "events/sec" and "lag" tiles show something Spark actually
 * measured rather than something the application counted for itself. A hand-rolled counter
 * incremented inside {@code foreachBatch} counts rows the job managed to process, which is
 * precisely the wrong number when the job is falling behind: it looks healthiest at the moment the
 * backlog is growing fastest. Spark's {@code StreamingQueryProgress} reports the arrival rate and
 * the processing rate separately, which is what makes "keeping up" answerable at all.
 *
 * <p>The listener is a thin adapter. All the arithmetic lives in {@link ProgressSnapshot}, which
 * has no Spark dependency and is therefore unit testable; this class only reads Spark's fields and
 * hands them over. Nothing here is allowed to throw: a listener that fails takes the listener bus
 * with it, and losing telemetry must never be able to stop the pipeline.
 *
 * <p>Callbacks arrive on Spark's listener bus thread, so the snapshot map is concurrent.
 */
public final class StreamingMetricsListener extends StreamingQueryListener {

    private static final long serialVersionUID = 1L;

    private static final Logger log = LoggerFactory.getLogger(StreamingMetricsListener.class);

    /** Key of the trigger duration in {@code StreamingQueryProgress.durationMs()}. */
    private static final String TRIGGER_EXECUTION = "triggerExecution";

    private final RedisMetricsWriter redis;
    private final ConcurrentHashMap<String, ProgressSnapshot> lastByQuery = new ConcurrentHashMap<>();

    /**
     * Creates a listener.
     *
     * @param redis writer used to publish the progress document so the API can read real numbers,
     *              or null to only log
     */
    public StreamingMetricsListener(RedisMetricsWriter redis) {
        this.redis = redis;
    }

    @Override
    public void onQueryStarted(QueryStartedEvent event) {
        log.info("Streaming query started: name={} id={} runId={}",
                event.name(), event.id(), event.runId());
    }

    @Override
    public void onQueryProgress(QueryProgressEvent event) {
        try {
            ProgressSnapshot snapshot = snapshotOf(event.progress());
            lastByQuery.put(snapshot.queryName(), snapshot);

            if (snapshot.numInputRows() > 0 || log.isDebugEnabled()) {
                log.info("progress {}", snapshot.describe());
            }
            if (!snapshot.keepingUp()) {
                // Sustained, this is the definition of an unhealthy stream: the backlog and the
                // lag grow without bound until the job is rate limited or given more executors.
                log.warn("Query {} is not keeping up: arriving {}/s, processing {}/s",
                        snapshot.queryName(), snapshot.inputRowsPerSecond(),
                        snapshot.processedRowsPerSecond());
            }
            if (redis != null) {
                redis.writeProgress(snapshot);
            }
        } catch (RuntimeException e) {
            // Telemetry must never be able to stop the pipeline.
            log.warn("Failed to record query progress", e);
        }
    }

    @Override
    public void onQueryTerminated(QueryTerminatedEvent event) {
        log.warn("Streaming query terminated: id={} runId={} exception={}",
                event.id(), event.runId(), event.exception());
    }

    /**
     * The most recent snapshot for a query.
     *
     * @param queryName the query name
     * @return the snapshot, if the query has produced at least one batch
     */
    public Optional<ProgressSnapshot> last(String queryName) {
        return Optional.ofNullable(lastByQuery.get(queryName));
    }

    /**
     * Converts Spark's progress object into a plain-Java snapshot.
     *
     * @param progress Spark's progress for one micro-batch
     * @return the snapshot
     */
    static ProgressSnapshot snapshotOf(StreamingQueryProgress progress) {
        Map<String, String> eventTime = progress.eventTime();
        Instant maxEventTime = eventTime == null ? null : parseInstant(eventTime.get("max"));
        Instant watermark = eventTime == null ? null : parseInstant(eventTime.get("watermark"));

        Long triggerMs = progress.durationMs() == null ? null : progress.durationMs().get(TRIGGER_EXECUTION);

        String name = progress.name() != null ? progress.name() : String.valueOf(progress.id());

        return new ProgressSnapshot(
                name,
                progress.batchId(),
                progress.numInputRows(),
                progress.inputRowsPerSecond(),
                progress.processedRowsPerSecond(),
                triggerMs == null ? 0L : triggerMs,
                parseInstantOrNow(progress.timestamp()),
                maxEventTime,
                watermark);
    }

    /**
     * Parses one of Spark's timestamp strings.
     *
     * <p>Spark formats these as {@code yyyy-MM-dd'T'HH:mm:ss.SSS'Z'}, the same fixed-width UTC
     * shape the event contract uses, which {@link Instant#parse} accepts directly. Anything
     * unexpected yields null rather than an exception, because a telemetry field that changed
     * format between Spark versions must not be able to break the pipeline.
     */
    private static Instant parseInstant(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static Instant parseInstantOrNow(String value) {
        Instant parsed = parseInstant(value);
        return parsed != null ? parsed : Instant.now();
    }
}
