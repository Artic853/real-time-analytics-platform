package com.analytics.api.model;

import java.math.BigDecimal;
import java.util.List;

/**
 * The response bodies of every REST endpoint, in one file so the wire shapes can be read together
 * and compared against {@code docs/API.md}.
 *
 * <h2>The shape every response shares</h2>
 * All of them lead with {@code status} and {@code message}. A caller can therefore branch on one
 * field without knowing which endpoint it came from, and a failure is a normal, documented body
 * rather than an error page. That is what makes "never a fabricated number and never a 500 stack
 * trace" enforceable rather than aspirational: there is nowhere in these shapes to put a zero that
 * is not accompanied by a status explaining what it means.
 *
 * <p>Timestamps are pre-formatted strings, for the reason given on {@link MetricPoint}. Money is
 * {@link BigDecimal} at scale 2, never {@code double}, for the reason given in
 * {@code docs/EVENT_SCHEMA.md}.
 */
public final class Responses {

    private Responses() {
    }

    /**
     * How fresh the hot path is.
     *
     * @param newestWindowStart   start of the newest window found, or null when there is none
     * @param newestGeneratedAt   processing time of the newest aggregate, or null
     * @param stalenessSeconds    age of {@code newestGeneratedAt}, or null when unknown
     * @param stalenessThresholdSeconds the age past which the API calls the data stale
     * @param windowSeconds       the streaming job's window size, so a chart can space its x-axis
     * @param keysScanned         how many Redis keys the request examined
     * @param scanTruncated       true when the scan hit its key cap and the answer is partial
     */
    public record Freshness(
            String newestWindowStart,
            String newestGeneratedAt,
            Long stalenessSeconds,
            int stalenessThresholdSeconds,
            int windowSeconds,
            int keysScanned,
            boolean scanTruncated) {
    }

    /**
     * {@code GET /api/analytics/realtime/revenue}.
     *
     * @param status          how much to trust the numbers
     * @param message         a sentence a dashboard can display verbatim
     * @param asOf            server time the response was built
     * @param lookbackMinutes the window of Redis history summed
     * @param filter          the filter that was applied, echoed back
     * @param freshness       staleness and scan diagnostics
     * @param total           the platform-wide total for the lookback
     * @param byCategory      per-category totals, revenue descending
     * @param byRegion        per-region totals, revenue descending
     */
    public record RealtimeRevenue(
            DataStatus status,
            String message,
            String asOf,
            int lookbackMinutes,
            Filter filter,
            Freshness freshness,
            SliceTotal total,
            List<SliceTotal> byCategory,
            List<SliceTotal> byRegion) {
    }

    /**
     * The filter a realtime request was evaluated with.
     *
     * @param category the category filter, or null
     * @param region   the region filter, or null
     * @param note     an explanation when the filter changes how {@code total} must be read
     */
    public record Filter(String category, String region, String note) {
    }

    /**
     * {@code GET /api/analytics/realtime/timeseries}.
     *
     * @param status          how much to trust the numbers
     * @param message         a sentence a dashboard can display verbatim
     * @param asOf            server time the response was built
     * @param dimension       the dimension the series are sliced by
     * @param lookbackMinutes the window of Redis history returned
     * @param windowStarts    every window boundary in the lookback that has data, ascending; the
     *                        shared x-axis, so the browser does not have to reconcile series that
     *                        start at different times
     * @param freshness       staleness and scan diagnostics
     * @param series          one entry per slice
     */
    public record Timeseries(
            DataStatus status,
            String message,
            String asOf,
            String dimension,
            int lookbackMinutes,
            List<String> windowStarts,
            Freshness freshness,
            List<Series> series) {
    }

    /**
     * One line on the chart.
     *
     * @param name   the dimension value
     * @param points the windows, ascending by {@code windowStart}; sparse, a slice with no events
     *               in a window has no point for it rather than a zero
     */
    public record Series(String name, List<MetricPoint> points) {
    }

    /**
     * {@code GET /api/analytics/batch/top-products}.
     *
     * @param status             how much to trust the numbers
     * @param message            a sentence a dashboard can display verbatim
     * @param asOf               server time the response was built
     * @param hours              the requested window in hours
     * @param lowerBound         the exact event-time bound the query used, UTC
     * @param partitionLowerDate the partition bound the query used, UTC date
     * @param table              the table that was queried
     * @param cached             whether this came from the batch cache rather than from Hive
     * @param elapsedMillis      how long the underlying query took, or null when cached
     * @param products           the ranked products
     */
    public record TopProducts(
            DataStatus status,
            String message,
            String asOf,
            int hours,
            String lowerBound,
            String partitionLowerDate,
            String table,
            boolean cached,
            Long elapsedMillis,
            List<TopProduct> products) {
    }

    /**
     * One row of the top-products ranking.
     *
     * @param rank              1-based position by revenue
     * @param productId         the product
     * @param revenue           summed revenue-bearing amount, scale 2
     * @param units             summed quantity
     * @param orders            number of revenue-bearing order events
     * @param averageOrderValue revenue / orders, scale 2
     */
    public record TopProduct(
            int rank,
            String productId,
            BigDecimal revenue,
            long units,
            long orders,
            BigDecimal averageOrderValue) {
    }

    /**
     * {@code GET /api/analytics/alerts}.
     *
     * @param status          how much to trust the payload
     * @param message         a sentence a dashboard can display verbatim
     * @param asOf            server time the response was built
     * @param lookbackMinutes the window of Redis history searched
     * @param source          where these came from, spelled out; see {@code docs/API.md}
     * @param freshness       staleness and scan diagnostics
     * @param alerts          the flagged windows, newest first
     */
    public record Alerts(
            DataStatus status,
            String message,
            String asOf,
            int lookbackMinutes,
            String source,
            Freshness freshness,
            List<AlertItem> alerts) {
    }

    /**
     * One flagged window.
     *
     * <p>{@code baselineRevenue} is computed by this API from the <i>other</i> windows of the same
     * slice inside the lookback. It is <b>not</b> the streaming job detector's baseline, which uses
     * thirty complete windows and is not published anywhere this API can read. The field names say
     * so, and {@code docs/API.md} says so at length, because a number labelled "baseline" that
     * quietly means something else is worse than no number.
     *
     * @param dimension        the flagged aggregate's dimension
     * @param dimensionValue   the flagged slice
     * @param windowStart      inclusive window start
     * @param windowEnd        exclusive window end
     * @param severity         always {@code ANOMALY}; the severity ladder is not on the wire
     * @param observedRevenue  revenue in the flagged window
     * @param observedOrders   orders in the flagged window
     * @param baselineRevenue  mean revenue of the slice's other windows in this lookback, or null
     *                         when there were fewer than two of them
     * @param baselineWindows  how many windows that mean was computed from
     * @param deviationPercent observed against that baseline, or null when there is no baseline
     * @param detectedAt       processing time of the flagged aggregate
     */
    public record AlertItem(
            String dimension,
            String dimensionValue,
            String windowStart,
            String windowEnd,
            String severity,
            BigDecimal observedRevenue,
            long observedOrders,
            BigDecimal baselineRevenue,
            int baselineWindows,
            BigDecimal deviationPercent,
            String detectedAt) {
    }

    /**
     * The body returned for a bad request or an unexpected failure.
     *
     * @param status  always {@link DataStatus#UNAVAILABLE} for a failure
     * @param message what went wrong, in a sentence
     * @param error   a stable machine-readable code
     * @param path    the request path
     * @param asOf    server time
     */
    public record ApiError(
            DataStatus status,
            String message,
            String error,
            String path,
            String asOf) {
    }

    /**
     * {@code GET /api/usage}. See {@code UsageController} for why the counts are real.
     *
     * <p>The component names are snake_case on purpose. The shared design spec fixes this
     * endpoint's client contract as {@code {"unique_visitors": n, "total_visits": n, "since": ...}}
     * and every app in the family ships the same three-line client snippet against it. Matching the
     * contract with component names costs one comment; matching it with a Jackson naming strategy
     * would mean either a global property that also renames every other response in this API, or an
     * annotation from a Jackson package this module cannot compile against locally.
     *
     * @param unique_visitors distinct visitor ids ever recorded, or null when the store is down
     * @param total_visits    visit records ever written, or null when the store is down
     * @param since           when counting started, or null
     * @param events          per-event-name counts, empty when none
     * @param available       false when the counter's store is unreachable, so the badge hides
     */
    public record Usage(
            Long unique_visitors,
            Long total_visits,
            String since,
            java.util.Map<String, Long> events,
            boolean available) {
    }
}
