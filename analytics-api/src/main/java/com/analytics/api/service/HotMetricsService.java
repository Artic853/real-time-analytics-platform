package com.analytics.api.service;

import com.analytics.api.config.AnalyticsProperties;
import com.analytics.api.model.DataStatus;
import com.analytics.api.model.MetricPoint;
import com.analytics.api.model.Responses;
import com.analytics.api.model.SliceTotal;
import com.analytics.api.support.Json;
import com.analytics.common.Metrics;
import com.analytics.common.OrderEvent;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;

/**
 * Turns the raw windows in Redis into the answers the dashboard asks for.
 *
 * <h2>Honest emptiness</h2>
 * Every method here can return a well-formed response containing no numbers. That is the point.
 * Before the streaming job has run, Redis holds nothing, and there are exactly two acceptable
 * things to do about it: say so, or fail. Returning {@code totalRevenue: 0.00} with
 * {@code status: OK} is neither, because zero revenue in a live minute is a real and different
 * state — it means nobody bought anything — and a dashboard that renders the two identically is
 * lying by omission.
 *
 * <h2>Why some combinations are refused</h2>
 * The streaming job aggregates {@code CATEGORY}, {@code REGION} and {@code GLOBAL} independently in
 * one pass; there is no {@code (category, region)} cell anywhere in the contract. Asking for both
 * filters at once is therefore not a query this system can answer, and the only honest reply is a
 * 400 that says why. Silently ignoring one of the two filters, or intersecting the two slices as if
 * that meant something, would produce a number nobody could reproduce.
 */
@Service
public class HotMetricsService {

    private final RedisMetricsRepository repository;
    private final AnalyticsProperties properties;

    /**
     * Creates the service.
     *
     * @param repository the Redis reader
     * @param properties thresholds and bounds
     */
    public HotMetricsService(RedisMetricsRepository repository, AnalyticsProperties properties) {
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    /**
     * Thrown for a request this system cannot answer, as opposed to one it failed to answer.
     */
    public static class UnsupportedQueryException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        /**
         * @param message why the query cannot be answered
         */
        public UnsupportedQueryException(String message) {
            super(message);
        }
    }

    /**
     * Clamps a caller-supplied lookback to the configured bounds.
     *
     * @param requested the requested lookback in minutes, or null for the default
     * @return a lookback within [1, max]
     */
    public int resolveLookback(Integer requested) {
        int fallback = properties.getMetrics().getDefaultLookbackMinutes();
        int max = properties.getMetrics().getMaxLookbackMinutes();
        if (requested == null) {
            return fallback;
        }
        return Math.max(1, Math.min(max, requested));
    }

    /**
     * Hot revenue for the lookback, optionally narrowed to one slice.
     *
     * @param category        a category to filter to, or null
     * @param region          a region to filter to, or null
     * @param lookbackMinutes how far back to sum
     * @return the response, possibly empty but never fabricated
     * @throws UnsupportedQueryException   if both filters are supplied
     * @throws BackendUnavailableException if Redis cannot be reached
     */
    public Responses.RealtimeRevenue revenue(String category, String region, int lookbackMinutes) {
        String cat = trimToNull(category);
        String reg = trimToNull(region);
        if (cat != null && reg != null) {
            throw new UnsupportedQueryException(
                    "category and region cannot be combined: the streaming job aggregates each dimension "
                            + "independently, so there is no (category, region) cell in Redis. Query one, or "
                            + "use the batch endpoints.");
        }

        Instant now = Instant.now();
        Instant from = now.minus(Duration.ofMinutes(lookbackMinutes));

        String scanDimension = null;
        String scanValue = null;
        String note = null;
        if (cat != null) {
            scanDimension = Metrics.DIMENSION_CATEGORY;
            scanValue = cat;
            note = "Totals are for category " + cat + " only, not the platform.";
        } else if (reg != null) {
            scanDimension = Metrics.DIMENSION_REGION;
            scanValue = reg;
            note = "Totals are for region " + reg + " only, not the platform.";
        }

        RedisMetricsRepository.ScanResult scan = repository.scan(scanDimension, scanValue, from);
        Responses.Freshness freshness = freshness(scan, now);

        if (scan.metrics().isEmpty()) {
            return new Responses.RealtimeRevenue(
                    DataStatus.NO_DATA,
                    emptyMessage(lookbackMinutes, scan),
                    Json.format(now),
                    lookbackMinutes,
                    new Responses.Filter(cat, reg, note),
                    freshness,
                    null,
                    List.of(),
                    List.of());
        }

        Map<String, List<Metrics>> byCategory = group(scan.metrics(), Metrics.DIMENSION_CATEGORY);
        Map<String, List<Metrics>> byRegion = group(scan.metrics(), Metrics.DIMENSION_REGION);
        List<Metrics> global = group(scan.metrics(), Metrics.DIMENSION_GLOBAL)
                .getOrDefault(Metrics.DIMENSION_GLOBAL, List.of());

        SliceTotal total;
        if (cat != null) {
            total = SliceTotal.sum(Metrics.DIMENSION_CATEGORY, cat,
                    byCategory.getOrDefault(cat, List.of()));
        } else if (reg != null) {
            total = SliceTotal.sum(Metrics.DIMENSION_REGION, reg,
                    byRegion.getOrDefault(reg, List.of()));
        } else if (!global.isEmpty()) {
            total = SliceTotal.sum(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, global);
        } else {
            // The GLOBAL slice should always be present; the job emits it in the same pass. If it
            // is not, say where the number came from instead of quietly summing categories and
            // presenting the result as if the job had produced it.
            total = SliceTotal.sum(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL,
                    flatten(byCategory));
            note = append(note, "No GLOBAL windows were found in Redis; the total shown is the sum of the "
                    + "CATEGORY slices, which is equal only if every event carries a category.");
        }

        boolean stale = freshness.stalenessSeconds() != null
                && freshness.stalenessSeconds() > properties.getMetrics().getStalenessThresholdSeconds();

        return new Responses.RealtimeRevenue(
                stale ? DataStatus.STALE : DataStatus.OK,
                stale
                        ? "The newest window in Redis is " + freshness.stalenessSeconds()
                                + "s old, past the " + properties.getMetrics().getStalenessThresholdSeconds()
                                + "s threshold. The streaming job may have stopped."
                        : "Live from Redis over the last " + lookbackMinutes + " minutes.",
                Json.format(now),
                lookbackMinutes,
                new Responses.Filter(cat, reg, note),
                freshness,
                total,
                sortedTotals(Metrics.DIMENSION_CATEGORY, byCategory),
                sortedTotals(Metrics.DIMENSION_REGION, byRegion));
    }

    /**
     * Recent windows for charting, one series per slice of {@code dimension}.
     *
     * @param dimension       {@code GLOBAL}, {@code CATEGORY} or {@code REGION}
     * @param lookbackMinutes how far back to return
     * @return the response
     * @throws UnsupportedQueryException   for an unknown dimension
     * @throws BackendUnavailableException if Redis cannot be reached
     */
    public Responses.Timeseries timeseries(String dimension, int lookbackMinutes) {
        String dim = normaliseDimension(dimension);
        Instant now = Instant.now();
        Instant from = now.minus(Duration.ofMinutes(lookbackMinutes));

        RedisMetricsRepository.ScanResult scan = repository.scan(dim, null, from);
        Responses.Freshness freshness = freshness(scan, now);

        if (scan.metrics().isEmpty()) {
            return new Responses.Timeseries(
                    DataStatus.NO_DATA,
                    emptyMessage(lookbackMinutes, scan),
                    Json.format(now),
                    dim,
                    lookbackMinutes,
                    List.of(),
                    freshness,
                    List.of());
        }

        Map<String, List<Metrics>> grouped = group(scan.metrics(), dim);
        TreeSet<Instant> axis = new TreeSet<>();
        for (Metrics m : scan.metrics()) {
            axis.add(m.windowStart());
        }

        List<Responses.Series> series = new ArrayList<>(grouped.size());
        for (Map.Entry<String, List<Metrics>> entry : grouped.entrySet()) {
            List<Metrics> windows = new ArrayList<>(entry.getValue());
            windows.sort(Comparator.comparing(Metrics::windowStart));
            List<MetricPoint> points = new ArrayList<>(windows.size());
            for (Metrics m : windows) {
                points.add(MetricPoint.of(m));
            }
            series.add(new Responses.Series(entry.getKey(), points));
        }
        // Highest revenue first, so the legend and the direct labels are in the order a reader
        // scans, and so series colour slot 1 goes to the largest series rather than to whichever
        // name happened to sort first.
        series.sort(Comparator.comparing((Responses.Series s) -> totalOf(s)).reversed());

        List<String> axisLabels = new ArrayList<>(axis.size());
        for (Instant i : axis) {
            axisLabels.add(Json.format(i));
        }

        boolean stale = freshness.stalenessSeconds() != null
                && freshness.stalenessSeconds() > properties.getMetrics().getStalenessThresholdSeconds();

        return new Responses.Timeseries(
                stale ? DataStatus.STALE : DataStatus.OK,
                stale
                        ? "The newest window in Redis is " + freshness.stalenessSeconds() + "s old."
                        : series.size() + " series over the last " + lookbackMinutes + " minutes.",
                Json.format(now),
                dim,
                lookbackMinutes,
                axisLabels,
                freshness,
                series);
    }

    /**
     * The windows the streaming job's detector flagged.
     *
     * <p><b>What this can and cannot tell you.</b> The detector runs on the Spark driver and
     * publishes its verdict by setting {@code anomaly: true} on the affected aggregate in Redis and
     * by logging a line with the z-score, the baseline and the severity. It does not write an alert
     * stream anywhere this API can read. So this endpoint reports exactly what is on the wire — which
     * (dimension, value, window) was flagged — and computes a <i>local</i> baseline from the other
     * windows of the same slice inside the lookback so the number has context. That baseline is not
     * the detector's; the detector uses thirty complete windows and a floored standard deviation.
     * The field names and {@code docs/API.md} both say so.
     *
     * @param lookbackMinutes how far back to search
     * @param limit           maximum alerts to return, newest first
     * @return the response
     * @throws BackendUnavailableException if Redis cannot be reached
     */
    public Responses.Alerts alerts(int lookbackMinutes, int limit) {
        Instant now = Instant.now();
        Instant from = now.minus(Duration.ofMinutes(lookbackMinutes));

        RedisMetricsRepository.ScanResult scan = repository.scan(null, null, from);
        Responses.Freshness freshness = freshness(scan, now);
        String source = "metrics:*.anomaly flag set by the streaming job's AlertDetector; "
                + "z-scores and the severity ladder stay in the job's logs and are not on the wire.";

        if (scan.metrics().isEmpty()) {
            return new Responses.Alerts(
                    DataStatus.NO_DATA,
                    emptyMessage(lookbackMinutes, scan),
                    Json.format(now),
                    lookbackMinutes,
                    source,
                    freshness,
                    List.of());
        }

        // Baselines are per (dimension, value) over the unflagged windows in this lookback.
        Map<String, List<Metrics>> bySlice = new LinkedHashMap<>();
        for (Metrics m : scan.metrics()) {
            bySlice.computeIfAbsent(m.dimension() + ' ' + m.dimensionValue(), k -> new ArrayList<>()).add(m);
        }

        List<Responses.AlertItem> items = new ArrayList<>();
        for (Metrics m : scan.metrics()) {
            if (!m.anomaly()) {
                continue;
            }
            List<Metrics> slice = bySlice.get(m.dimension() + ' ' + m.dimensionValue());
            BigDecimal baseline = null;
            int baselineWindows = 0;
            BigDecimal deviation = null;
            if (slice != null) {
                BigDecimal sum = BigDecimal.ZERO;
                for (Metrics other : slice) {
                    if (other.windowStart().equals(m.windowStart()) || other.anomaly()) {
                        continue;   // exclude the candidate, and every other flagged window, from its own baseline
                    }
                    sum = sum.add(other.totalRevenue());
                    baselineWindows++;
                }
                if (baselineWindows >= 2) {
                    baseline = sum.divide(BigDecimal.valueOf(baselineWindows),
                            OrderEvent.MONEY_SCALE, RoundingMode.HALF_UP);
                    if (baseline.signum() != 0) {
                        deviation = m.totalRevenue().subtract(baseline)
                                .multiply(BigDecimal.valueOf(100))
                                .divide(baseline, 1, RoundingMode.HALF_UP);
                    }
                }
            }
            items.add(new Responses.AlertItem(
                    m.dimension(),
                    m.dimensionValue(),
                    Json.format(m.windowStart()),
                    Json.format(m.windowEnd()),
                    "ANOMALY",
                    m.totalRevenue(),
                    m.orderCount(),
                    baseline,
                    baselineWindows,
                    deviation,
                    Json.format(m.generatedAt())));
        }

        items.sort(Comparator.comparing(Responses.AlertItem::windowStart).reversed());
        if (items.size() > limit) {
            items = new ArrayList<>(items.subList(0, limit));
        }

        return new Responses.Alerts(
                DataStatus.OK,
                items.isEmpty()
                        ? "No windows were flagged in the last " + lookbackMinutes + " minutes."
                        : items.size() + " flagged window(s) in the last " + lookbackMinutes + " minutes.",
                Json.format(now),
                lookbackMinutes,
                source,
                freshness,
                items);
    }

    // ---------------------------------------------------------------- helpers

    private static BigDecimal totalOf(Responses.Series series) {
        BigDecimal sum = BigDecimal.ZERO;
        for (MetricPoint p : series.points()) {
            sum = sum.add(p.totalRevenue());
        }
        return sum;
    }

    private Responses.Freshness freshness(RedisMetricsRepository.ScanResult scan, Instant now) {
        Instant newestWindow = null;
        Instant newestGenerated = null;
        for (Metrics m : scan.metrics()) {
            if (newestWindow == null || m.windowStart().isAfter(newestWindow)) {
                newestWindow = m.windowStart();
            }
            if (newestGenerated == null || m.generatedAt().isAfter(newestGenerated)) {
                newestGenerated = m.generatedAt();
            }
        }
        // Staleness is measured from generatedAt, not windowStart. windowStart is event time and
        // trails by design; generatedAt is when the job last wrote anything, which is the number
        // that actually answers "is the pipeline alive".
        Long staleness = newestGenerated == null
                ? null
                : Math.max(0L, Duration.between(newestGenerated, now).toSeconds());
        return new Responses.Freshness(
                newestWindow == null ? null : Json.format(newestWindow),
                newestGenerated == null ? null : Json.format(newestGenerated),
                staleness,
                properties.getMetrics().getStalenessThresholdSeconds(),
                properties.getMetrics().getWindowSeconds(),
                scan.keysScanned(),
                scan.truncated());
    }

    private static String emptyMessage(int lookbackMinutes, RedisMetricsRepository.ScanResult scan) {
        if (scan.keysScanned() == 0) {
            return "Redis is reachable but holds no metrics keys. The streaming job has not written "
                    + "a window yet: start Kafka, the producer and the Spark job.";
        }
        return "Redis holds metrics keys, but none inside the last " + lookbackMinutes
                + " minutes. The stream has stopped, or the lookback is shorter than the gap.";
    }

    private static Map<String, List<Metrics>> group(List<Metrics> metrics, String dimension) {
        Map<String, List<Metrics>> out = new LinkedHashMap<>();
        for (Metrics m : metrics) {
            if (m.dimension().equals(dimension)) {
                out.computeIfAbsent(m.dimensionValue(), k -> new ArrayList<>()).add(m);
            }
        }
        return out;
    }

    private static List<Metrics> flatten(Map<String, List<Metrics>> grouped) {
        List<Metrics> out = new ArrayList<>();
        for (List<Metrics> v : grouped.values()) {
            out.addAll(v);
        }
        return out;
    }

    private static List<SliceTotal> sortedTotals(String dimension, Map<String, List<Metrics>> grouped) {
        List<SliceTotal> out = new ArrayList<>(grouped.size());
        for (Map.Entry<String, List<Metrics>> e : grouped.entrySet()) {
            out.add(SliceTotal.sum(dimension, e.getKey(), e.getValue()));
        }
        out.sort(Comparator.comparing(SliceTotal::totalRevenue).reversed()
                .thenComparing(SliceTotal::dimensionValue));
        return out;
    }

    private String normaliseDimension(String dimension) {
        String d = trimToNull(dimension);
        if (d == null) {
            return Metrics.DIMENSION_CATEGORY;
        }
        String upper = d.toUpperCase(java.util.Locale.ROOT);
        if (upper.equals(Metrics.DIMENSION_GLOBAL)
                || upper.equals(Metrics.DIMENSION_CATEGORY)
                || upper.equals(Metrics.DIMENSION_REGION)) {
            return upper;
        }
        throw new UnsupportedQueryException("Unknown dimension '" + dimension + "'. The contract fixes "
                + "dimension to GLOBAL, CATEGORY or REGION.");
    }

    private static String trimToNull(String s) {
        if (s == null) {
            return null;
        }
        String t = s.trim();
        return t.isEmpty() ? null : t;
    }

    private static String append(String existing, String extra) {
        return existing == null ? extra : existing + " " + extra;
    }
}
