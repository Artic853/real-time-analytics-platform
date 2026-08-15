package com.analytics.api.service;

import com.analytics.api.config.AnalyticsProperties;
import com.analytics.api.model.DataStatus;
import com.analytics.api.model.Responses;
import com.analytics.api.model.SliceTotal;
import com.analytics.common.Metrics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The rules that decide what a caller is told, exercised without Redis.
 *
 * <p>These are the assertions that make "graceful degradation" a property rather than an intention:
 * an empty Redis must produce {@link DataStatus#NO_DATA} with an explanation and no numbers, and an
 * unanswerable question must produce a 400-shaped exception rather than a plausible-looking answer.
 */
class HotMetricsServiceTest {

    private RedisMetricsRepository repository;
    private HotMetricsService service;

    @BeforeEach
    void setUp() {
        repository = mock(RedisMetricsRepository.class);
        service = new HotMetricsService(repository, new AnalyticsProperties());
    }

    private static Metrics metric(String dimension, String value, Instant windowStart,
                                  long events, long orders, String revenue, boolean anomaly) {
        return new Metrics(windowStart, windowStart.plusSeconds(60), dimension, value,
                events, orders, new BigDecimal(revenue), orders * 5, anomaly,
                windowStart.plusSeconds(62));
    }

    private void given(List<Metrics> metrics) {
        when(repository.scan(any(), any(), any()))
                .thenReturn(new RedisMetricsRepository.ScanResult(metrics, metrics.size(), false, 0));
    }

    @Test
    @DisplayName("an empty Redis produces NO_DATA with an explanation and no totals")
    void emptyRedisIsHonest() {
        when(repository.scan(any(), any(), any())).thenReturn(RedisMetricsRepository.ScanResult.EMPTY);

        Responses.RealtimeRevenue response = service.revenue(null, null, 30);

        assertEquals(DataStatus.NO_DATA, response.status());
        // Not a zero. A zero would be indistinguishable from a genuinely quiet minute.
        assertNull(response.total());
        assertTrue(response.byCategory().isEmpty());
        assertTrue(response.message().contains("streaming job"), response.message());
    }

    @Test
    @DisplayName("keys present but all older than the lookback says so specifically")
    void staleKeysGetADifferentMessage() {
        when(repository.scan(any(), any(), any()))
                .thenReturn(new RedisMetricsRepository.ScanResult(List.of(), 42, false, 0));

        Responses.RealtimeRevenue response = service.revenue(null, null, 30);

        assertEquals(DataStatus.NO_DATA, response.status());
        assertTrue(response.message().contains("none inside the last"), response.message());
    }

    @Test
    @DisplayName("revenue sums the GLOBAL slice and breaks the others down")
    void sumsSlices() {
        Instant w0 = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MINUTES).minusSeconds(120);
        given(List.of(
                metric(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, w0, 100, 10, "1000.00", false),
                metric(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, w0.plusSeconds(60), 200, 20, "2000.00", false),
                metric(Metrics.DIMENSION_CATEGORY, "BOOKS", w0, 40, 4, "400.00", false),
                metric(Metrics.DIMENSION_CATEGORY, "ELECTRONICS", w0, 60, 6, "600.00", false),
                metric(Metrics.DIMENSION_REGION, "US_EAST", w0, 100, 10, "1000.00", false)));

        Responses.RealtimeRevenue response = service.revenue(null, null, 30);

        assertEquals(DataStatus.OK, response.status());
        assertEquals("3000.00", response.total().totalRevenue().toPlainString());
        assertEquals(30L, response.total().orderCount());
        assertEquals("100.00", response.total().averageOrderValue().toPlainString());
        // Descending by revenue, so colour slot 1 goes to the largest series.
        assertEquals("ELECTRONICS", response.byCategory().get(0).dimensionValue());
        assertEquals(2, response.byCategory().size());
        assertEquals(1, response.byRegion().size());
    }

    @Test
    @DisplayName("a missing GLOBAL slice is substituted, and the substitution is disclosed")
    void disclosesASubstitutedTotal() {
        Instant w0 = Instant.now().minusSeconds(60);
        given(List.of(
                metric(Metrics.DIMENSION_CATEGORY, "BOOKS", w0, 40, 4, "400.00", false),
                metric(Metrics.DIMENSION_CATEGORY, "ELECTRONICS", w0, 60, 6, "600.00", false)));

        Responses.RealtimeRevenue response = service.revenue(null, null, 30);

        assertEquals("1000.00", response.total().totalRevenue().toPlainString());
        assertNotNull(response.filter().note());
        assertTrue(response.filter().note().contains("No GLOBAL windows"), response.filter().note());
    }

    @Test
    @DisplayName("combining category and region is refused, because that cell does not exist")
    void refusesTheImpossibleQuery() {
        HotMetricsService.UnsupportedQueryException e = assertThrows(
                HotMetricsService.UnsupportedQueryException.class,
                () -> service.revenue("ELECTRONICS", "US_EAST", 30));
        assertTrue(e.getMessage().contains("independently"), e.getMessage());
    }

    @Test
    @DisplayName("a category filter narrows the scan and says the total is not platform-wide")
    void filtersByCategory() {
        Instant w0 = Instant.now().minusSeconds(60);
        when(repository.scan(eq(Metrics.DIMENSION_CATEGORY), eq("BOOKS"), any()))
                .thenReturn(new RedisMetricsRepository.ScanResult(
                        List.of(metric(Metrics.DIMENSION_CATEGORY, "BOOKS", w0, 40, 4, "400.00", false)),
                        1, false, 0));

        Responses.RealtimeRevenue response = service.revenue("BOOKS", null, 30);

        assertEquals("400.00", response.total().totalRevenue().toPlainString());
        assertEquals("BOOKS", response.filter().category());
        assertTrue(response.filter().note().contains("not the platform"), response.filter().note());
    }

    @Test
    @DisplayName("an unknown dimension is refused rather than silently defaulted")
    void refusesUnknownDimension() {
        assertThrows(HotMetricsService.UnsupportedQueryException.class,
                () -> service.timeseries("PRODUCT", 30));
    }

    @Test
    @DisplayName("timeseries returns one sparse series per slice, largest first")
    void buildsSeries() {
        Instant w0 = Instant.now().minusSeconds(180);
        given(List.of(
                metric(Metrics.DIMENSION_CATEGORY, "BOOKS", w0, 10, 1, "100.00", false),
                metric(Metrics.DIMENSION_CATEGORY, "BOOKS", w0.plusSeconds(60), 10, 1, "100.00", false),
                // ELECTRONICS has no point in the first window: the gap must stay a gap.
                metric(Metrics.DIMENSION_CATEGORY, "ELECTRONICS", w0.plusSeconds(60), 10, 1, "900.00", false)));

        Responses.Timeseries response = service.timeseries("category", 30);

        assertEquals(DataStatus.OK, response.status());
        assertEquals("CATEGORY", response.dimension());
        assertEquals(2, response.windowStarts().size());
        assertEquals("ELECTRONICS", response.series().get(0).name());
        assertEquals(1, response.series().get(0).points().size());
        assertEquals(2, response.series().get(1).points().size());
    }

    @Test
    @DisplayName("alerts report flagged windows with a baseline drawn from the unflagged ones")
    void buildsAlerts() {
        Instant w0 = Instant.now().minusSeconds(300);
        List<Metrics> windows = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            windows.add(metric(Metrics.DIMENSION_CATEGORY, "ELECTRONICS",
                    w0.plusSeconds(60L * i), 100, 10, "1000.00", false));
        }
        windows.add(metric(Metrics.DIMENSION_CATEGORY, "ELECTRONICS",
                w0.plusSeconds(240), 900, 90, "9000.00", true));
        given(windows);

        Responses.Alerts response = service.alerts(30, 50);

        assertEquals(1, response.alerts().size());
        Responses.AlertItem alert = response.alerts().get(0);
        assertEquals("ANOMALY", alert.severity());
        assertEquals("9000.00", alert.observedRevenue().toPlainString());
        assertEquals("1000.00", alert.baselineRevenue().toPlainString());
        assertEquals(4, alert.baselineWindows());
        assertEquals("800.0", alert.deviationPercent().toPlainString());
        // The wording matters: this is not the detector's baseline and the response says so.
        assertTrue(response.source().contains("not on the wire"), response.source());
    }

    @Test
    @DisplayName("with no flagged windows the feed is empty and says so, not UNAVAILABLE")
    void reportsNoAlertsDistinctly() {
        given(List.of(metric(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL,
                Instant.now().minusSeconds(60), 10, 1, "1.00", false)));

        Responses.Alerts response = service.alerts(30, 50);

        assertEquals(DataStatus.OK, response.status());
        assertTrue(response.alerts().isEmpty());
        assertTrue(response.message().contains("No windows were flagged"), response.message());
    }

    @Test
    @DisplayName("data older than the staleness threshold is reported STALE, not OK")
    void reportsStaleness() {
        Instant old = Instant.now().minus(Duration.ofMinutes(10));
        given(List.of(metric(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, old, 10, 1, "1.00", false)));

        Responses.RealtimeRevenue response = service.revenue(null, null, 30);

        assertEquals(DataStatus.STALE, response.status());
        assertTrue(response.message().contains("may have stopped"), response.message());
        assertTrue(response.freshness().stalenessSeconds() > 180);
    }

    @Test
    @DisplayName("a Redis failure propagates as BackendUnavailableException, not as data")
    void propagatesBackendFailure() {
        when(repository.scan(isNull(), isNull(), any()))
                .thenThrow(new BackendUnavailableException("redis", "connection refused", null));
        assertThrows(BackendUnavailableException.class, () -> service.revenue(null, null, 30));
    }

    @Test
    @DisplayName("the lookback is clamped, never trusted")
    void clampsLookback() {
        AnalyticsProperties props = new AnalyticsProperties();
        assertEquals(props.getMetrics().getDefaultLookbackMinutes(), service.resolveLookback(null));
        assertEquals(1, service.resolveLookback(0));
        assertEquals(1, service.resolveLookback(-5));
        assertEquals(props.getMetrics().getMaxLookbackMinutes(), service.resolveLookback(999_999));
        assertEquals(45, service.resolveLookback(45));
    }

    @Test
    @DisplayName("unique users is reported as a per-window maximum, never summed")
    void doesNotSumUniqueUsers() {
        Instant w0 = Instant.now().minusSeconds(120);
        // Summing a sketch-based distinct count across windows double-counts everyone active in
        // both, which produces a plausible and wrong figure.
        SliceTotal total = SliceTotal.sum(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, List.of(
                metric(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, w0, 100, 10, "10.00", false),
                metric(Metrics.DIMENSION_GLOBAL, Metrics.DIMENSION_GLOBAL, w0.plusSeconds(60), 100, 20, "20.00", false)));

        assertEquals(100L, total.maxUniqueUsersInAWindow());   // max(50, 100), not 150
        assertEquals("30.00", total.totalRevenue().toPlainString());
        assertEquals(2, total.windows());
        assertFalse(total.anomalousWindows() > 0);
    }
}
