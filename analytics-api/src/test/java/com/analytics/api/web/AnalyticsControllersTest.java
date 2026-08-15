package com.analytics.api.web;

import com.analytics.api.model.DataStatus;
import com.analytics.api.model.Responses;
import com.analytics.api.service.BackendUnavailableException;
import com.analytics.api.service.HotMetricsService;
import com.analytics.api.service.QueryService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The HTTP surface: status codes, wire shapes and the guarantee that a failure is a documented body
 * rather than a stack trace.
 *
 * <p><b>Spring Boot 4 conventions in use here, both of which are compile-time traps:</b>
 * <ul>
 *   <li>{@code @AutoConfigureMockMvc} is required — {@code @SpringBootTest} no longer provides
 *       MockMvc — and in Boot 4 it lives in
 *       {@code org.springframework.boot.webmvc.test.autoconfigure}, not in
 *       {@code org.springframework.boot.test.autoconfigure.web.servlet}, which no longer exists.</li>
 *   <li>{@code @MockitoBean} replaces the removed {@code @MockBean}.</li>
 * </ul>
 */
@SpringBootTest
@AutoConfigureMockMvc
class AnalyticsControllersTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private HotMetricsService hotMetricsService;

    @MockitoBean
    private QueryService queryService;

    private static Responses.Freshness freshness() {
        return new Responses.Freshness("2026-08-14T10:15:00.000Z", "2026-08-14T10:15:02.000Z",
                2L, 180, 60, 12, false);
    }

    @Test
    @DisplayName("GET /realtime/revenue returns the totals as JSON")
    void servesRealtimeRevenue() throws Exception {
        when(hotMetricsService.resolveLookback(any())).thenReturn(30);
        when(hotMetricsService.revenue(any(), any(), anyInt())).thenReturn(new Responses.RealtimeRevenue(
                DataStatus.OK, "Live from Redis over the last 30 minutes.", "2026-08-14T10:15:05.000Z",
                30, new Responses.Filter(null, null, null), freshness(),
                new com.analytics.api.model.SliceTotal("GLOBAL", "GLOBAL", 3, 500, 50,
                        new BigDecimal("62431.55"), new BigDecimal("1248.63"), 900, 0),
                List.of(), List.of()));

        mockMvc.perform(get("/api/analytics/realtime/revenue"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith("application/json"))
                .andExpect(jsonPath("$.status").value("OK"))
                // Money must be an unquoted JSON number at scale 2, per docs/EVENT_SCHEMA.md.
                .andExpect(jsonPath("$.total.totalRevenue").value(62431.55))
                .andExpect(jsonPath("$.freshness.windowSeconds").value(60));
    }

    @Test
    @DisplayName("an empty Redis is a 200 with NO_DATA and no fabricated numbers")
    void servesEmptyHonestly() throws Exception {
        when(hotMetricsService.resolveLookback(any())).thenReturn(30);
        when(hotMetricsService.revenue(any(), any(), anyInt())).thenReturn(new Responses.RealtimeRevenue(
                DataStatus.NO_DATA, "Redis is reachable but holds no metrics keys.",
                "2026-08-14T10:15:05.000Z", 30, new Responses.Filter(null, null, null),
                freshness(), null, List.of(), List.of()));

        mockMvc.perform(get("/api/analytics/realtime/revenue"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("NO_DATA"))
                .andExpect(jsonPath("$.total").doesNotExist())
                .andExpect(jsonPath("$.message").value("Redis is reachable but holds no metrics keys."));
    }

    @Test
    @DisplayName("a Redis outage is 503 with an explanation, never a 500 stack trace")
    void mapsBackendFailureTo503() throws Exception {
        when(hotMetricsService.resolveLookback(any())).thenReturn(30);
        when(hotMetricsService.revenue(any(), any(), anyInt()))
                .thenThrow(new BackendUnavailableException("redis", "Redis is unreachable: timeout", null));

        mockMvc.perform(get("/api/analytics/realtime/revenue"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("UNAVAILABLE"))
                .andExpect(jsonPath("$.error").value("redis_unavailable"))
                .andExpect(jsonPath("$.message").value("Redis is unreachable: timeout"))
                // Nothing resembling a stack trace on the wire.
                .andExpect(jsonPath("$.trace").doesNotExist());
    }

    @Test
    @DisplayName("an unanswerable query is 400 with the reason, not a plausible answer")
    void mapsUnsupportedQueryTo400() throws Exception {
        when(hotMetricsService.resolveLookback(any())).thenReturn(30);
        when(hotMetricsService.revenue(eq("ELECTRONICS"), eq("US_EAST"), anyInt()))
                .thenThrow(new HotMetricsService.UnsupportedQueryException(
                        "category and region cannot be combined"));

        mockMvc.perform(get("/api/analytics/realtime/revenue")
                        .param("category", "ELECTRONICS").param("region", "US_EAST"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("unsupported_query"));
    }

    @Test
    @DisplayName("GET /realtime/timeseries defaults to the CATEGORY dimension")
    void servesTimeseries() throws Exception {
        when(hotMetricsService.resolveLookback(any())).thenReturn(30);
        when(hotMetricsService.timeseries(eq("CATEGORY"), anyInt())).thenReturn(new Responses.Timeseries(
                DataStatus.OK, "2 series", "2026-08-14T10:15:05.000Z", "CATEGORY", 30,
                List.of("2026-08-14T10:15:00.000Z"), freshness(), List.of()));

        mockMvc.perform(get("/api/analytics/realtime/timeseries"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.dimension").value("CATEGORY"))
                .andExpect(jsonPath("$.windowStarts[0]").value("2026-08-14T10:15:00.000Z"));
    }

    @Test
    @DisplayName("GET /batch/top-products returns the ranking and echoes the bounds it used")
    void servesTopProducts() throws Exception {
        when(queryService.topProducts(eq(24), anyInt())).thenReturn(new Responses.TopProducts(
                DataStatus.OK, "10 products", "2026-08-14T10:15:05.000Z", 24,
                "2026-08-13 10:15:05.000", "2026-08-13", "analytics.raw_events", false, 412L,
                List.of(new Responses.TopProduct(1, "p-0007", new BigDecimal("148000.00"),
                        1200L, 400L, new BigDecimal("370.00")))));

        mockMvc.perform(get("/api/analytics/batch/top-products").param("hours", "24"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.hours").value(24))
                // The bound is one day back, not 24 days: the date_sub regression, asserted at the
                // HTTP boundary as well as in TimeBoundsTest.
                .andExpect(jsonPath("$.lowerBound").value("2026-08-13 10:15:05.000"))
                .andExpect(jsonPath("$.partitionLowerDate").value("2026-08-13"))
                .andExpect(jsonPath("$.products[0].productId").value("p-0007"));
    }

    @Test
    @DisplayName("an out-of-range hours parameter is 400")
    void rejectsBadHours() throws Exception {
        when(queryService.topProducts(anyInt(), anyInt()))
                .thenThrow(new IllegalArgumentException("hours must be between 1 and 2160, got 0"));

        mockMvc.perform(get("/api/analytics/batch/top-products").param("hours", "0"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("invalid_parameter"));
    }

    @Test
    @DisplayName("a non-numeric parameter is 400, not 500")
    void rejectsUnparseableParameter() throws Exception {
        mockMvc.perform(get("/api/analytics/batch/top-products").param("hours", "soon"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("invalid_parameter"));
    }

    @Test
    @DisplayName("a Hive outage is 503 and names Hive, so the dashboard can say which half is down")
    void mapsHiveFailureTo503() throws Exception {
        when(queryService.topProducts(anyInt(), anyInt()))
                .thenThrow(new BackendUnavailableException("hive", "Hive is unreachable", null));

        mockMvc.perform(get("/api/analytics/batch/top-products"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("hive_unavailable"));
    }

    @Test
    @DisplayName("GET /alerts returns the flagged windows and names its source")
    void servesAlerts() throws Exception {
        when(hotMetricsService.resolveLookback(any())).thenReturn(30);
        when(hotMetricsService.alerts(anyInt(), anyInt())).thenReturn(new Responses.Alerts(
                DataStatus.OK, "1 flagged window(s)", "2026-08-14T10:15:05.000Z", 30,
                "metrics:*.anomaly flag", freshness(),
                List.of(new Responses.AlertItem("CATEGORY", "ELECTRONICS",
                        "2026-08-14T10:15:00.000Z", "2026-08-14T10:16:00.000Z", "ANOMALY",
                        new BigDecimal("62431.55"), 147L, new BigDecimal("5120.00"), 12,
                        new BigDecimal("1119.4"), "2026-08-14T10:16:02.418Z"))));

        mockMvc.perform(get("/api/analytics/alerts"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.alerts[0].severity").value("ANOMALY"))
                .andExpect(jsonPath("$.alerts[0].baselineWindows").value(12))
                .andExpect(jsonPath("$.source").exists());
    }

    @Test
    @DisplayName("the dashboard is served as static content from the API itself")
    void servesTheDashboard() throws Exception {
        mockMvc.perform(get("/index.html"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith("text/html"));
    }

    @Test
    @DisplayName("/healthz is 200 whatever the backends are doing")
    void servesHealthz() throws Exception {
        mockMvc.perform(get("/healthz"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ok"))
                .andExpect(jsonPath("$.livePushMode").exists());
    }
}
