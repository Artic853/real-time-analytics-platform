package com.analytics.api.web;

import com.analytics.api.model.Responses;
import com.analytics.api.service.HotMetricsService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Objects;

/**
 * The hot path: windowed metrics read straight out of Redis.
 *
 * <p>Both endpoints are read-only, unauthenticated and bounded. Every parameter is clamped rather
 * than trusted, because these are the two URLs a dashboard hits on a timer and an unbounded
 * lookback is a way to make Redis do arbitrary work from an anonymous request.
 *
 * <p>Neither method has a try/catch. A Redis failure raises
 * {@link com.analytics.api.service.BackendUnavailableException}, which
 * {@link ApiExceptionHandler} renders as a documented {@code UNAVAILABLE} body — one place, one
 * shape, no stack traces on the wire.
 */
@RestController
@RequestMapping(path = "/api/analytics/realtime", produces = MediaType.APPLICATION_JSON_VALUE)
public class RealtimeController {

    private final HotMetricsService service;

    /**
     * Creates the controller.
     *
     * @param service the hot metrics service
     */
    public RealtimeController(HotMetricsService service) {
        this.service = Objects.requireNonNull(service, "service must not be null");
    }

    /**
     * Hot revenue over a recent lookback, optionally narrowed to one category or one region.
     *
     * @param category optional category filter, e.g. {@code ELECTRONICS}
     * @param region   optional region filter, e.g. {@code AP_SOUTH}
     * @param minutes  lookback in minutes; defaults to {@code analytics.metrics.default-lookback-minutes}
     *                 and is clamped to {@code max-lookback-minutes}
     * @return the totals, or an honest empty response
     */
    @GetMapping("/revenue")
    public Responses.RealtimeRevenue revenue(
            @RequestParam(required = false) String category,
            @RequestParam(required = false) String region,
            @RequestParam(required = false) Integer minutes) {
        return service.revenue(category, region, service.resolveLookback(minutes));
    }

    /**
     * Recent windows for charting, one series per slice.
     *
     * @param dimension {@code CATEGORY} (default), {@code REGION} or {@code GLOBAL}
     * @param minutes   lookback in minutes, clamped as above
     * @return the series
     */
    @GetMapping("/timeseries")
    public Responses.Timeseries timeseries(
            @RequestParam(required = false, defaultValue = "CATEGORY") String dimension,
            @RequestParam(required = false) Integer minutes) {
        return service.timeseries(dimension, service.resolveLookback(minutes));
    }
}
