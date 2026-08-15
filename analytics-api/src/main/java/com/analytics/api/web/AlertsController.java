package com.analytics.api.web;

import com.analytics.api.model.Responses;
import com.analytics.api.service.HotMetricsService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Objects;

/**
 * Recent anomalies.
 *
 * <p>Read the class comment on {@link HotMetricsService#alerts(int, int)} before relying on this.
 * The streaming job's detector publishes its verdict as an {@code anomaly} flag on the affected
 * aggregate and logs the evidence; it does not write an alert stream this API can read. This
 * endpoint therefore reports the flags, plus a baseline it computes itself from the surrounding
 * windows, and labels both for what they are.
 */
@RestController
public class AlertsController {

    private final HotMetricsService service;

    /**
     * Creates the controller.
     *
     * @param service the hot metrics service
     */
    public AlertsController(HotMetricsService service) {
        this.service = Objects.requireNonNull(service, "service must not be null");
    }

    /**
     * The windows flagged as anomalous inside the lookback, newest first.
     *
     * @param minutes lookback in minutes; defaults and clamps like the realtime endpoints
     * @param limit   maximum alerts to return, 1..200
     * @return the alerts, or an honest empty response
     */
    @GetMapping(path = "/api/analytics/alerts", produces = MediaType.APPLICATION_JSON_VALUE)
    public Responses.Alerts alerts(
            @RequestParam(required = false) Integer minutes,
            @RequestParam(required = false, defaultValue = "50") int limit) {
        return service.alerts(service.resolveLookback(minutes), Math.max(1, Math.min(200, limit)));
    }
}
