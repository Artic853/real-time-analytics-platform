package com.analytics.api.web;

import com.analytics.api.model.Responses;
import com.analytics.api.service.QueryService;
import com.analytics.api.support.TimeBounds;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Objects;

/**
 * The batch path: historical aggregates read from Hive over JDBC.
 *
 * <p>The {@code hours} parameter is the one that used to be wrong. See
 * {@link TimeBounds} for the {@code date_sub} bug this replaces and why the bound is computed in
 * Java and bound as a parameter rather than written into SQL.
 */
@RestController
@RequestMapping(path = "/api/analytics/batch", produces = MediaType.APPLICATION_JSON_VALUE)
public class BatchController {

    private final QueryService queryService;

    /**
     * Creates the controller.
     *
     * @param queryService the Hive query path
     */
    public BatchController(QueryService queryService) {
        this.queryService = Objects.requireNonNull(queryService, "queryService must not be null");
    }

    /**
     * Products ranked by revenue over the last {@code hours} hours.
     *
     * @param hours the window in hours, between {@value TimeBounds#MIN_HOURS} and
     *              {@value TimeBounds#MAX_HOURS}. <b>Hours, genuinely.</b>
     * @param limit how many products to return; capped by {@code analytics.hive.max-rows}
     * @return the ranking, or an honest unavailable/disabled/empty response
     */
    @GetMapping("/top-products")
    public Responses.TopProducts topProducts(
            @RequestParam(required = false, defaultValue = "24") int hours,
            @RequestParam(required = false, defaultValue = "10") int limit) {
        return queryService.topProducts(hours, limit);
    }
}
