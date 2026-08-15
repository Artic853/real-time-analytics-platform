package com.analytics.api.web;

import com.analytics.api.support.Json;
import com.analytics.api.ws.MetricsBroadcaster;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A plain {@code /healthz} that always returns 200 if the process is serving requests.
 *
 * <h2>Why this exists alongside Actuator</h2>
 * {@code /actuator/health} aggregates contributors and can return 503. That is the right behaviour
 * for a readiness probe and the wrong behaviour for a liveness probe and for the free-tier hosts the
 * shared design spec targets, which take a non-200 on their health path as a reason to recycle the
 * instance. Recycling a process because its warehouse is unreachable fixes nothing and loses the
 * live dashboard as well.
 *
 * <p>So the division of labour is: {@code /healthz} answers "is this process alive", the actuator
 * groups answer "should traffic be sent to it" and "what specifically is unhappy".
 *
 * <p>It also reports the live-push mode, which is the one piece of server state the dashboard's
 * polling fallback cannot learn from the WebSocket — because in that situation there is no
 * WebSocket.
 */
@RestController
public class HealthzController {

    private final MetricsBroadcaster broadcaster;

    /**
     * Creates the controller.
     *
     * @param broadcaster supplies the live-push mode
     */
    public HealthzController(MetricsBroadcaster broadcaster) {
        this.broadcaster = Objects.requireNonNull(broadcaster, "broadcaster must not be null");
    }

    /**
     * Liveness.
     *
     * @return 200 with the process's own view of itself
     */
    @GetMapping(path = "/healthz", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, Object> healthz() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", "ok");
        body.put("serverTime", Json.format(Instant.now()));
        body.put("livePushMode", broadcaster.mode().name());
        body.put("livePushReason", broadcaster.modeReason());
        body.put("webSocketSessions", broadcaster.sessionCount());
        return body;
    }
}
