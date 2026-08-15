package com.analytics.api.ws;

import com.analytics.api.config.AnalyticsProperties;
import com.analytics.api.service.BackendUnavailableException;
import com.analytics.api.service.RedisMetricsRepository;
import com.analytics.api.support.Json;
import com.analytics.common.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * The {@code /ws/metrics} endpoint.
 *
 * <h2>Why a raw handler rather than STOMP</h2>
 * {@code spring-boot-starter-websocket} also offers STOMP over SockJS with a message broker. That
 * is the right tool when there are many destinations, subscriptions with selectors, and clients in
 * several languages. Here there is exactly one stream of one message type going to one browser
 * page. STOMP would add a framing protocol, a broker relay and a client library to the dashboard —
 * which the shared design spec forbids, since it must be one self-contained file with no CDN
 * dependency — in exchange for nothing this endpoint needs.
 *
 * <h2>A snapshot on connect, then deltas</h2>
 * The first thing a new client receives after the greeting is the current contents of the lookback
 * window, so the chart is populated immediately instead of staying blank until the next window
 * closes. Without it, a visitor arriving in the middle of a minute sees an empty dashboard for up
 * to a minute and reasonably concludes it is broken.
 *
 * <p>If Redis is unreachable at that moment the client is told so and the socket stays open: the
 * dashboard shows "waiting for the stream" and starts receiving as soon as data appears, which is
 * a better experience than a connection that refuses to establish.
 */
@Component
public class MetricsWebSocketHandler extends TextWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(MetricsWebSocketHandler.class);

    private final MetricsBroadcaster broadcaster;
    private final RedisMetricsRepository repository;
    private final AnalyticsProperties properties;

    /**
     * Creates the handler.
     *
     * @param broadcaster the fan-out
     * @param repository  used for the initial snapshot
     * @param properties  the lookback and limits
     */
    public MetricsWebSocketHandler(MetricsBroadcaster broadcaster,
                                   RedisMetricsRepository repository,
                                   AnalyticsProperties properties) {
        this.broadcaster = Objects.requireNonNull(broadcaster, "broadcaster must not be null");
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        if (!broadcaster.register(session)) {
            session.sendMessage(new TextMessage(new Json()
                    .str("type", "error")
                    .str("reason", "The server is at its WebSocket connection limit. "
                            + "The dashboard will fall back to polling.")
                    .end()));
            session.close(CloseStatus.SERVICE_OVERLOAD);
            return;
        }
        session.sendMessage(new TextMessage(broadcaster.helloFrame()));
        sendSnapshot(session);
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
        String payload = message.getPayload();
        // The protocol is deliberately one-way plus a ping. Anything a browser could send that
        // changed server behaviour would be an unauthenticated control channel, so there is not
        // one; unknown frames are ignored rather than parsed.
        if (payload.contains("\"ping\"")) {
            session.sendMessage(new TextMessage(new Json()
                    .str("type", "pong")
                    .time("serverTime", Instant.now())
                    .end()));
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        broadcaster.unregister(session.getId());
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) throws Exception {
        log.debug("WebSocket transport error on {}: {}", session.getId(), exception.toString());
        broadcaster.unregister(session.getId());
        if (session.isOpen()) {
            session.close(CloseStatus.PROTOCOL_ERROR);
        }
    }

    private void sendSnapshot(WebSocketSession session) throws Exception {
        int lookback = properties.getMetrics().getDefaultLookbackMinutes();
        try {
            RedisMetricsRepository.ScanResult scan = repository.scan(
                    null, null, Instant.now().minus(Duration.ofMinutes(lookback)));
            List<Metrics> metrics = scan.metrics();
            session.sendMessage(new TextMessage(new Json()
                    .str("type", "snapshot-begin")
                    .num("lookbackMinutes", lookback)
                    .num("count", metrics.size())
                    .bool("empty", metrics.isEmpty())
                    .str("message", metrics.isEmpty()
                            ? "Redis holds no windows yet. Waiting for the streaming job."
                            : metrics.size() + " windows from the last " + lookback + " minutes.")
                    .time("serverTime", Instant.now())
                    .end()));
            // Routed through the broadcaster so the snapshot is coalesced with anything that lands
            // while it is being written, rather than racing it.
            broadcaster.publishAll(metrics);
        } catch (BackendUnavailableException e) {
            session.sendMessage(new TextMessage(new Json()
                    .str("type", "snapshot-begin")
                    .num("count", 0)
                    .bool("empty", true)
                    .str("message", "Redis is unreachable: " + e.getMessage()
                            + " The socket stays open and will start pushing when Redis returns.")
                    .time("serverTime", Instant.now())
                    .end()));
        }
    }
}
