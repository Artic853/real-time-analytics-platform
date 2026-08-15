package com.analytics.api.config;

import com.analytics.api.ws.MetricsWebSocketHandler;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

import java.util.Objects;

/**
 * Wires {@code /ws/metrics} to {@link MetricsWebSocketHandler}.
 *
 * <h2>Origins</h2>
 * The default is <b>no</b> allowed origins beyond same-origin. The dashboard is served by this
 * same application, so it needs none, and a WebSocket endpoint is not protected by the browser's
 * CORS preflight — an endpoint that accepts {@code *} can be opened and read by any page on the
 * internet on behalf of a visitor's browser. Widening it is a deployment decision
 * ({@code analytics.websocket.allowed-origins}), not a default.
 *
 * <p>SockJS is deliberately not enabled. It exists to emulate WebSocket on browsers that lack it,
 * and it costs a client library the dashboard is not allowed to load. The dashboard's own fallback
 * is simpler and more honest: if the socket cannot be established, it polls the REST endpoints and
 * says on screen that it is doing so.
 */
@Configuration(proxyBeanMethods = false)
@EnableWebSocket
public class WebSocketConfig implements WebSocketConfigurer {

    private final MetricsWebSocketHandler handler;
    private final AnalyticsProperties properties;

    /**
     * Creates the configuration.
     *
     * @param handler    the endpoint handler
     * @param properties the path and origin settings
     */
    public WebSocketConfig(MetricsWebSocketHandler handler, AnalyticsProperties properties) {
        this.handler = Objects.requireNonNull(handler, "handler must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        String[] origins = properties.getWebsocket().getAllowedOrigins();
        var registration = registry.addHandler(handler, properties.getWebsocket().getPath());
        if (origins.length > 0) {
            registration.setAllowedOriginPatterns(origins);
        }
    }
}
