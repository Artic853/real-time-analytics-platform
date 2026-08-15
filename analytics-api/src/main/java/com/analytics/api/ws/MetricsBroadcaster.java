package com.analytics.api.ws;

import com.analytics.api.config.AnalyticsProperties;
import com.analytics.api.model.MetricPoint;
import com.analytics.api.support.Json;
import com.analytics.common.Metrics;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Fans metric updates out to connected dashboards.
 *
 * <h2>Backpressure: three independent mechanisms, because one is not enough</h2>
 * A browser tab that is throttled, suspended or on a bad connection stops reading its socket. The
 * TCP window closes, writes start blocking, and the naive design — "on every update, write to every
 * session" — turns one stalled tab into unbounded memory growth on the server and, worse, into
 * head-of-line blocking for every other client sharing the sending thread. All three failures are
 * addressed separately:
 *
 * <ol>
 *   <li><b>Coalescing, not queueing.</b> Each session holds a {@code LinkedHashMap} keyed by the
 *       aggregate's Redis key, not a queue of messages. A second update for the same
 *       (dimension, value, window) <i>replaces</i> the first rather than joining it in a line. A
 *       client that is a hundred updates behind still receives one frame containing the current
 *       state of each key, because the older values are states the dashboard no longer wants to
 *       draw. This is what bounds memory by the size of the keyspace instead of by the update
 *       rate — and the keyspace is bounded by the contract: six categories, five regions, one
 *       global slice, times the windows still inside the watermark.</li>
 *   <li><b>One flush in flight per session.</b> The ticker never starts a second flush for a
 *       session whose previous flush has not returned. A slow client therefore accumulates
 *       coalesced state instead of accumulating tasks, and — because sends run on a separate pool,
 *       not on the ticker — it cannot delay any other client's flush.</li>
 *   <li><b>Hard limits, then disconnect.</b> {@link ConcurrentWebSocketSessionDecorator} enforces a
 *       send-time limit and a send-buffer limit per session; a session that exceeds the buffer
 *       drops its oldest buffered messages ({@code OverflowStrategy.DROP}) rather than terminating
 *       instantly, and a session that stays stuck past the send-time limit, or whose pending map
 *       outgrows {@code max-pending-keys-per-session}, is closed. Closing a hopeless client is the
 *       honest outcome: the dashboard reconnects, and its connection indicator says so.</li>
 * </ol>
 *
 * <p>The whole scheme rests on the frames being idempotent snapshots. Each carries the full current
 * value of a window, exactly as Redis holds it, so dropping intermediate frames loses nothing that
 * a later frame does not restate. That property comes from the streaming job writing snapshots
 * rather than deltas ({@code docs/STREAMING.md}); a delta-based push could not be coalesced or
 * dropped at all.
 */
// final: the constructor schedules tasks that call back into this instance, so a subclass would be
// observed before its own fields were initialised. javac's -Xlint:this-escape flags exactly that.
@Component
public final class MetricsBroadcaster {

    private static final Logger log = LoggerFactory.getLogger(MetricsBroadcaster.class);

    /** How the server is currently learning about new metrics. Reported to every client. */
    public enum Mode {

        /** Still deciding; no client has been told anything yet. */
        STARTING,

        /** Redis keyspace notifications are driving the push. */
        KEYSPACE,

        /** Falling back to periodically polling Redis. Slower, but honest about it. */
        POLLING,

        /** Redis is unreachable; nothing is being pushed. */
        UNAVAILABLE
    }

    /** One connected dashboard. */
    private static final class Client {

        private final String id;
        private final ConcurrentWebSocketSessionDecorator session;
        private final Map<String, Metrics> pending = new LinkedHashMap<>();
        private final AtomicBoolean sending = new AtomicBoolean(false);
        private final AtomicLong coalesced = new AtomicLong();
        private volatile long sendStartedAt;

        Client(String id, ConcurrentWebSocketSessionDecorator session) {
            this.id = id;
            this.session = session;
        }
    }

    private final AnalyticsProperties properties;
    private final Map<String, Client> clients = new ConcurrentHashMap<>();
    private final ScheduledExecutorService ticker;
    private final ExecutorService senders;

    private volatile Mode mode = Mode.STARTING;
    private volatile String modeReason = "starting up";

    /**
     * Creates the broadcaster and starts its ticker.
     *
     * @param properties WebSocket limits and intervals
     */
    public MetricsBroadcaster(AnalyticsProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.ticker = Executors.newSingleThreadScheduledExecutor(daemon("ws-ticker"));
        // A small fixed pool, not one thread per session: sends are the only blocking work, at most
        // one is outstanding per session, and a bounded pool caps how much of the JVM a room full
        // of stalled clients can occupy.
        this.senders = Executors.newFixedThreadPool(4, daemon("ws-send"));

        long flush = Math.max(50L, properties.getWebsocket().getFlushIntervalMillis());
        ticker.scheduleWithFixedDelay(this::flushAll, flush, flush, TimeUnit.MILLISECONDS);

        long heartbeat = Math.max(1_000L, properties.getWebsocket().getHeartbeatIntervalMillis());
        ticker.scheduleWithFixedDelay(this::heartbeat, heartbeat, heartbeat, TimeUnit.MILLISECONDS);
    }

    /**
     * Registers a newly opened session.
     *
     * @param raw the session as the container handed it over
     * @return true if the session was accepted; false when the connection limit is reached
     */
    public boolean register(WebSocketSession raw) {
        if (clients.size() >= properties.getWebsocket().getMaxSessions()) {
            log.warn("Refusing WebSocket session {}: already at the {} session limit",
                    raw.getId(), properties.getWebsocket().getMaxSessions());
            return false;
        }
        ConcurrentWebSocketSessionDecorator decorated = new ConcurrentWebSocketSessionDecorator(
                raw,
                properties.getWebsocket().getSendTimeLimitMillis(),
                properties.getWebsocket().getBufferSizeLimitBytes(),
                ConcurrentWebSocketSessionDecorator.OverflowStrategy.DROP);
        clients.put(raw.getId(), new Client(raw.getId(), decorated));
        log.debug("WebSocket session {} registered ({} open)", raw.getId(), clients.size());
        return true;
    }

    /**
     * Forgets a session.
     *
     * @param sessionId the container's session id
     */
    public void unregister(String sessionId) {
        if (clients.remove(sessionId) != null) {
            log.debug("WebSocket session {} unregistered ({} open)", sessionId, clients.size());
        }
    }

    /**
     * @return how many dashboards are connected
     */
    public int sessionCount() {
        return clients.size();
    }

    /**
     * @return how the server is currently learning about new metrics
     */
    public Mode mode() {
        return mode;
    }

    /**
     * @return why the server is in that mode, in a sentence
     */
    public String modeReason() {
        return modeReason;
    }

    /**
     * Records a mode change and tells every client immediately.
     *
     * <p>Clients are told rather than left to infer it, because the connection indicator on the
     * dashboard claims to be honest and cannot be if the server changes how it works without
     * saying so.
     *
     * @param newMode the new mode
     * @param reason  why
     */
    public void setMode(Mode newMode, String reason) {
        if (mode == newMode && Objects.equals(modeReason, reason)) {
            return;
        }
        this.mode = newMode;
        this.modeReason = reason;
        log.info("Live push mode is now {}: {}", newMode, reason);
        String frame = new Json()
                .str("type", "mode")
                .str("mode", newMode.name())
                .str("reason", reason)
                .time("serverTime", Instant.now())
                .end();
        broadcastRaw(frame);
    }

    /**
     * The greeting frame sent to a client as soon as it connects.
     *
     * @return JSON text
     */
    public String helloFrame() {
        return new Json()
                .str("type", "hello")
                .str("mode", mode.name())
                .str("reason", modeReason)
                .num("windowSeconds", properties.getMetrics().getWindowSeconds())
                .num("flushIntervalMillis", properties.getWebsocket().getFlushIntervalMillis())
                .num("heartbeatIntervalMillis", properties.getWebsocket().getHeartbeatIntervalMillis())
                .time("serverTime", Instant.now())
                .end();
    }

    /**
     * Queues an aggregate for delivery to every connected client.
     *
     * <p>Never blocks and never writes to a socket: it only updates the per-session coalescing map.
     * The actual sending happens on the ticker, which is what keeps a stalled client from slowing
     * down the Redis listener that called this.
     *
     * @param metrics the aggregate, as read from Redis
     */
    public void publish(Metrics metrics) {
        Objects.requireNonNull(metrics, "metrics must not be null");
        if (clients.isEmpty()) {
            return;
        }
        String key = metrics.redisKey();
        for (Client client : clients.values()) {
            synchronized (client.pending) {
                if (client.pending.put(key, metrics) != null) {
                    client.coalesced.incrementAndGet();
                }
                if (client.pending.size() > properties.getWebsocket().getMaxPendingKeysPerSession()) {
                    log.warn("WebSocket session {} has {} pending keys, past the limit; closing it. "
                                    + "The client will reconnect and re-read the REST snapshot.",
                            client.id, client.pending.size());
                    client.pending.clear();
                    close(client, CloseStatus.SESSION_NOT_RELIABLE);
                }
            }
        }
    }

    /**
     * Queues many aggregates at once.
     *
     * @param metrics the aggregates
     */
    public void publishAll(List<Metrics> metrics) {
        for (Metrics m : metrics) {
            publish(m);
        }
    }

    private void flushAll() {
        for (Client client : clients.values()) {
            if (!client.session.isOpen()) {
                unregister(client.id);
                continue;
            }
            synchronized (client.pending) {
                if (client.pending.isEmpty()) {
                    continue;
                }
            }
            if (!client.sending.compareAndSet(false, true)) {
                // Still writing the previous frame. Skip this tick: the pending map keeps
                // coalescing, so nothing is lost and nothing is queued.
                long stuckFor = System.currentTimeMillis() - client.sendStartedAt;
                if (stuckFor > 2L * properties.getWebsocket().getSendTimeLimitMillis()) {
                    log.warn("WebSocket session {} has been sending for {} ms; closing it",
                            client.id, stuckFor);
                    close(client, CloseStatus.SESSION_NOT_RELIABLE);
                }
                continue;
            }
            client.sendStartedAt = System.currentTimeMillis();
            senders.execute(() -> {
                try {
                    send(client);
                } finally {
                    client.sending.set(false);
                }
            });
        }
    }

    private void send(Client client) {
        List<Metrics> batch;
        synchronized (client.pending) {
            if (client.pending.isEmpty()) {
                return;
            }
            batch = new ArrayList<>(client.pending.values());
            client.pending.clear();
        }

        StringBuilder array = new StringBuilder(batch.size() * 220 + 2);
        array.append('[');
        for (int i = 0; i < batch.size(); i++) {
            if (i > 0) {
                array.append(',');
            }
            array.append(MetricPoint.toJson(batch.get(i)));
        }
        array.append(']');

        String frame = new Json()
                .str("type", "metrics")
                .str("mode", mode.name())
                .num("count", batch.size())
                .num("coalesced", client.coalesced.getAndSet(0L))
                .time("serverTime", Instant.now())
                .raw("metrics", array.toString())
                .end();

        try {
            client.session.sendMessage(new TextMessage(frame));
        } catch (IOException | IllegalStateException e) {
            log.debug("Send to WebSocket session {} failed ({}); dropping it", client.id, e.toString());
            close(client, CloseStatus.SERVER_ERROR);
        } catch (RuntimeException e) {
            // SessionLimitExceededException is the decorator's way of saying the client is too far
            // behind to keep. It extends RuntimeException, and it is a normal outcome here.
            log.warn("WebSocket session {} exceeded its send limits ({}); dropping it",
                    client.id, e.toString());
            close(client, CloseStatus.SESSION_NOT_RELIABLE);
        }
    }

    private void heartbeat() {
        if (clients.isEmpty()) {
            return;
        }
        // A quiet stream and a dead socket look identical to a browser. The heartbeat tells them
        // apart, so the dashboard's indicator can say "live, no new windows" instead of guessing.
        broadcastRaw(new Json()
                .str("type", "heartbeat")
                .str("mode", mode.name())
                .num("sessions", clients.size())
                .time("serverTime", Instant.now())
                .end());
    }

    private void broadcastRaw(String frame) {
        TextMessage message = new TextMessage(frame);
        for (Client client : clients.values()) {
            if (!client.session.isOpen()) {
                unregister(client.id);
                continue;
            }
            try {
                client.session.sendMessage(message);
            } catch (IOException | RuntimeException e) {
                log.debug("Control frame to session {} failed: {}", client.id, e.toString());
                close(client, CloseStatus.SERVER_ERROR);
            }
        }
    }

    private void close(Client client, CloseStatus status) {
        unregister(client.id);
        try {
            client.session.close(status);
        } catch (IOException | RuntimeException e) {
            log.trace("Closing session {} failed: {}", client.id, e.toString());
        }
    }

    /** Stops the ticker and the send pool, and closes every session. */
    @PreDestroy
    public void shutdown() {
        ticker.shutdownNow();
        senders.shutdownNow();
        for (Client client : clients.values()) {
            close(client, CloseStatus.GOING_AWAY);
        }
        clients.clear();
    }

    private static ThreadFactory daemon(String prefix) {
        AtomicLong counter = new AtomicLong();
        return runnable -> {
            Thread t = new Thread(runnable, prefix + '-' + counter.incrementAndGet());
            // Daemon threads: a stuck send must never be the reason the JVM will not exit.
            t.setDaemon(true);
            return t;
        };
    }
}
