package com.analytics.api.ws;

import com.analytics.api.config.AnalyticsProperties;
import com.analytics.api.service.BackendUnavailableException;
import com.analytics.api.service.RedisMetricsRepository;
import com.analytics.api.support.MetricKey;
import com.analytics.common.Metrics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Turns "the Spark job wrote a key" into "the dashboard redraws".
 *
 * <h2>The problem</h2>
 * The streaming job does not call this API. It writes {@code SETEX metrics:... } straight into
 * Redis, which is the right design — the API being down must not stop the pipeline — but it means
 * the API has no idea when new data lands. Something has to bridge the two.
 *
 * <h2>Why keyspace notifications rather than a pub/sub channel</h2>
 * Both were on the table. A pub/sub channel is the more robust mechanism: an explicit
 * {@code PUBLISH metrics.updates <json>} next to each {@code SETEX} would carry the value itself,
 * needs no server configuration, and works identically on Redis Cluster.
 *
 * <p>It was rejected because <b>it requires changing the writer</b>. The streaming job's contract,
 * fixed in {@code docs/EVENT_SCHEMA.md}, is that it writes keys; nothing in it says the job knows a
 * reader exists. Adding a publish would put knowledge of the dashboard into the Spark job, give the
 * job a second side effect per batch to keep idempotent, and make the API's liveness a property of
 * a module deployed and versioned separately. The whole reason Redis sits between them is that
 * neither has to know about the other.
 *
 * <p>Keyspace notifications need no cooperation from the writer at all: Redis itself announces
 * {@code __keyevent@0__:set} with the key name as the payload whenever a {@code SETEX} lands. The
 * costs are real and are handled rather than hidden:
 *
 * <ul>
 *   <li><b>They are off by default.</b> Redis ships {@code notify-keyspace-events} empty, and this
 *       project's {@code docker-compose.yml} does not set it. So this class enables what it needs at
 *       startup with {@code CONFIG SET} — <i>adding</i> the {@code E} and {@code $} flags to
 *       whatever is already configured rather than overwriting, because another service may be
 *       relying on flags this one does not care about.</li>
 *   <li><b>{@code CONFIG SET} may be forbidden.</b> Managed Redis offerings routinely disable it.
 *       That is not an error here: the bridge logs it and switches to polling.</li>
 *   <li><b>Pub/Sub is fire and forget.</b> Redis documents it plainly: events delivered while a
 *       subscriber is disconnected are lost, and they are not replayed. So notifications are used
 *       as a <i>hint that something changed</i>, never as the system of record, and a reconciling
 *       scan runs on a timer regardless of mode. The REST endpoints read Redis directly and are
 *       unaffected by any of this.</li>
 *   <li><b>The event carries only the key.</b> The value is fetched with a {@code GET}, which also
 *       means a key that expired between the notification and the fetch simply produces nothing
 *       instead of a fabricated row.</li>
 *   <li><b>Cluster mode is node-local.</b> Redis does not broadcast keyspace events across cluster
 *       nodes, so a clustered deployment would need a subscriber per node. This deployment is a
 *       single node; the limitation is recorded in {@code docs/API.md} rather than discovered
 *       later.</li>
 * </ul>
 *
 * <h2>Self-healing</h2>
 * A watchdog runs on the same timer as the poller. In {@code KEYSPACE} mode, if no notification has
 * arrived for a few intervals, it scans Redis anyway; if that scan finds windows the clients have
 * not seen, notifications are evidently not being delivered and the bridge downgrades itself to
 * {@code POLLING} and tells every client. If the scan finds nothing new, the stream is simply
 * quiet and the mode is left alone. The distinction matters: a dashboard that says "live" while
 * silently receiving nothing is the failure this whole class exists to avoid.
 */
@Component
public class LiveMetricsBridge implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(LiveMetricsBridge.class);

    /** The Redis config parameter that turns notifications on. */
    static final String CONFIG_PARAM = "notify-keyspace-events";

    /**
     * The minimum flags this bridge needs.
     *
     * <p>{@code E} switches on key-event channels; {@code $} covers the string commands, which is
     * the class {@code SET} and {@code SETEX} belong to. {@code K} (key-space channels) is
     * deliberately not requested: it would double the number of published messages for no benefit,
     * since this bridge subscribes to the key-event channel only.
     */
    static final String REQUIRED_FLAGS = "E$";

    private final RedisConnectionFactory connectionFactory;
    private final RedisMetricsRepository repository;
    private final MetricsBroadcaster broadcaster;
    private final AnalyticsProperties properties;

    private final AtomicLong notificationsSeen = new AtomicLong();
    private final AtomicLong lastNotificationAt = new AtomicLong();
    private volatile Instant lastPublishedGeneratedAt = Instant.EPOCH;

    private RedisMessageListenerContainer container;
    private ScheduledExecutorService timer;

    /**
     * Creates the bridge.
     *
     * @param connectionFactory used to issue {@code CONFIG SET} and to back the listener container
     * @param repository        reads keys and values
     * @param broadcaster       the fan-out
     * @param properties        intervals and switches
     */
    public LiveMetricsBridge(RedisConnectionFactory connectionFactory,
                             RedisMetricsRepository repository,
                             MetricsBroadcaster broadcaster,
                             AnalyticsProperties properties) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory, "connectionFactory must not be null");
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.broadcaster = Objects.requireNonNull(broadcaster, "broadcaster must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    /** Chooses a mode and starts the timer. */
    @PostConstruct
    public void start() {
        boolean keyspace = properties.getWebsocket().isKeyspaceNotifications() && subscribe();
        if (keyspace) {
            broadcaster.setMode(MetricsBroadcaster.Mode.KEYSPACE,
                    "Redis keyspace notifications are enabled; updates are pushed as they are written.");
        } else {
            broadcaster.setMode(MetricsBroadcaster.Mode.POLLING,
                    properties.getWebsocket().isKeyspaceNotifications()
                            ? "Redis keyspace notifications are unavailable; falling back to polling every "
                                    + properties.getWebsocket().getPollIntervalMillis() + " ms."
                            : "Keyspace notifications are switched off by configuration; polling every "
                                    + properties.getWebsocket().getPollIntervalMillis() + " ms.");
        }

        long interval = Math.max(250L, properties.getWebsocket().getPollIntervalMillis());
        timer = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread t = new Thread(runnable, "metrics-bridge");
            t.setDaemon(true);
            return t;
        });
        timer.scheduleWithFixedDelay(this::tick, interval, interval, TimeUnit.MILLISECONDS);
    }

    /** Stops the listener container and the timer. */
    @PreDestroy
    public void stop() {
        if (timer != null) {
            timer.shutdownNow();
        }
        if (container != null) {
            try {
                container.stop();
            } finally {
                try {
                    container.destroy();
                } catch (Exception ex) {
                    log.warn("Failed to destroy Redis listener container", ex);
                }
            }
        }
    }

    /**
     * Handles one keyspace notification.
     *
     * <p>The channel is {@code __keyevent@<db>__:set} and the body is the key name.
     *
     * @param message the notification
     * @param pattern the pattern it matched
     */
    @Override
    public void onMessage(Message message, byte[] pattern) {
        notificationsSeen.incrementAndGet();
        lastNotificationAt.set(System.currentTimeMillis());

        String key = new String(message.getBody(), StandardCharsets.UTF_8);
        if (MetricKey.parse(key).isEmpty()) {
            return;   // stream:progress:*, or somebody else's key in the same database
        }
        try {
            Optional<Metrics> metrics = repository.get(key);
            metrics.ifPresent(m -> {
                broadcaster.publish(m);
                advance(m);
            });
        } catch (BackendUnavailableException e) {
            log.debug("Could not read {} after its notification: {}", key, e.getMessage());
        }
    }

    /**
     * @return how many keyspace notifications have been processed
     */
    public long notificationsSeen() {
        return notificationsSeen.get();
    }

    private boolean subscribe() {
        if (!enableNotifications()) {
            return false;
        }
        String channel = "__keyevent@" + properties.getWebsocket().getRedisDatabase() + "__:set";
        try {
            RedisMessageListenerContainer c = new RedisMessageListenerContainer();
            c.setConnectionFactory(connectionFactory);
            c.afterPropertiesSet();
            c.addMessageListener(this, new PatternTopic(channel));
            c.start();
            this.container = c;
            log.info("Subscribed to {} for live metric pushes", channel);
            return true;
        } catch (DataAccessException | IllegalStateException e) {
            log.warn("Could not subscribe to {}: {}", channel, e.getMessage());
            return false;
        }
    }

    private boolean enableNotifications() {
        try (RedisConnection connection = connectionFactory.getConnection()) {
            Properties current = connection.serverCommands().getConfig(CONFIG_PARAM);
            String existing = current == null ? "" : current.getProperty(CONFIG_PARAM, "");
            String merged = mergeFlags(existing, REQUIRED_FLAGS);
            if (!merged.equals(existing)) {
                connection.serverCommands().setConfig(CONFIG_PARAM, merged);
                log.info("Set Redis {} from '{}' to '{}' so key-event notifications are delivered. "
                                + "This is a runtime change and does not survive a Redis restart; set it "
                                + "in redis.conf for a permanent deployment.",
                        CONFIG_PARAM, existing, merged);
            } else {
                log.info("Redis {} is already '{}'", CONFIG_PARAM, existing);
            }
            return true;
        } catch (RuntimeException e) {
            // Broad on purpose, and not `DataAccessException | RuntimeException` — that does not
            // compile, since the former is a subclass of the latter. CONFIG SET can fail as a
            // DataAccessException (server refused), an UnsupportedOperationException (the driver
            // does not expose it) or a connection failure, and none of them should stop startup.
            log.warn("Could not enable Redis keyspace notifications ({}). This is expected on a "
                            + "managed Redis where CONFIG is disabled. Falling back to polling.",
                    e.getMessage());
            return false;
        }
    }

    /**
     * Adds the flags this bridge needs to whatever is already configured.
     *
     * <p>Never replaces: another consumer may depend on flags this service does not use, and
     * silently turning off somebody else's notifications is a spectacularly hard bug to find.
     * {@code A} already implies {@code $}, so it is honoured rather than duplicated.
     *
     * @param existing the current value of {@code notify-keyspace-events}
     * @param required the flags to guarantee
     * @return the merged flag string
     */
    static String mergeFlags(String existing, String required) {
        String base = existing == null ? "" : existing.trim();
        StringBuilder sb = new StringBuilder(base);
        boolean hasA = base.indexOf('A') >= 0;
        for (int i = 0; i < required.length(); i++) {
            char flag = required.charAt(i);
            if (base.indexOf(flag) >= 0) {
                continue;
            }
            // 'A' is an alias for the type classes g$lshztdxea, so it already covers '$'.
            if (hasA && flag == '$') {
                continue;
            }
            sb.append(flag);
        }
        return sb.toString();
    }

    private void tick() {
        try {
            if (broadcaster.mode() == MetricsBroadcaster.Mode.KEYSPACE) {
                watchdog();
            } else {
                poll(true);
            }
        } catch (BackendUnavailableException e) {
            broadcaster.setMode(MetricsBroadcaster.Mode.UNAVAILABLE,
                    "Redis is unreachable: " + e.getMessage());
        } catch (RuntimeException e) {
            log.warn("Live metrics bridge tick failed: {}", e.toString());
        }
    }

    private void watchdog() {
        long quietFor = System.currentTimeMillis() - lastNotificationAt.get();
        long threshold = Math.max(15_000L, 5L * properties.getWebsocket().getPollIntervalMillis());
        if (lastNotificationAt.get() != 0L && quietFor < threshold) {
            return;   // notifications are flowing
        }
        int published = poll(false);
        if (published > 0) {
            broadcaster.setMode(MetricsBroadcaster.Mode.POLLING,
                    "No keyspace notification arrived for " + (quietFor / 1000)
                            + "s but Redis has new windows, so notifications are not being delivered. "
                            + "Switched to polling.");
        }
    }

    /**
     * Publishes every window written since the last publish.
     *
     * @param quiet true to suppress the "recovered" mode message
     * @return how many aggregates were published
     */
    private int poll(boolean quiet) {
        Instant from = Instant.now().minus(
                Duration.ofMinutes(properties.getMetrics().getDefaultLookbackMinutes()));
        RedisMetricsRepository.ScanResult scan = repository.scan(null, null, from);
        List<Metrics> fresh = scan.metrics().stream()
                // generatedAt, not windowStart: an open window is rewritten many times as it fills,
                // and a filter on windowStart would publish it only once and then go silent.
                .filter(m -> m.generatedAt().isAfter(lastPublishedGeneratedAt))
                .toList();

        // Published in both modes. In KEYSPACE mode this is the reconciling read that covers the
        // events Redis pub/sub dropped while nobody was subscribed; in POLLING mode it is the only
        // source. Either way the frames are idempotent snapshots, so a re-send costs a redraw.
        broadcaster.publishAll(fresh);
        for (Metrics m : fresh) {
            advance(m);
        }
        if (quiet && broadcaster.mode() == MetricsBroadcaster.Mode.UNAVAILABLE) {
            broadcaster.setMode(MetricsBroadcaster.Mode.POLLING, "Redis is answering again.");
        }
        return fresh.size();
    }

    private void advance(Metrics m) {
        if (m.generatedAt().isAfter(lastPublishedGeneratedAt)) {
            lastPublishedGeneratedAt = m.generatedAt();
        }
    }
}
