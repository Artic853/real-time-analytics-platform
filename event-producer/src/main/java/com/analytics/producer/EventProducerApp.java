package com.analytics.producer;

import com.analytics.common.OrderEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Entry point for the synthetic event producer.
 *
 * <p>Publishes {@link OrderEvent}s to Kafka at a configurable rate, optionally injecting a
 * deliberate anomaly so the downstream Spark anomaly detector has a real signal to find.
 *
 * @see ProducerOptions for configuration
 * @see EventGenerator for the statistical shape of the data
 */
public final class EventProducerApp {

    private static final Logger log = LoggerFactory.getLogger(EventProducerApp.class);

    /** How often to log a progress line. */
    private static final Duration REPORT_INTERVAL = Duration.ofSeconds(10);

    private EventProducerApp() {
    }

    /**
     * Runs the producer until the configured duration elapses or the JVM is asked to stop.
     *
     * @param args command line arguments; see {@link ProducerOptions#usage()}
     */
    public static void main(String[] args) {
        for (String arg : args) {
            if ("--help".equals(arg) || "-h".equals(arg)) {
                System.out.println(ProducerOptions.usage());
                return;
            }
        }

        ProducerOptions options;
        try {
            options = ProducerOptions.parse(args, System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println("Configuration error: " + e.getMessage());
            System.err.println();
            System.err.println(ProducerOptions.usage());
            System.exit(2);
            return;
        }

        log.info("Starting event producer: topic={} bootstrap={} rate={}/s duration={}s burst={} seed={}",
                options.topic(), options.bootstrapServers(), options.eventsPerSecond(),
                options.durationSeconds(), options.burst(), options.seed());
        if (options.burst()) {
            log.info("Burst anomaly armed: category={} multiplier={}x window=[{}s, {}s)",
                    options.burstCategory(), options.burstMultiplier(),
                    options.burstStartSecond(), options.burstStartSecond() + options.burstSeconds());
        }

        try (Producer<String, String> producer = new KafkaProducer<>(producerProperties(options))) {
            run(producer, options);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Producer interrupted, exiting");
        }
    }

    /**
     * Builds the Kafka producer configuration.
     *
     * <p>The durability settings are deliberate and worth stating explicitly:
     * <ul>
     *   <li>{@code enable.idempotence=true} makes retries safe. Without it, a retry after a
     *       transient network failure can silently duplicate a record, which corrupts every
     *       downstream revenue aggregate.</li>
     *   <li>{@code acks=all} waits for the full in-sync replica set, so an acknowledged event
     *       survives a broker loss. Idempotence requires this anyway.</li>
     *   <li>{@code max.in.flight.requests.per.connection=5} is the highest value that still
     *       preserves ordering when idempotence is on.</li>
     * </ul>
     *
     * @param options the resolved options
     * @return Kafka producer properties
     */
    static Properties producerProperties(ProducerOptions options) {
        Properties props = new Properties();
        props.put(org.apache.kafka.clients.producer.ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                options.bootstrapServers());
        props.put(org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.put(org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());

        props.put(org.apache.kafka.clients.producer.ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG, "all");
        props.put(org.apache.kafka.clients.producer.ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(org.apache.kafka.clients.producer.ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(org.apache.kafka.clients.producer.ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);

        // Throughput: batch a little and compress. lz4 gives a good ratio at low CPU cost.
        props.put(org.apache.kafka.clients.producer.ProducerConfig.LINGER_MS_CONFIG, 20);
        props.put(org.apache.kafka.clients.producer.ProducerConfig.BATCH_SIZE_CONFIG, 32 * 1024);
        props.put(org.apache.kafka.clients.producer.ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        props.put(org.apache.kafka.clients.producer.ProducerConfig.CLIENT_ID_CONFIG, "synthetic-event-producer");

        return props;
    }

    /**
     * The production loop. Extracted from {@link #main(String[])} so integration tests can drive
     * it with a producer of their choosing.
     *
     * @param producer the Kafka producer to publish through
     * @param options  the resolved options
     * @throws InterruptedException if the thread is interrupted while pacing
     */
    static void run(Producer<String, String> producer, ProducerOptions options) throws InterruptedException {
        EventGenerator generator = new EventGenerator(options.seed());
        OrderEventJson json = new OrderEventJson();

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicLong sent = new AtomicLong();
        AtomicLong failed = new AtomicLong();
        CountDownLatch stopped = new CountDownLatch(1);

        // Clean shutdown: stop the loop, then let the try-with-resources close() flush in-flight
        // records. Without the latch, the JVM can exit while the flush is still running and drop
        // buffered events.
        Thread shutdownHook = new Thread(() -> {
            log.info("Shutdown signal received, draining...");
            running.set(false);
            try {
                if (!stopped.await(30, java.util.concurrent.TimeUnit.SECONDS)) {
                    log.warn("Producer loop did not stop within 30s");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "producer-shutdown");
        Runtime.getRuntime().addShutdownHook(shutdownHook);

        Instant startedAt = Instant.now();
        // Nanosecond pacing budget per event. Using nanos avoids the drift that accumulates when
        // you sleep a rounded number of milliseconds per event.
        long nanosPerEvent = 1_000_000_000L / options.eventsPerSecond();
        long nextEventAt = System.nanoTime();
        long lastReportAt = System.nanoTime();
        boolean wasBursting = false;

        try {
            while (running.get()) {
                long elapsedSeconds = Duration.between(startedAt, Instant.now()).toSeconds();
                if (options.isFinishedAt(elapsedSeconds)) {
                    log.info("Configured duration of {}s reached", options.durationSeconds());
                    break;
                }

                boolean bursting = options.isBurstActiveAt(elapsedSeconds);
                if (bursting != wasBursting) {
                    log.warn("{} burst anomaly on category {}",
                            bursting ? "ENTERING" : "LEAVING", options.burstCategory());
                    wasBursting = bursting;
                }

                OrderEvent event = generator.next(
                        Instant.now(),
                        bursting ? options.burstCategory() : null,
                        options.burstMultiplier());

                producer.send(
                        new ProducerRecord<>(options.topic(), event.partitionKey(), json.toJson(event)),
                        (metadata, exception) -> {
                            if (exception != null) {
                                failed.incrementAndGet();
                                log.error("Failed to deliver event", exception);
                            } else {
                                sent.incrementAndGet();
                            }
                        });

                if (System.nanoTime() - lastReportAt >= REPORT_INTERVAL.toNanos()) {
                    log.info("Progress: elapsed={}s sent={} failed={} bursting={}",
                            elapsedSeconds, sent.get(), failed.get(), bursting);
                    lastReportAt = System.nanoTime();
                }

                nextEventAt += nanosPerEvent;
                long sleepNanos = nextEventAt - System.nanoTime();
                if (sleepNanos > 0) {
                    Thread.sleep(sleepNanos / 1_000_000L, (int) (sleepNanos % 1_000_000L));
                } else if (sleepNanos < -Duration.ofSeconds(1).toNanos()) {
                    // We are more than a second behind schedule; the configured rate is not
                    // achievable. Resync rather than trying to catch up in an unbounded burst.
                    nextEventAt = System.nanoTime();
                }
            }
        } finally {
            running.set(false);
            producer.flush();
            stopped.countDown();
            log.info("Producer stopped. sent={} failed={}", sent.get(), failed.get());
            try {
                Runtime.getRuntime().removeShutdownHook(shutdownHook);
            } catch (IllegalStateException e) {
                // Already shutting down; nothing to do.
            }
        }
    }
}
