package com.analytics.producer;

import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable runtime configuration for the event producer.
 *
 * <p>Resolution order, lowest precedence first: built-in default, then environment variable, then
 * command line flag. Environment variables suit container deployment (docker-compose sets them),
 * while flags suit ad-hoc local runs, and a flag should always be able to override the
 * environment it was launched in.
 *
 * <p>This class is deliberately free of external dependencies so it can be unit tested, and
 * compiled, without Kafka or Jackson on the classpath.
 *
 * @param bootstrapServers Kafka bootstrap servers, e.g. {@code localhost:9092}
 * @param topic            destination topic
 * @param eventsPerSecond  target production rate; must be positive
 * @param durationSeconds  how long to run; zero or negative means run until interrupted
 * @param burst            whether to inject a deliberate anomaly partway through the run
 * @param burstCategory    the category whose volume and revenue spike during the burst
 * @param burstMultiplier  how much more likely the burst category becomes during the burst
 * @param burstStartSecond how many seconds into the run the burst begins
 * @param burstSeconds     how long the burst lasts
 * @param seed             RNG seed, so a run can be reproduced exactly
 */
public record ProducerOptions(
        String bootstrapServers,
        String topic,
        int eventsPerSecond,
        int durationSeconds,
        boolean burst,
        String burstCategory,
        double burstMultiplier,
        int burstStartSecond,
        int burstSeconds,
        long seed) {

    public static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    public static final String DEFAULT_TOPIC = "ecommerce.events";
    public static final int DEFAULT_EVENTS_PER_SECOND = 50;
    public static final double DEFAULT_BURST_MULTIPLIER = 12.0;
    public static final int DEFAULT_BURST_START_SECOND = 30;
    public static final int DEFAULT_BURST_SECONDS = 20;

    /** Validates the option set. */
    public ProducerOptions {
        Objects.requireNonNull(bootstrapServers, "bootstrapServers must not be null");
        Objects.requireNonNull(topic, "topic must not be null");
        Objects.requireNonNull(burstCategory, "burstCategory must not be null");

        if (bootstrapServers.isBlank()) {
            throw new IllegalArgumentException("bootstrapServers must not be blank");
        }
        if (topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (eventsPerSecond <= 0) {
            throw new IllegalArgumentException("eventsPerSecond must be positive, got " + eventsPerSecond);
        }
        if (burst) {
            if (burstMultiplier <= 1.0) {
                throw new IllegalArgumentException(
                        "burstMultiplier must be greater than 1 to be detectable, got " + burstMultiplier);
            }
            if (burstSeconds <= 0) {
                throw new IllegalArgumentException("burstSeconds must be positive, got " + burstSeconds);
            }
            if (burstStartSecond < 0) {
                throw new IllegalArgumentException("burstStartSecond must not be negative, got " + burstStartSecond);
            }
        }
    }

    /**
     * Whether the burst anomaly is active at the given offset into the run.
     *
     * @param elapsedSeconds seconds since the producer started
     * @return true if burst mode is enabled and the offset falls inside the burst interval
     */
    public boolean isBurstActiveAt(long elapsedSeconds) {
        if (!burst) {
            return false;
        }
        return elapsedSeconds >= burstStartSecond
                && elapsedSeconds < (long) burstStartSecond + burstSeconds;
    }

    /**
     * Whether the producer should stop at the given offset into the run.
     *
     * @param elapsedSeconds seconds since the producer started
     * @return true when a duration was configured and has elapsed
     */
    public boolean isFinishedAt(long elapsedSeconds) {
        return durationSeconds > 0 && elapsedSeconds >= durationSeconds;
    }

    /**
     * Parses options from command line arguments and an environment map.
     *
     * @param args command line arguments, e.g. {@code --rate 200 --burst}
     * @param env  the environment, normally {@code System.getenv()}
     * @return the resolved options
     * @throws IllegalArgumentException if a flag is unknown, a value is missing, or a value does
     *                                  not parse
     */
    public static ProducerOptions parse(String[] args, Map<String, String> env) {
        Objects.requireNonNull(args, "args must not be null");
        Objects.requireNonNull(env, "env must not be null");

        String bootstrapServers = envOr(env, "KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS);
        String topic = envOr(env, "KAFKA_TOPIC", DEFAULT_TOPIC);
        int eventsPerSecond = parseInt(envOr(env, "EVENTS_PER_SECOND",
                Integer.toString(DEFAULT_EVENTS_PER_SECOND)), "EVENTS_PER_SECOND");
        int durationSeconds = parseInt(envOr(env, "DURATION_SECONDS", "0"), "DURATION_SECONDS");
        boolean burst = Boolean.parseBoolean(envOr(env, "BURST_ENABLED", "false"));
        String burstCategory = envOr(env, "BURST_CATEGORY", EventGenerator.CATEGORIES[0]);
        double burstMultiplier = parseDouble(envOr(env, "BURST_MULTIPLIER",
                Double.toString(DEFAULT_BURST_MULTIPLIER)), "BURST_MULTIPLIER");
        int burstStartSecond = parseInt(envOr(env, "BURST_START_SECOND",
                Integer.toString(DEFAULT_BURST_START_SECOND)), "BURST_START_SECOND");
        int burstSeconds = parseInt(envOr(env, "BURST_SECONDS",
                Integer.toString(DEFAULT_BURST_SECONDS)), "BURST_SECONDS");
        long seed = Long.parseLong(envOr(env, "RANDOM_SEED", Long.toString(System.currentTimeMillis())));

        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            switch (flag) {
                case "--bootstrap-servers" -> bootstrapServers = value(args, ++i, flag);
                case "--topic" -> topic = value(args, ++i, flag);
                case "--rate" -> eventsPerSecond = parseInt(value(args, ++i, flag), flag);
                case "--duration" -> durationSeconds = parseInt(value(args, ++i, flag), flag);
                case "--burst" -> burst = true;
                case "--burst-category" -> burstCategory = value(args, ++i, flag);
                case "--burst-multiplier" -> burstMultiplier = parseDouble(value(args, ++i, flag), flag);
                case "--burst-start" -> burstStartSecond = parseInt(value(args, ++i, flag), flag);
                case "--burst-seconds" -> burstSeconds = parseInt(value(args, ++i, flag), flag);
                case "--seed" -> seed = parseLong(value(args, ++i, flag), flag);
                default -> throw new IllegalArgumentException(
                        "Unknown argument: '" + flag + "'. " + usage());
            }
        }

        String normalisedCategory = burstCategory.trim().toUpperCase(Locale.ROOT);
        if (burst && !EventGenerator.isKnownCategory(normalisedCategory)) {
            throw new IllegalArgumentException("Unknown burst category '" + burstCategory
                    + "'. Known categories: " + String.join(", ", EventGenerator.CATEGORIES));
        }

        return new ProducerOptions(bootstrapServers, topic, eventsPerSecond, durationSeconds,
                burst, normalisedCategory, burstMultiplier, burstStartSecond, burstSeconds, seed);
    }

    /**
     * Human readable usage text.
     *
     * @return the usage string
     */
    public static String usage() {
        return """
                Usage: java -jar event-producer.jar [options]

                  --bootstrap-servers <host:port>  Kafka bootstrap servers (env KAFKA_BOOTSTRAP_SERVERS)
                  --topic <name>                   Destination topic (env KAFKA_TOPIC)
                  --rate <n>                       Target events per second (env EVENTS_PER_SECOND)
                  --duration <seconds>             Stop after N seconds; 0 runs forever (env DURATION_SECONDS)
                  --burst                          Inject a revenue/volume anomaly (env BURST_ENABLED)
                  --burst-category <CATEGORY>      Category to spike (env BURST_CATEGORY)
                  --burst-multiplier <x>           Spike strength, must be > 1 (env BURST_MULTIPLIER)
                  --burst-start <seconds>          Seconds into the run before the spike (env BURST_START_SECOND)
                  --burst-seconds <seconds>        Spike duration (env BURST_SECONDS)
                  --seed <n>                       RNG seed for reproducible runs (env RANDOM_SEED)
                """;
    }

    private static String envOr(Map<String, String> env, String key, String fallback) {
        String v = env.get(key);
        return (v == null || v.isBlank()) ? fallback : v.trim();
    }

    private static String value(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Flag " + flag + " requires a value");
        }
        return args[index];
    }

    private static int parseInt(String raw, String what) {
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Value for " + what + " is not an integer: '" + raw + "'", e);
        }
    }

    private static long parseLong(String raw, String what) {
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Value for " + what + " is not a long: '" + raw + "'", e);
        }
    }

    private static double parseDouble(String raw, String what) {
        try {
            return Double.parseDouble(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Value for " + what + " is not a number: '" + raw + "'", e);
        }
    }
}
