package com.analytics.api.support;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Objects;

/**
 * A minimal JSON writer for the flat documents this API pushes over the WebSocket.
 *
 * <h2>Why not Jackson here</h2>
 * Spring MVC serialises the REST responses with the auto-configured Jackson 3 {@code JsonMapper},
 * which is the right tool for that job. The WebSocket path does not go through the message
 * converters, so it needs a {@code String} — and the frames it sends carry the same
 * {@code Metrics} fields the wire contract pins down, including timestamps that must be
 * fixed-width and money that must never round-trip through a {@code double}.
 *
 * <p>Writing those fields by hand is deliberate for the same reason {@code MetricsJson} on the
 * streaming side is hand written:
 * <ul>
 *   <li>{@link BigDecimal#toPlainString()} guarantees the unquoted, non-scientific number the
 *       contract shows. A default mapper can be configured into emitting {@code "62431.55"} as a
 *       string, or into taking a {@code double} detour that produces
 *       {@code 62431.549999999996}.</li>
 *   <li>Timestamps use {@code yyyy-MM-dd'T'HH:mm:ss.SSS'Z'}, always three fractional digits.
 *       {@link DateTimeFormatter#ISO_INSTANT} drops the fraction entirely on a whole second, so a
 *       window boundary at exactly 10:15:00 would serialise into a different shape from every other
 *       window. That is precisely the bug {@code docs/EVENT_SCHEMA.md} calls out.</li>
 * </ul>
 *
 * <p>It also keeps the frame format identical to what the streaming job wrote into Redis, which
 * makes an end-to-end mismatch visible in a byte comparison rather than only in a chart.
 */
public final class Json {

    /** The contract's fixed-width UTC timestamp format. Identical to the streaming job's. */
    public static final DateTimeFormatter TIMESTAMP_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private final StringBuilder sb = new StringBuilder(256);
    private boolean first = true;

    /** Starts a new JSON object. */
    public Json() {
        sb.append('{');
    }

    /**
     * Formats an instant in the contract's fixed-width UTC format.
     *
     * @param instant the instant, never null
     * @return the formatted timestamp
     */
    public static String format(Instant instant) {
        return TIMESTAMP_FORMAT.format(Objects.requireNonNull(instant, "instant must not be null"));
    }

    /**
     * Appends a string field, or a JSON null when the value is null.
     *
     * @param name  the field name
     * @param value the value
     * @return this writer
     */
    public Json str(String name, String value) {
        key(name);
        if (value == null) {
            sb.append("null");
        } else {
            sb.append('"');
            escape(sb, value);
            sb.append('"');
        }
        return this;
    }

    /**
     * Appends a timestamp field in the contract's format, or JSON null.
     *
     * @param name  the field name
     * @param value the instant
     * @return this writer
     */
    public Json time(String name, Instant value) {
        return str(name, value == null ? null : format(value));
    }

    /**
     * Appends an integral number field.
     *
     * @param name  the field name
     * @param value the value
     * @return this writer
     */
    public Json num(String name, long value) {
        key(name);
        sb.append(value);
        return this;
    }

    /**
     * Appends a decimal field as an unquoted, plain (never scientific) JSON number.
     *
     * @param name  the field name
     * @param value the value, may be null
     * @return this writer
     */
    public Json num(String name, BigDecimal value) {
        key(name);
        sb.append(value == null ? "null" : value.toPlainString());
        return this;
    }

    /**
     * Appends a boolean field.
     *
     * @param name  the field name
     * @param value the value
     * @return this writer
     */
    public Json bool(String name, boolean value) {
        key(name);
        sb.append(value);
        return this;
    }

    /**
     * Appends a field whose value is already-encoded JSON (an object or array).
     *
     * @param name the field name
     * @param json the raw JSON text; the caller is responsible for its validity
     * @return this writer
     */
    public Json raw(String name, String json) {
        key(name);
        sb.append(json == null || json.isEmpty() ? "null" : json);
        return this;
    }

    /**
     * Closes the object.
     *
     * @return the encoded JSON
     */
    public String end() {
        return sb.append('}').toString();
    }

    private void key(String name) {
        if (!first) {
            sb.append(',');
        }
        first = false;
        sb.append('"');
        escape(sb, name);
        sb.append("\":");
    }

    /**
     * Escapes a string for inclusion in a JSON string literal.
     *
     * <p>Every value this API writes comes from the contract's closed enumerations, so nothing
     * currently needs escaping. That is the reason it is here: without it, the day a free-text
     * dimension appears, the failure is not an exception but a frame that silently stops being
     * parseable JSON in the browser.
     *
     * @param sb    the buffer to append to
     * @param value the raw text
     */
    public static void escape(StringBuilder sb, String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
    }
}
