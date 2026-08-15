package com.analytics.api.support;

import com.analytics.common.Metrics;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Reads the {@code Metrics} JSON documented in {@code docs/EVENT_SCHEMA.md} back into a
 * {@link Metrics} record.
 *
 * <h2>Why this is hand written</h2>
 * This is the mirror of {@code streaming-job}'s {@code MetricsJson}, which is hand written because
 * Spark brings Jackson 2 and this module runs on Jackson 3. Neither side can share a binding, so
 * the document is the contract and each side implements it. Doing the same here has three
 * concrete benefits over pointing a general-purpose mapper at the string:
 *
 * <ul>
 *   <li><b>{@code totalRevenue} never touches a {@code double}.</b> The raw number token is handed
 *       straight to {@code new BigDecimal(String)}. A mapper left on defaults binds a JSON number
 *       to {@code double} first and only then widens, which is exactly how
 *       {@code 62431.55} becomes {@code 62431.549999999996} and how a revenue total stops
 *       reconciling.</li>
 *   <li><b>Unknown fields are ignored, missing fields are fatal.</b> The contract's compatibility
 *       rules require both: adding an optional field must not break a reader, and a payload missing
 *       a required field must be rejected rather than defaulted to zero — a fabricated zero on a
 *       revenue dashboard is worse than an error.</li>
 *   <li><b>No annotations on {@code common}.</b> The whole reason {@code Metrics} is annotation
 *       free is that annotating it would drag one Jackson version onto both classpaths.</li>
 * </ul>
 *
 * <p>The parser handles the flat, scalar-only object the contract defines. Nested objects and
 * arrays are skipped rather than parsed, so an added structured field is ignored instead of
 * throwing.
 */
public final class MetricsCodec {

    private MetricsCodec() {
    }

    /**
     * Thrown when a Redis value is not a valid {@code Metrics} document.
     *
     * <p>Distinct from a runtime failure on purpose: a malformed value is a contract problem to be
     * logged and skipped, not an outage.
     */
    public static final class MalformedMetricsException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        /**
         * Creates the exception.
         *
         * @param message what was wrong
         */
        public MalformedMetricsException(String message) {
            super(message);
        }

        /**
         * Creates the exception.
         *
         * @param message what was wrong
         * @param cause   the underlying failure
         */
        public MalformedMetricsException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * Parses one cached aggregate.
     *
     * @param json the Redis value written by the streaming job
     * @return the aggregate
     * @throws MalformedMetricsException if the document is not parseable or is missing a required
     *                                   field, or if it violates {@link Metrics}'s own invariants
     */
    public static Metrics parse(String json) {
        Objects.requireNonNull(json, "json must not be null");
        Map<String, Object> fields = parseFlatObject(json);
        try {
            return new Metrics(
                    instant(fields, "windowStart"),
                    instant(fields, "windowEnd"),
                    string(fields, "dimension"),
                    string(fields, "dimensionValue"),
                    integral(fields, "eventCount"),
                    integral(fields, "orderCount"),
                    decimal(fields, "totalRevenue"),
                    integral(fields, "uniqueUsers"),
                    bool(fields, "anomaly"),
                    instant(fields, "generatedAt"));
        } catch (IllegalArgumentException | NullPointerException e) {
            // Metrics' compact constructor enforces the contract's invariants (windowEnd after
            // windowStart, orderCount <= eventCount, no negatives). A violation is a malformed
            // document, not a bug here, so it is reported as such.
            throw new MalformedMetricsException("Not a valid Metrics document: " + e.getMessage(), e);
        }
    }

    /**
     * Encodes an aggregate exactly as the streaming job wrote it.
     *
     * <p>Byte-for-byte identical to {@code MetricsJson.toJson}, which is what makes the WebSocket
     * frame and the Redis value comparable, and what
     * {@code MetricsCodecTest#matchesTheContractExample} asserts against the example in
     * {@code docs/EVENT_SCHEMA.md}.
     *
     * @param metrics the aggregate
     * @return its JSON encoding
     */
    public static String toJson(Metrics metrics) {
        Objects.requireNonNull(metrics, "metrics must not be null");
        return new Json()
                .time("windowStart", metrics.windowStart())
                .time("windowEnd", metrics.windowEnd())
                .str("dimension", metrics.dimension())
                .str("dimensionValue", metrics.dimensionValue())
                .num("eventCount", metrics.eventCount())
                .num("orderCount", metrics.orderCount())
                .num("totalRevenue", metrics.totalRevenue())
                .num("uniqueUsers", metrics.uniqueUsers())
                .bool("anomaly", metrics.anomaly())
                .time("generatedAt", metrics.generatedAt())
                .end();
    }

    // ---------------------------------------------------------------- typed field access

    private static String string(Map<String, Object> fields, String name) {
        Object v = required(fields, name);
        if (!(v instanceof String s)) {
            throw new MalformedMetricsException("Field '" + name + "' must be a string, got " + v);
        }
        return s;
    }

    private static Instant instant(Map<String, Object> fields, String name) {
        String raw = string(fields, name);
        try {
            // The contract mandates yyyy-MM-dd'T'HH:mm:ss.SSS'Z'. Instant.parse accepts that and
            // also the variable-width ISO-8601 forms, so a producer that drifts to ISO_INSTANT is
            // read correctly rather than failing at 2 a.m. Writing is still strictly fixed width.
            return Instant.parse(raw);
        } catch (DateTimeParseException e) {
            throw new MalformedMetricsException("Field '" + name + "' is not an ISO-8601 instant: " + raw, e);
        }
    }

    private static long integral(Map<String, Object> fields, String name) {
        Object v = required(fields, name);
        if (!(v instanceof RawNumber n)) {
            throw new MalformedMetricsException("Field '" + name + "' must be a number, got " + v);
        }
        try {
            return new BigDecimal(n.text()).longValueExact();
        } catch (ArithmeticException | NumberFormatException e) {
            throw new MalformedMetricsException("Field '" + name + "' is not an integer: " + n.text(), e);
        }
    }

    private static BigDecimal decimal(Map<String, Object> fields, String name) {
        Object v = required(fields, name);
        if (!(v instanceof RawNumber n)) {
            throw new MalformedMetricsException("Field '" + name + "' must be a number, got " + v);
        }
        try {
            // Straight from the token text. No double anywhere on this path.
            return new BigDecimal(n.text());
        } catch (NumberFormatException e) {
            throw new MalformedMetricsException("Field '" + name + "' is not a decimal: " + n.text(), e);
        }
    }

    private static boolean bool(Map<String, Object> fields, String name) {
        Object v = required(fields, name);
        if (!(v instanceof Boolean b)) {
            throw new MalformedMetricsException("Field '" + name + "' must be a boolean, got " + v);
        }
        return b;
    }

    private static Object required(Map<String, Object> fields, String name) {
        Object v = fields.get(name);
        if (v == null) {
            throw new MalformedMetricsException("Required field '" + name + "' is missing or null");
        }
        return v;
    }

    // ---------------------------------------------------------------- the parser

    /** A JSON number kept as its original token text, so no precision is lost before binding. */
    private record RawNumber(String text) {
        @Override
        public String toString() {
            return text;
        }
    }

    /**
     * Parses a flat JSON object into name to value, where a value is a {@code String},
     * {@code Boolean}, {@code RawNumber} or null.
     *
     * <p>Nested objects and arrays are consumed and discarded: the contract says unknown fields
     * must be ignored, and an unknown field may well be structured.
     *
     * @param json the document
     * @return the field map, in document order
     */
    private static Map<String, Object> parseFlatObject(String json) {
        Cursor c = new Cursor(json);
        Map<String, Object> out = new LinkedHashMap<>();
        c.skipWhitespace();
        c.expect('{');
        c.skipWhitespace();
        if (c.peek() == '}') {
            c.next();
            return out;
        }
        while (true) {
            c.skipWhitespace();
            String name = c.readString();
            c.skipWhitespace();
            c.expect(':');
            c.skipWhitespace();
            out.put(name, c.readValue());
            c.skipWhitespace();
            char ch = c.next();
            if (ch == ',') {
                continue;
            }
            if (ch == '}') {
                return out;
            }
            throw new MalformedMetricsException("Expected ',' or '}' at offset " + (c.pos - 1));
        }
    }

    /** A tiny character cursor over the document. */
    private static final class Cursor {

        private final String s;
        private int pos;

        Cursor(String s) {
            this.s = s;
        }

        void skipWhitespace() {
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                    pos++;
                } else {
                    return;
                }
            }
        }

        char peek() {
            if (pos >= s.length()) {
                throw new MalformedMetricsException("Unexpected end of JSON at offset " + pos);
            }
            return s.charAt(pos);
        }

        char next() {
            char c = peek();
            pos++;
            return c;
        }

        void expect(char expected) {
            char c = next();
            if (c != expected) {
                throw new MalformedMetricsException(
                        "Expected '" + expected + "' but found '" + c + "' at offset " + (pos - 1));
            }
        }

        Object readValue() {
            char c = peek();
            switch (c) {
                case '"':
                    return readString();
                case 't':
                    expectLiteral("true");
                    return Boolean.TRUE;
                case 'f':
                    expectLiteral("false");
                    return Boolean.FALSE;
                case 'n':
                    expectLiteral("null");
                    return null;
                case '{':
                    skipStructure('{', '}');
                    return null;
                case '[':
                    skipStructure('[', ']');
                    return null;
                default:
                    return readNumber();
            }
        }

        private void expectLiteral(String literal) {
            if (!s.startsWith(literal, pos)) {
                throw new MalformedMetricsException("Expected '" + literal + "' at offset " + pos);
            }
            pos += literal.length();
        }

        /** Consumes a nested structure without interpreting it, respecting strings inside it. */
        private void skipStructure(char open, char close) {
            int depth = 0;
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if (c == '"') {
                    readString();
                    continue;
                }
                pos++;
                if (c == open) {
                    depth++;
                } else if (c == close) {
                    depth--;
                    if (depth == 0) {
                        return;
                    }
                }
            }
            throw new MalformedMetricsException("Unterminated '" + open + "' in JSON");
        }

        String readString() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (true) {
                char c = next();
                if (c == '"') {
                    return sb.toString();
                }
                if (c != '\\') {
                    sb.append(c);
                    continue;
                }
                char esc = next();
                switch (esc) {
                    case '"' -> sb.append('"');
                    case '\\' -> sb.append('\\');
                    case '/' -> sb.append('/');
                    case 'b' -> sb.append('\b');
                    case 'f' -> sb.append('\f');
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    case 't' -> sb.append('\t');
                    case 'u' -> {
                        if (pos + 4 > s.length()) {
                            throw new MalformedMetricsException("Truncated \\u escape at offset " + pos);
                        }
                        String hex = s.substring(pos, pos + 4);
                        pos += 4;
                        try {
                            sb.append((char) Integer.parseInt(hex, 16));
                        } catch (NumberFormatException e) {
                            throw new MalformedMetricsException("Bad \\u escape '" + hex + "'", e);
                        }
                    }
                    default -> throw new MalformedMetricsException("Unknown escape '\\" + esc + "'");
                }
            }
        }

        RawNumber readNumber() {
            int start = pos;
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if ((c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E') {
                    pos++;
                } else {
                    break;
                }
            }
            if (start == pos) {
                throw new MalformedMetricsException(
                        "Expected a value at offset " + pos + " but found '" + s.charAt(pos) + "'");
            }
            return new RawNumber(s.substring(start, pos));
        }
    }
}
