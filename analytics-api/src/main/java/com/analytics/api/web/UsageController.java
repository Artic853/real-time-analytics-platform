package com.analytics.api.web;

import com.analytics.api.model.Responses;
import com.analytics.api.support.Json;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * The visitor counter from the shared design spec, backed by Redis.
 *
 * <h2>Every number here is real</h2>
 * The spec is explicit: the counter starts at zero and counts real visits, with no seed and no
 * baseline offset. This implementation holds to that, and when it cannot it says so rather than
 * inventing a figure — {@link Responses.Usage#available()} goes false and the dashboard hides the
 * badge instead of rendering a placeholder.
 *
 * <h2>Why Redis rather than the spec's SQLite</h2>
 * The spec ships {@code usage.py}, a FastAPI router over SQLite. This service is Spring Boot, so
 * the storage had to be chosen rather than copied. Redis is already a required dependency of this
 * application, which means no new dependency, no file to mount, and no second thing that can be
 * missing at deploy time. The semantics are preserved exactly:
 *
 * <ul>
 *   <li><b>Unique visitors</b> is a Redis set of visitor ids, so a repeat visitor is counted once
 *       ever — the same thing the spec's {@code UNIQUE(visitor_id, day)} index plus
 *       {@code COUNT(DISTINCT visitor_id)} produces. A HyperLogLog would be cheaper and is the
 *       usual reach here; it is deliberately not used, because it is <i>approximate</i>, and an
 *       approximate visitor count on a page whose stated rule is "never fabricate a number" is a
 *       fabricated number with extra steps.</li>
 *   <li><b>Total visits</b> is an integer incremented once per visit per UTC day per visitor,
 *       matching the spec's one-row-per-(visitor, day) behaviour.</li>
 *   <li><b>Since</b> is written once, on the first visit, and never overwritten.</li>
 * </ul>
 *
 * <p>Persistence is whatever the Redis deployment provides. This project's compose file runs Redis
 * with {@code appendonly yes}, so the counter survives a restart; on an ephemeral host it resets,
 * and the spec says to document that rather than paper over it.
 *
 * <h2>Why the counter cannot take the API down</h2>
 * Every method swallows Redis failures and returns {@code available: false}. A dashboard whose
 * analytics endpoints work perfectly must not show an error because a vanity counter could not be
 * written.
 */
@RestController
@RequestMapping(path = "/api/usage", produces = MediaType.APPLICATION_JSON_VALUE)
public class UsageController {

    private static final Logger log = LoggerFactory.getLogger(UsageController.class);

    private static final String KEY_VISITORS = "usage:visitors";
    private static final String KEY_TOTAL = "usage:visits:total";
    private static final String KEY_SINCE = "usage:since";
    private static final String KEY_EVENTS = "usage:events";
    private static final String KEY_SEEN_PREFIX = "usage:seen:";

    /** Cap on how long an id or event name may be, so the key space cannot be grown by a caller. */
    private static final int MAX_ID_LENGTH = 64;

    private final StringRedisTemplate redis;

    /**
     * Creates the controller.
     *
     * @param redis the shared Redis template
     */
    public UsageController(StringRedisTemplate redis) {
        this.redis = Objects.requireNonNull(redis, "redis must not be null");
    }

    /**
     * The payload of a visit.
     *
     * @param visitor_id a client-generated id stored in the browser's localStorage
     */
    public record VisitRequest(String visitor_id) {
    }

    /**
     * The payload of a feature-use event.
     *
     * @param name       the event name
     * @param visitor_id the visitor, optional
     */
    public record EventRequest(String name, String visitor_id) {
    }

    /**
     * Current counts.
     *
     * @return the counts, or {@code available: false} when Redis is unreachable
     */
    @GetMapping
    public Responses.Usage usage() {
        return read();
    }

    /**
     * Records one visit and returns the updated counts.
     *
     * @param request the visitor id
     * @return the counts, or {@code available: false} when Redis is unreachable
     */
    @PostMapping("/visit")
    public Responses.Usage visit(@RequestBody(required = false) VisitRequest request) {
        String visitor = sanitise(request == null ? null : request.visitor_id());
        if (visitor == null) {
            return read();
        }
        try {
            redis.opsForSet().add(KEY_VISITORS, visitor);
            // One increment per visitor per UTC day, which is exactly what the spec's unique index
            // on (visitor_id, day) enforces. setIfAbsent returns false when the marker already
            // exists, so a refresh loop cannot inflate the total.
            String seenKey = KEY_SEEN_PREFIX + today() + ':' + visitor;
            Boolean firstToday = redis.opsForValue().setIfAbsent(seenKey, "1", java.time.Duration.ofDays(2));
            if (Boolean.TRUE.equals(firstToday)) {
                redis.opsForValue().increment(KEY_TOTAL);
            }
            redis.opsForValue().setIfAbsent(KEY_SINCE, Json.format(Instant.now()));
        } catch (DataAccessException e) {
            log.debug("Usage counter unavailable: {}", e.getMessage());
            return unavailable();
        }
        return read();
    }

    /**
     * Records one feature-use event.
     *
     * @param request the event name
     * @return the counts, or {@code available: false} when Redis is unreachable
     */
    @PostMapping("/event")
    public Responses.Usage event(@RequestBody(required = false) EventRequest request) {
        String name = sanitise(request == null ? null : request.name());
        if (name == null) {
            return read();
        }
        try {
            redis.opsForHash().increment(KEY_EVENTS, name, 1L);
        } catch (DataAccessException e) {
            log.debug("Usage counter unavailable: {}", e.getMessage());
            return unavailable();
        }
        return read();
    }

    private Responses.Usage read() {
        try {
            Long unique = redis.opsForSet().size(KEY_VISITORS);
            String total = redis.opsForValue().get(KEY_TOTAL);
            String since = redis.opsForValue().get(KEY_SINCE);
            Map<String, Long> events = new LinkedHashMap<>();
            for (Map.Entry<Object, Object> e : redis.<Object, Object>opsForHash().entries(KEY_EVENTS).entrySet()) {
                try {
                    events.put(String.valueOf(e.getKey()), Long.parseLong(String.valueOf(e.getValue())));
                } catch (NumberFormatException ignored) {
                    // A value somebody else wrote into this hash. Skipped, never guessed at.
                }
            }
            return new Responses.Usage(
                    unique == null ? 0L : unique,
                    total == null ? 0L : Long.parseLong(total),
                    since,
                    events,
                    true);
        } catch (DataAccessException | NumberFormatException e) {
            log.debug("Usage counter unavailable: {}", e.getMessage());
            return unavailable();
        }
    }

    private static Responses.Usage unavailable() {
        // Nulls, not zeros. Zero is a real and different answer, and the client hides the badge on
        // available:false rather than printing a number nobody measured.
        return new Responses.Usage(null, null, null, Map.of(), false);
    }

    private static String today() {
        return java.time.LocalDate.ofInstant(Instant.now(), java.time.ZoneOffset.UTC).toString();
    }

    private static String sanitise(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty() || trimmed.length() > MAX_ID_LENGTH) {
            return null;
        }
        // Ids come from crypto.randomUUID() and event names from this repo's own code. Anything
        // else is refused rather than written into a key, so a caller cannot shape the key space.
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            boolean ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
                    || c == '-' || c == '_' || c == '.';
            if (!ok) {
                return null;
            }
        }
        return trimmed;
    }
}
