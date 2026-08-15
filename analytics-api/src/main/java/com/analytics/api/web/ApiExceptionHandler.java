package com.analytics.api.web;

import com.analytics.api.model.DataStatus;
import com.analytics.api.model.Responses;
import com.analytics.api.service.BackendUnavailableException;
import com.analytics.api.service.HotMetricsService;
import com.analytics.api.support.Json;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.beans.TypeMismatchException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.Instant;

/**
 * Turns every failure into a documented JSON body.
 *
 * <h2>Why there are no stack traces here</h2>
 * The default Spring error page for an unhandled exception is an HTML or JSON blob containing the
 * exception class and, depending on configuration, the trace. On a public dashboard that is two
 * problems at once: it tells a visitor nothing they can act on, and it tells an attacker the
 * framework versions, package layout and driver internals of the service. Every handler below
 * returns the same {@link Responses.ApiError} shape — a status, a sentence, a stable error code —
 * and the detail goes to the log where an operator can see it.
 *
 * <h2>Status codes</h2>
 * <ul>
 *   <li><b>400</b> for a question this system cannot answer: an unknown dimension, both filters at
 *       once, an out-of-range window. The caller can fix these.</li>
 *   <li><b>503</b> for a backend that is down. Explicitly not 500: nothing here is broken, an
 *       upstream is unavailable, and 503 is the code a load balancer and a retrying client both
 *       already understand.</li>
 *   <li><b>500</b> only for genuinely unexpected failures, which are logged in full at error
 *       level.</li>
 * </ul>
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    /**
     * A backing store could not answer.
     *
     * @param e       the failure
     * @param request the request, for the path
     * @return 503 with an honest body
     */
    @ExceptionHandler(BackendUnavailableException.class)
    public ResponseEntity<Responses.ApiError> backendUnavailable(BackendUnavailableException e,
                                                                HttpServletRequest request) {
        log.warn("{} is unavailable for {}: {}", e.backend(), request.getRequestURI(), e.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(new Responses.ApiError(
                        DataStatus.UNAVAILABLE,
                        e.getMessage(),
                        e.backend() + "_unavailable",
                        request.getRequestURI(),
                        Json.format(Instant.now())));
    }

    /**
     * A question this system cannot answer.
     *
     * @param e       the failure
     * @param request the request
     * @return 400 with an explanation
     */
    @ExceptionHandler(HotMetricsService.UnsupportedQueryException.class)
    public ResponseEntity<Responses.ApiError> unsupported(HotMetricsService.UnsupportedQueryException e,
                                                         HttpServletRequest request) {
        return ResponseEntity.badRequest().body(new Responses.ApiError(
                DataStatus.UNAVAILABLE, e.getMessage(), "unsupported_query",
                request.getRequestURI(), Json.format(Instant.now())));
    }

    /**
     * A parameter outside its allowed range.
     *
     * @param e       the failure
     * @param request the request
     * @return 400 with an explanation
     */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Responses.ApiError> badParameter(IllegalArgumentException e,
                                                          HttpServletRequest request) {
        return ResponseEntity.badRequest().body(new Responses.ApiError(
                DataStatus.UNAVAILABLE, e.getMessage(), "invalid_parameter",
                request.getRequestURI(), Json.format(Instant.now())));
    }

    /**
     * A parameter that could not be converted, e.g. {@code ?hours=soon}.
     *
     * @param e       the failure
     * @param request the request
     * @return 400 with an explanation
     */
    // TypeMismatchException (spring-beans) rather than MethodArgumentTypeMismatchException
    // (spring-web): the latter is the subclass Spring MVC actually throws, but it has been moved
    // between packages across major versions, while its parent has sat in org.springframework.beans
    // untouched. Handling the parent catches the subclass and does not break on an upgrade.
    @ExceptionHandler(TypeMismatchException.class)
    public ResponseEntity<Responses.ApiError> badType(Exception e, HttpServletRequest request) {
        return ResponseEntity.badRequest().body(new Responses.ApiError(
                DataStatus.UNAVAILABLE,
                "A request parameter could not be read: " + e.getMessage(),
                "invalid_parameter",
                request.getRequestURI(),
                Json.format(Instant.now())));
    }

    /**
     * Anything else.
     *
     * @param e       the failure
     * @param request the request
     * @return 500 with a generic message; the detail is in the log
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Responses.ApiError> unexpected(Exception e, HttpServletRequest request) {
        log.error("Unhandled failure serving {}", request.getRequestURI(), e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(new Responses.ApiError(
                        DataStatus.UNAVAILABLE,
                        "The request failed unexpectedly. The detail is in the server log.",
                        "internal_error",
                        request.getRequestURI(),
                        Json.format(Instant.now())));
    }
}
