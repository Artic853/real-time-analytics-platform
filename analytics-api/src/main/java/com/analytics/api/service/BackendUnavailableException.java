package com.analytics.api.service;

/**
 * A backing store could not answer.
 *
 * <p>Thrown instead of letting a {@code DataAccessException} or {@code SQLException} escape, so
 * that every layer above deals with one exception type and can turn it into an honest
 * {@code UNAVAILABLE} response rather than a stack trace. The {@link #backend()} name is what the
 * dashboard shows: "Hive is unreachable" is actionable, "500 Internal Server Error" is not.
 *
 * <p>Deliberately unchecked. Making it checked would push {@code try/catch} into every controller
 * method for a condition they all handle identically, which is what the exception handler is for.
 */
public class BackendUnavailableException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String backend;

    /**
     * Creates the exception.
     *
     * @param backend the store that failed, e.g. {@code redis} or {@code hive}
     * @param message what happened
     * @param cause   the underlying failure, may be null
     */
    public BackendUnavailableException(String backend, String message, Throwable cause) {
        super(message, cause);
        this.backend = backend;
    }

    /**
     * @return the store that failed
     */
    public String backend() {
        return backend;
    }
}
