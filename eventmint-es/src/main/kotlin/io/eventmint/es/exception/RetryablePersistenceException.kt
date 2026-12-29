package io.eventmint.es.exception

import io.eventmint.core.exception.EventMintException

/**
 * Marks a transient persistence failure that is safe to retry at the persistence-call layer.
 *
 * This must not be used to wrap semantic aggregate exceptions such as optimistic concurrency conflicts.
 */
open class RetryablePersistenceException(
    message: String,
    cause: Throwable? = null,
) : EventMintException(message, cause)
