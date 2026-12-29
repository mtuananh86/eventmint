package io.eventmint.core.exception

/**
 * Global EventMint runtime exception base.
 *
 * All other module exceptions should extend this type (directly or via a
 * module-specific base exception).
 */
open class EventMintException(
    message: String,
    cause: Throwable? = null,
) : RuntimeException(message, cause)
