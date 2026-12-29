package io.eventmint.cqrs.exception

import io.eventmint.core.exception.EventMintException

/**
 * Base exception for `eventmint-cqrs` module.
 */
open class CQRSException(
    message: String,
    cause: Throwable? = null,
) : EventMintException(message, cause)
