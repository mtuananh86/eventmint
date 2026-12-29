package io.eventmint.core.auth

import io.eventmint.core.exception.EventMintException

open class AuthException(
    message: String,
    cause: Throwable? = null,
) : EventMintException(message, cause)

class UnauthorizedException(
    message: String = "Unauthorized",
) : AuthException(message)

class ForbiddenException(
    message: String = "Forbidden",
) : AuthException(message)
