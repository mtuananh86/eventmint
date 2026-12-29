package io.eventmint.core.auth

/**
 * Immutable snapshot of the authenticated principal for a single operation.
 *
 * Intentionally generic — [principalId] is a plain [String] so any upstream ID type
 * (UUID, numeric, email) can be carried without coupling to a specific domain type.
 * Domain-specific meaning is expressed through [roles] and [attributes].
 *
 * Placed in `eventmint-core` so it is available to all modules:
 * `eventmint-cqrs`, `eventmint-cqrs-es`, and any future module.
 *
 * @param principalId Unique identifier of the authenticated caller.
 * @param roles       Set of role names granted to this principal (e.g. "order:write", "admin").
 * @param attributes  Arbitrary pass-through metadata (tenant ID, region, session flags, etc.).
 */
data class AuthContext(
    val principalId: String,
    val roles: Set<String> = emptySet(),
    val attributes: Map<String, Any> = emptyMap(),
) {
    fun hasRole(role: String): Boolean = role in roles

    fun attribute(key: String): Any? = attributes[key]
}

/**
 * Asserts that auth is present; throws [UnauthorizedException] otherwise.
 */
fun AuthContext?.requireAuthenticated(): AuthContext =
    this ?: throw UnauthorizedException()

/**
 * Asserts the principal holds [role]; throws [ForbiddenException] otherwise.
 * Also asserts authentication first via [requireAuthenticated].
 */
fun AuthContext?.requireRole(role: String): AuthContext =
    requireAuthenticated().also { ctx ->
        if (!ctx.hasRole(role)) {
            throw ForbiddenException("Role '$role' required")
        }
    }
