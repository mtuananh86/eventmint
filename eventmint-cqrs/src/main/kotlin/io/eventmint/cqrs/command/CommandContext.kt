package io.eventmint.cqrs.command

import io.eventmint.core.auth.AuthContext
import io.eventmint.core.auth.requireAuthenticated
import io.eventmint.core.metadata.MetadataKey
import io.eventmint.core.metadata.MutableMetadata
import io.eventmint.core.types.ids.CausationId
import io.eventmint.core.types.ids.CorrelationId
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import java.util.UUID

/**
 * Mutable context for a single command invocation.
 *
 * Carries everything the caller layer knows about *who* issued the command
 * and *how* it relates to the wider request graph.
 *
 * [metadata] is a [MutableMetadata] so callers can accumulate typed entries
 * (tracing spans, audit flags, etc.) without creating new context copies:
 * ```
 * context.metadata[TracingKeys.TRACE_ID] = tracer.currentSpanId()
 * ```
 *
 * Setup and construction values belong on [io.eventmint.core.config.Config].
 * Persisted event envelopes are built from this context through append helpers
 * in `eventmint-cqrs-es`.
 *
 * Designed to be consumed unchanged in `eventmint-cqrs-es`: [correlationId] and
 * [causationId] become event metadata when the ES handler appends domain events.
 *
 * @param auth          Identity of the caller; null for unauthenticated / system commands.
 * @param correlationId Ties this command to a wider user-visible request (e.g. HTTP request ID).
 * @param causationId   ID of the event or command that triggered this one (causation chains).
 * @param issuedAt      Wall-clock time when the command was submitted.
 * @param metadata      Typed, mutable store for cross-cutting metadata (tracing, audit, etc.).
 */
data class CommandContext(
    val auth: AuthContext? = null,
    val correlationId: CorrelationId = CorrelationId.randomId(),
    val causationId: CausationId? = CausationId.randomId(),
    val issuedAt: Instant = Clock.System.now(),
    val metadata: MutableMetadata = MutableMetadata.empty(),
) {
    /** Asserts that [auth] is present; delegates to [AuthContext.requireAuthenticated]. */
    fun requireAuth(): AuthContext = auth.requireAuthenticated()

    /** Typed shorthand for [MutableMetadata.get] on [metadata]. */
    operator fun <T : Any> get(key: MetadataKey<T>): T? = metadata[key]

    /** Typed shorthand for [MutableMetadata.set] on [metadata]. */
    operator fun <T : Any> set(key: MetadataKey<T>, value: T) {
        metadata[key] = value
    }
}
