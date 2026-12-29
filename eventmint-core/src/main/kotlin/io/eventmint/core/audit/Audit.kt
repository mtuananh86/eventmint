package io.eventmint.core.audit

import kotlinx.datetime.Instant

/**
 * In-memory audit payload: a fact that does not change aggregate state.
 *
 * It is not a persistence row and not a domain [io.eventmint.core.event.Event].
 * Stable identity lives on [EncodedAudit] and [PersistedAudit].
 */
interface Audit {
    val occurredAt: Instant
}
