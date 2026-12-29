package io.eventmint.core.audit

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EMPTY_JSON_OBJECT
import io.eventmint.core.types.ids.AuditId
import kotlinx.datetime.Instant

/**
 * Storage-neutral persisted audit payload.
 *
 * [payload] and [metadata] are JSON text. Audit rows have no event-log position and are not projector records.
 */
interface PersistedAudit {
    val id: AuditId
    val type: String
    val contextId: ContextId
    val occurredAt: Instant
    val payload: String
    val metadata: String
}

/**
 * Durable audit record. [occurredAt] is stored for display and filtering.
 * Page order uses [AuditCursor], not this timestamp.
 */
data class AuditRecord(
    override val id: AuditId,
    override val type: String,
    override val contextId: ContextId,
    override val occurredAt: Instant,
    override val payload: String,
    override val metadata: String,
) : PersistedAudit {
    init {
        require(type.isNotBlank()) { "audit type must not be blank" }
        require(payload.isNotBlank()) { "audit payload must not be blank" }
        require(metadata.isNotBlank()) { "audit metadata must not be blank" }
    }
}

/**
 * Encoded form to write. [contextId] scopes the fact to its bounded context.
 *
 * Stream identity is not part of this type. Adapters map it onto a store write row
 * when they need extra columns. [payload] and [metadata] are JSON text.
 */
data class EncodedAudit(
    val contextId: ContextId,
    val id: AuditId,
    val type: String,
    val occurredAt: Instant,
    val payload: String,
    val metadata: String = EMPTY_JSON_OBJECT,
) {
    init {
        require(type.isNotBlank()) { "audit type must not be blank" }
        require(payload.isNotBlank()) { "audit payload must not be blank" }
        require(metadata.isNotBlank()) { "audit metadata must not be blank" }
    }
}
