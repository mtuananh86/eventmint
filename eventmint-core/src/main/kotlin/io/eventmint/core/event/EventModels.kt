package io.eventmint.core.event

import io.eventmint.core.context.ContextId
import io.eventmint.core.types.ids.EventId
import kotlinx.datetime.Instant

/** Empty JSON object used when a row has no metadata fields. */
const val EMPTY_JSON_OBJECT: String = "{}"

/**
 * Storage-neutral persisted payload in a bounded context.
 *
 * [payload] and [metadata] are JSON text. This is not necessarily an ordered durable event-source record.
 */
interface PersistedEvent {
    val id: EventId
    val type: String
    val contextId: ContextId
    val occurredAt: Instant
    val payload: String
    val metadata: String
}

/**
 * Single ordered durable record from the authoritative event source.
 *
 * [position] is a commit-ordered `Long`. Readers that page with `position > cursor` rely on
 * that order becoming visible in allocation order.
 */
data class EventRecord(
    override val id: EventId,
    override val type: String,
    override val contextId: ContextId,
    override val occurredAt: Instant,
    val position: Long,
    override val payload: String,
    override val metadata: String,
) : PersistedEvent

/** Encoded form to append (write model). [contextId] scopes the event to its bounded context. */
data class EncodedEvent(
    val contextId: ContextId,
    val id: EventId,
    val type: String,
    val occurredAt: Instant,
    val payload: String,
    val metadata: String,
)
