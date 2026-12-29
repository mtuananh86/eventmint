package io.eventmint.core.event

import kotlinx.datetime.Instant

/**
 * In-memory domain payload for an aggregate: business data and when it occurred.
 *
 * It is **not** a persistence row. Stable event identity for storage and transport lives on [EncodedEvent] and
 * [PersistedEvent] ([PersistedEvent.id], assigned when the event is encoded / appended), not on [Event].
 */
interface Event {
    val occurredAt: Instant
}
