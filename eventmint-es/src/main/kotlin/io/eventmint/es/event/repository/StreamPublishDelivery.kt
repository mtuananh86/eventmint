package io.eventmint.es.event.repository

import io.eventmint.core.event.Event
import io.eventmint.core.event.PersistedEvent

/**
 * Publish payload after a successful domain append/create: decoded aggregate [event] plus its persisted row.
 */
data class StreamPublishDelivery(
    val event: Event,
    val persistedEvent: PersistedEvent,
)

fun streamPublishDelivery(
    event: Event,
    persistedEvent: PersistedEvent,
): StreamPublishDelivery = StreamPublishDelivery(event, persistedEvent)
