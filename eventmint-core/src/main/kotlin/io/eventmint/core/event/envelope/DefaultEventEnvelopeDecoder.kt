package io.eventmint.core.event.envelope

import io.eventmint.core.event.Event
import io.eventmint.core.event.PersistedEvent
import io.eventmint.core.event.serialization.EventSerializer
import io.eventmint.core.event.type.EventTypeStrategy

/**
 * Default envelope decoder: resolve type then deserialize JSON payload.
 */
internal class DefaultEventEnvelopeDecoder(
    private val eventTypeStrategy: EventTypeStrategy,
    private val eventSerializer: EventSerializer,
) : EventEnvelopeDecoder {
    override fun decode(record: PersistedEvent): Event {
        val eventClass = eventTypeStrategy.classFor(record.type)
        @Suppress("UNCHECKED_CAST")
        return eventSerializer.deserialize(
            payload = record.payload,
            eventClass = eventClass as Class<Event>,
        )
    }
}
