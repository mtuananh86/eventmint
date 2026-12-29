package io.eventmint.core.event.envelope

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata

/**
 * Encodes a domain event into a persistence-ready envelope.
 */
interface EventEnvelopeEncoder {
    fun encode(
        event: Event,
        contextId: ContextId,
        metadata: EventMetadata = EmptyEventMetadata,
    ): EncodedEvent
}
