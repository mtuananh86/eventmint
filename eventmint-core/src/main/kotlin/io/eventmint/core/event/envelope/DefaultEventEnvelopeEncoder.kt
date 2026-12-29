package io.eventmint.core.event.envelope

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.EventMetadataCodec
import io.eventmint.core.event.id.EventIdGenerator
import io.eventmint.core.event.serialization.EventSerializer
import io.eventmint.core.event.type.EventTypeStrategy

/**
 * Framework-owned encoder for the full event envelope.
 */
internal class DefaultEventEnvelopeEncoder(
    private val eventTypeStrategy: EventTypeStrategy,
    private val eventSerializer: EventSerializer,
    private val metadataCodec: EventMetadataCodec,
    private val eventIdGenerator: EventIdGenerator,
) : EventEnvelopeEncoder {
    override fun encode(
        event: Event,
        contextId: ContextId,
        metadata: EventMetadata,
    ): EncodedEvent =
        EncodedEvent(
            id = eventIdGenerator.newId(),
            contextId = contextId,
            type = eventTypeStrategy.typeOf(event),
            occurredAt = event.occurredAt,
            payload = eventSerializer.serialize(event),
            metadata = metadataCodec.encode(metadata),
        )
}
