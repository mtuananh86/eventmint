package io.eventmint.domain.aggregate

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.PersistedEvent
import io.eventmint.core.event.envelope.EventEnvelopeDecoder
import io.eventmint.core.event.envelope.EventEnvelopeEncoder

/**
 * Typed bridge between aggregate events and envelope encoding/decoding.
 */
interface AggregateEventCodec<E : Event> {
    fun encode(
        event: E,
        contextId: ContextId,
        metadata: EventMetadata = EmptyEventMetadata,
    ): EncodedEvent

    fun decode(record: PersistedEvent): E
}

/**
 * Builds [AggregateEventCodec] for [E] using core envelope encoder/decoder.
 */
fun <E : Event> buildAggregateEventCodec(
    encoder: EventEnvelopeEncoder,
    decoder: EventEnvelopeDecoder,
    expectedEventClass: Class<out E>,
): AggregateEventCodec<E> = CoreAggregateEventCodec(encoder, decoder, expectedEventClass)

/**
 * Adapter that binds generic core codec services to one aggregate event type.
 */
internal class CoreAggregateEventCodec<E : Event>(
    private val encoder: EventEnvelopeEncoder,
    private val decoder: EventEnvelopeDecoder,
    private val expectedEventClass: Class<out E>,
) : AggregateEventCodec<E> {
    override fun encode(
        event: E,
        contextId: ContextId,
        metadata: EventMetadata,
    ): EncodedEvent = encoder.encode(event, contextId, metadata)

    override fun decode(record: PersistedEvent): E {
        val decoded = decoder.decode(record)
        require(expectedEventClass.isInstance(decoded)) {
            "Decoded event type mismatch for '${record.type}': " +
                "got ${decoded::class.java.name}, " +
                "expected ${expectedEventClass.name}"
        }
        @Suppress("UNCHECKED_CAST")
        return decoded as E
    }
}
