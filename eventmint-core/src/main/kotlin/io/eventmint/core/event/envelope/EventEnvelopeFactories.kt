package io.eventmint.core.event.envelope

import io.eventmint.core.event.EventMetadataCodec
import io.eventmint.core.event.id.EventIdGenerator
import io.eventmint.core.event.serialization.EventSerde
import io.eventmint.core.event.type.EventTypeStrategy

/** Default [EventEnvelopeEncoder] wiring. */
fun buildEventEnvelopeEncoder(
    eventTypeStrategy: EventTypeStrategy,
    eventSerde: EventSerde,
    metadataCodec: EventMetadataCodec,
    eventIdGenerator: EventIdGenerator,
): EventEnvelopeEncoder =
    DefaultEventEnvelopeEncoder(eventTypeStrategy, eventSerde, metadataCodec, eventIdGenerator)

/** Default [EventEnvelopeDecoder] wiring. */
fun buildEventEnvelopeDecoder(
    eventTypeStrategy: EventTypeStrategy,
    eventSerde: EventSerde,
): EventEnvelopeDecoder =
    DefaultEventEnvelopeDecoder(eventTypeStrategy, eventSerde)
