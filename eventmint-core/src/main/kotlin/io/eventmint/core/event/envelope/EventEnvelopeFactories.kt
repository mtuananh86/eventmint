package io.eventmint.core.event.envelope

import io.eventmint.core.event.EventMetadataCodec
import io.eventmint.core.event.id.EventIdGenerator
import io.eventmint.core.event.serialization.EventSerializer
import io.eventmint.core.event.type.EventTypeStrategy

/** Default [EventEnvelopeEncoder] wiring. */
fun buildEventEnvelopeEncoder(
    eventTypeStrategy: EventTypeStrategy,
    eventSerializer: EventSerializer,
    metadataCodec: EventMetadataCodec,
    eventIdGenerator: EventIdGenerator,
): EventEnvelopeEncoder =
    DefaultEventEnvelopeEncoder(eventTypeStrategy, eventSerializer, metadataCodec, eventIdGenerator)

/** Default [EventEnvelopeDecoder] wiring. */
fun buildEventEnvelopeDecoder(
    eventTypeStrategy: EventTypeStrategy,
    eventSerializer: EventSerializer,
): EventEnvelopeDecoder =
    DefaultEventEnvelopeDecoder(eventTypeStrategy, eventSerializer)
