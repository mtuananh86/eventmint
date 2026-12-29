package io.eventmint.es.aggregate

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.domain.aggregate.AggregateEventCodec
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.AggregateType

/**
 * @param contextId Bounded context for all events of this aggregate
 * (stored on [io.eventmint.core.event.EventRecord.contextId]
 * and [io.eventmint.core.event.EncodedEvent.contextId]).
 * [io.eventmint.es.event.repository.EventStore] implementations key streams
 * with [io.eventmint.es.aggregate.repository.aggregateStreamId] / [io.eventmint.es.aggregate.repository.aggregateStreamType].
 * @param loadStrategy Explicit [AggregateLoadStrategy] for this aggregate. When null (the default),
 * [defaultLoadStrategy] returns [AggregateLoadStrategy.Full].
 */
data class AggregateDefinition<AR : AggregateRoot, E : Event>(
    val contextId: ContextId,
    val type: AggregateType,
    /** Typed event envelope codec used by ES wiring. */
    val eventCodec: AggregateEventCodec<E>,
    val create: (E) -> AR,
    val update: (AR, E) -> AR,
    val loadStrategy: AggregateLoadStrategy? = null,
)
