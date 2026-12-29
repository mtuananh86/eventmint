package io.eventmint.es.aggregate.repository

import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition

/**
 * Creates a new aggregate by writing the initial event(s) to storage.
 *
 * Mirrors [AggregateAppender.append] semantics for creates: encode from domain events through
 * [AggregateDefinition], persist atomically, then publish domain deliveries.
 *
 * @param def Aggregate definition used for event encoding.
 * @param id Aggregate identity; becomes the event-store key ([EventStore.createStream] `aggregateId`).
 * @param newEvents Non-empty sequence of **domain** events (typically one constructor event).
 * @return Outcome of creating/appending the initial events ([AggregateAppendResult]).
 * Domain events are dispatched in process after they persist. If a handler fails, this method throws
 * [AggregateDeliveryFailed]. The stream already exists. Do not retry create as though
 * persistence had failed.
 *
 * @throws io.eventmint.domain.aggregate.AggregateAlreadyExists when an aggregate for this id already exists.
 * @throws AggregateDeliveryFailed when domain events persisted and in-process delivery failed.
 */
interface AggregateCreator {
    fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata = EmptyEventMetadata,
    ): AggregateAppendResult
}
