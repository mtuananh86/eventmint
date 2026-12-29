package io.eventmint.es.aggregate.repository

import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition

/**
 * Appends domain events to aggregates (encode via [AggregateDefinition], then persist and dispatch).
 */
interface AggregateAppender {
    /**
     * Appends domain [newEvents] and dispatches each inserted domain row in process.
     *
     * Domain events are dispatched after they persist. If a handler fails, this method throws
     * [AggregateDeliveryFailed]. The write is already committed. Do not retry the original
     * command as though persistence had failed.
     *
     * @param expectedVersion The aggregate version that was observed when the aggregate was loaded.
     *   Used for optimistic concurrency — the write is rejected with [io.eventmint.domain.aggregate.AggregateOutOfDate]
     *   if the persisted version no longer matches.
     * @return [AggregateAppendResult] built entirely from the write — no aggregate reload is needed.
     * @throws io.eventmint.domain.aggregate.AggregateNotFound when the aggregate does not exist.
     * @throws io.eventmint.domain.aggregate.AggregateOutOfDate when the aggregate version has changed since load.
     * @throws AggregateDeliveryFailed when domain events persisted and in-process delivery failed.
     */
    fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata = EmptyEventMetadata,
    ): AggregateAppendResult
}
