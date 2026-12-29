package io.eventmint.es.aggregate.repository

import io.eventmint.core.dispatch.EventDispatcher
import io.eventmint.core.dispatch.NoopEventDispatcher
import io.eventmint.core.event.EventMetadata
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.domain.StreamEventRecord
import io.eventmint.es.event.repository.EventStore
import io.eventmint.es.event.repository.streamPublishDelivery

/**
 * Default [AggregateCreator] backed by [EventStore.createStream].
 *
 * Domain create events are encoded via [AggregateDefinition.eventCodec], persisted, then dispatched
 * with corresponding persisted rows to keep create semantics aligned with append semantics.
 *
 * If dispatch fails after the create write, this creator throws
 * [AggregateDeliveryFailed]. The stream already exists. Callers must not retry create
 * as though persistence had failed.
 */
internal class DefaultAggregateCreator(
    private val eventStore: EventStore,
    private val eventDispatcher: EventDispatcher = NoopEventDispatcher,
) : AggregateCreator {
    override fun <AR : AggregateRoot, E : AggregateEvent> create(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        require(newEvents.isNotEmpty()) { "At least 1 event is required" }
        val occurredAt = newEvents.maxOf { it.occurredAt }
        val encoded = newEvents.map { event ->
            def.eventCodec.encode(
                event = event,
                contextId = def.contextId,
                metadata = metadata,
            )
        }
        val result = eventStore.createStream(id, def.type, encoded, occurredAt)
        val inserted: List<StreamEventRecord> = result.appendedEvents
        require(inserted.size == newEvents.size) {
            "inserted row count ${inserted.size} != create events ${newEvents.size}"
        }
        val deliveries =
            newEvents.zip(inserted) { event, persisted ->
                streamPublishDelivery(event = event, persistedEvent = persisted)
            }
        val last = inserted.last()
        val created =
            AggregateAppendResult(
                id = id,
                type = def.type,
                newVersion = result.newAggregateVersion,
                appendedEvents = inserted,
                lastAppendedAt = last.occurredAt,
            )
        eventDispatcher.dispatchPersistedDomainEvents(deliveries, metadata) { created }
        return created
    }
}
