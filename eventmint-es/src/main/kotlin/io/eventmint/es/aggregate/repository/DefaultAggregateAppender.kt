package io.eventmint.es.aggregate.repository

import io.eventmint.core.dispatch.EventDispatcher
import io.eventmint.core.dispatch.NoopEventDispatcher
import io.eventmint.core.event.EventMetadata
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateNotFound
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.event.repository.EventStore
import io.eventmint.es.event.repository.streamPublishDelivery

/**
 * Default [AggregateAppender]: domain appends via [EventStore.append] and
 * [EventDispatcher] for domain appends only.
 *
 * Domain events are committed first, then dispatched in process. If dispatch fails after the
 * domain write, the appender throws [AggregateDeliveryFailed]. That error means persistence
 * succeeded. Callers must not retry the original command as though the write had failed.
 * In-process dispatch is fail-fast and is not a durable delivery log.
 */
internal class DefaultAggregateAppender(
    private val eventStore: EventStore,
    private val eventDispatcher: EventDispatcher = NoopEventDispatcher,
) : AggregateAppender {
    override fun <AR : AggregateRoot, E : AggregateEvent> append(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        expectedVersion: Long,
        newEvents: List<E>,
        metadata: EventMetadata,
    ): AggregateAppendResult {
        require(newEvents.isNotEmpty()) { "At least one event is required" }

        eventStore.loadStream(id, def.type) ?: throw AggregateNotFound(id)
        val occurredAt = newEvents.maxOf { it.occurredAt }
        val encoded = newEvents.map { def.eventCodec.encode(it, def.contextId, metadata) }

        val domainWrite =
            eventStore.append(
                id,
                def.type,
                expectedVersion,
                encoded,
                occurredAt,
            )

        require(newEvents.size == domainWrite.appendedEvents.size) {
            "inserted row count ${domainWrite.appendedEvents.size} != appended events ${newEvents.size}"
        }

        val deliveries =
            newEvents.zip(domainWrite.appendedEvents) { event, record ->
                streamPublishDelivery(
                    event = event,
                    persistedEvent = record,
                )
            }

        val result =
            AggregateAppendResult(
                id = id,
                type = def.type,
                newVersion = domainWrite.newAggregateVersion,
                appendedEvents = domainWrite.appendedEvents,
                lastAppendedAt = occurredAt,
            )
        eventDispatcher.dispatchPersistedDomainEvents(deliveries, metadata) { result }
        return result
    }
}
