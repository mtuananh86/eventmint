package io.eventmint.es.aggregate

import io.eventmint.core.event.EncodedEvent
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.domain.StreamEventRecord

/**
 * Event-sourcing materialization envelope for one stream: the DDD [AggregateRoot] plus stream metadata.
 *
 * This is **not** the DDD aggregate concept — that marker is [AggregateRoot] in `eventmint-domain`.
 * This type exists because event-sourced load returns root state together with version and event rows.
 *
 * @property root Current aggregate state after replaying the loaded events.
 * @property id Aggregate identity (same underlying value as the event-store key for this aggregate).
 * @property definition Definition used to load and decode this aggregate.
 * @property version Current [io.eventmint.es.domain.StreamRecord.version]
 * (from [io.eventmint.es.event.repository.EventStore.loadStream]).
 * @property loadStrategy Load strategy used for this materialization. Version 1 is [AggregateLoadStrategy.Full].
 * @property eventRecords Rows attached in this session. Load leaves this empty so replayed
 * history is not retained. After emit, scopes append the newly persisted rows.
 * @property events Decoded [AggregateEvent] instances from [eventRecords].
 */
data class Aggregate<AR : AggregateRoot, E : AggregateEvent>(
    val root: AR,
    val id: AggregateId,
    val definition: AggregateDefinition<AR, E>,
    val version: Long,
    val loadStrategy: AggregateLoadStrategy,
    val eventRecords: List<StreamEventRecord>,
    val events: List<E>,
    val encodedEvents: List<EncodedEvent> = emptyList(),
) {
    fun withEncoded(more: List<EncodedEvent>): Aggregate<AR, E> =
        copy(encodedEvents = encodedEvents + more)
}
