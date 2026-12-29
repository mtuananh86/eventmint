package io.eventmint.cqes.testing.support

import io.eventmint.domain.aggregate.AggregateAlreadyExists
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.domain.StreamEventRecord
import io.eventmint.es.domain.StreamRecord
import io.eventmint.es.event.repository.EventAppendResult
import io.eventmint.es.event.repository.EventStore
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant

/**
 * Minimal in-memory [EventStore] for tests. Single-threaded.
 * [StreamRecord.version] equals the total number of persisted domain events for the stream.
 */
internal class InMemoryEventStore : EventStore {
    private data class StreamState(
        var meta: StreamRecord,
        val events: MutableList<StreamEventRecord> = mutableListOf(),
    )

    private val streams = mutableMapOf<String, StreamState>()

    private fun key(aggregateId: AggregateId, aggregateType: AggregateType): String =
        "${aggregateId.value}:${aggregateType.name()}"

    override fun loadStream(aggregateId: AggregateId, aggregateType: AggregateType): StreamRecord? =
        streams[key(aggregateId, aggregateType)]?.meta

    override fun loadEvents(aggregateId: AggregateId, aggregateType: AggregateType): List<StreamEventRecord> =
        streams[key(aggregateId, aggregateType)]?.events?.toList() ?: emptyList()

    override fun loadEventsAfterPosition(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        exclusiveMinPosition: Long,
    ): List<StreamEventRecord> =
        streams[key(aggregateId, aggregateType)]?.events
            ?.filter { it.position > exclusiveMinPosition }
            .orEmpty()

    override fun append(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        expectedAggregateVersion: Long,
        encodedEvents: List<io.eventmint.core.event.EncodedEvent>,
        occurredAt: Instant,
    ): EventAppendResult {
        require(encodedEvents.isNotEmpty()) { "At least one event is required" }
        val k = key(aggregateId, aggregateType)
        val state = streams[k] ?: error("Stream not found: $aggregateId")
        if (state.meta.version != expectedAggregateVersion) {
            throw AggregateOutOfDate(aggregateId)
        }
        var position = state.events.size.toLong()
        val appended = encodedEvents.map { enc ->
            position += 1
            StreamEventRecord(
                id = enc.id,
                type = enc.type,
                contextId = enc.contextId,
                occurredAt = enc.occurredAt,
                position = position,
                payload = enc.payload,
                metadata = enc.metadata,
                streamId = aggregateId,
                streamType = aggregateType,
            )
        }
        state.events.addAll(appended)
        val newVersion = state.meta.version + encodedEvents.size
        state.meta = state.meta.copy(version = newVersion, updatedAt = Clock.System.now())
        return EventAppendResult(appendedEvents = appended, newAggregateVersion = newVersion)
    }

    override fun createStream(
        aggregateId: AggregateId,
        aggregateType: AggregateType,
        encodedEvents: List<io.eventmint.core.event.EncodedEvent>,
        occurredAt: Instant,
    ): EventAppendResult {
        require(encodedEvents.isNotEmpty()) { "At least one event is required" }
        val k = key(aggregateId, aggregateType)
        if (k in streams) throw AggregateAlreadyExists(aggregateId)
        val now = Clock.System.now()
        var position = 0L
        val appended = encodedEvents.map { enc ->
            position += 1
            StreamEventRecord(
                id = enc.id,
                type = enc.type,
                contextId = enc.contextId,
                occurredAt = enc.occurredAt,
                position = position,
                payload = enc.payload,
                metadata = enc.metadata,
                streamId = aggregateId,
                streamType = aggregateType,
            )
        }
        val newVersion = encodedEvents.size.toLong()
        streams[k] = StreamState(
            meta = StreamRecord(
                id = aggregateId,
                type = aggregateType,
                version = newVersion,
                createdAt = now,
                updatedAt = now,
            ),
            events = appended.toMutableList(),
        )
        return EventAppendResult(appendedEvents = appended, newAggregateVersion = newVersion)
    }
}
