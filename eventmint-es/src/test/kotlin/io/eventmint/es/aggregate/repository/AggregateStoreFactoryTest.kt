package io.eventmint.es.aggregate.repository

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.aggregate.AggregateAlreadyExists
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateEventCodec
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.domain.StreamEventRecord
import io.eventmint.es.domain.StreamRecord
import io.eventmint.es.event.repository.EventAppendResult
import io.eventmint.es.event.repository.EventStore
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals

class AggregateStoreFactoryTest {
    private data class CounterRoot(
        val value: Int,
    ) : AggregateRoot

    private data class Incremented(
        val delta: Int,
        override val occurredAt: Instant,
    ) : AggregateEvent

    private object CounterType : AggregateType {
        override fun name(): String = "counter"
    }

    private val codec =
        object : AggregateEventCodec<Incremented> {
            override fun encode(
                event: Incremented,
                contextId: ContextId,
                metadata: EventMetadata,
            ): EncodedEvent =
                EncodedEvent(
                    contextId = contextId,
                    id = EventId.randomId(),
                    type = "Incremented",
                    occurredAt = event.occurredAt,
                    payload = """{"delta":${event.delta}}""",
                    metadata = "{}",
                )

            override fun decode(record: io.eventmint.core.event.PersistedEvent): Incremented =
                Incremented(
                    delta = record.payload.substringAfter("\"delta\":").substringBefore("}").toInt(),
                    occurredAt = record.occurredAt,
                )
        }

    private val definition =
        AggregateDefinition<CounterRoot, Incremented>(
            contextId = ContextId("ctx-counter"),
            type = CounterType,
            eventCodec = codec,
            create = { e -> CounterRoot(e.delta) },
            update = { root, e -> root.copy(value = root.value + e.delta) },
        )

    @Test
    fun `buildAggregateStore creates loads and appends`() {
        val store = buildAggregateStore(FactoryEventStore())
        val id = AggregateId("agg-factory")
        store.create(
            def = definition,
            id = id,
            newEvents = listOf(Incremented(2, Instant.fromEpochMilliseconds(1))),
            metadata = EmptyEventMetadata,
        )

        val loaded = store.load(definition, id)
        assertEquals(2, loaded.root.value)
        assertEquals(1L, loaded.version)

        store.append(
            def = definition,
            id = id,
            expectedVersion = 1L,
            newEvents = listOf(Incremented(3, Instant.fromEpochMilliseconds(2))),
            metadata = EmptyEventMetadata,
        )
        val after = store.load(definition, id)
        assertEquals(5, after.root.value)
        assertEquals(2L, after.version)
    }

    private class FactoryEventStore : EventStore {
        private data class State(
            var meta: StreamRecord,
            val events: MutableList<StreamEventRecord> = mutableListOf(),
        )

        private val streams = mutableMapOf<String, State>()

        override fun loadStream(aggregateId: AggregateId, aggregateType: AggregateType): StreamRecord? =
            streams[key(aggregateId, aggregateType)]?.meta

        override fun loadEvents(aggregateId: AggregateId, aggregateType: AggregateType): List<StreamEventRecord> =
            streams[key(aggregateId, aggregateType)]?.events?.toList().orEmpty()

        override fun loadEventsAfterPosition(
            aggregateId: AggregateId,
            aggregateType: AggregateType,
            exclusiveMinPosition: Long,
        ): List<StreamEventRecord> =
            loadEvents(aggregateId, aggregateType).filter { it.position > exclusiveMinPosition }

        override fun append(
            aggregateId: AggregateId,
            aggregateType: AggregateType,
            expectedAggregateVersion: Long,
            encodedEvents: List<EncodedEvent>,
            occurredAt: Instant,
        ): EventAppendResult {
            val state = streams[key(aggregateId, aggregateType)] ?: error("missing")
            if (state.meta.version != expectedAggregateVersion) throw AggregateOutOfDate(aggregateId)
            val appended = encodedEvents.mapIndexed { index, enc ->
                StreamEventRecord(
                    id = enc.id,
                    type = enc.type,
                    contextId = enc.contextId,
                    occurredAt = enc.occurredAt,
                    position = state.events.size + index + 1L,
                    payload = enc.payload,
                    metadata = enc.metadata,
                    streamId = aggregateId,
                    streamType = aggregateType,
                )
            }
            state.events += appended
            state.meta = state.meta.copy(version = state.meta.version + encodedEvents.size, updatedAt = occurredAt)
            return EventAppendResult(appended, state.meta.version)
        }

        override fun createStream(
            aggregateId: AggregateId,
            aggregateType: AggregateType,
            encodedEvents: List<EncodedEvent>,
            occurredAt: Instant,
        ): EventAppendResult {
            val k = key(aggregateId, aggregateType)
            if (k in streams) throw AggregateAlreadyExists(aggregateId)
            streams[k] = State(StreamRecord(aggregateId, aggregateType, 0L, occurredAt, occurredAt))
            return append(aggregateId, aggregateType, 0L, encodedEvents, occurredAt)
        }

        private fun key(id: AggregateId, type: AggregateType) = "${id.value}:${type.name()}"
    }
}
