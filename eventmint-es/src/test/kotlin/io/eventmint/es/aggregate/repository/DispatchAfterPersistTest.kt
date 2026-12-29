package io.eventmint.es.aggregate.repository

import io.eventmint.core.context.ContextId
import io.eventmint.core.dispatch.EventDispatcher
import io.eventmint.core.event.DispatchedEvent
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
import io.eventmint.es.exception.AggregateDeliveryFailed
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class DispatchAfterPersistTest {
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
                Incremented(record.payload.substringAfter("\"delta\":").substringBefore("}").toInt(), record.occurredAt)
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
    fun `append throws persisted delivery failure after the domain write commits`() {
        val id = AggregateId("agg-dispatch-append")
        val store = TestEventStore()
        store.createStream(id, CounterType, listOf(encoded(1)), Instant.fromEpochMilliseconds(1))
        val appender = buildAggregateAppender(store, throwingDispatcher())

        val error =
            assertFailsWith<AggregateDeliveryFailed> {
                appender.append(
                    def = definition,
                    id = id,
                    expectedVersion = 1L,
                    newEvents = listOf(Incremented(1, Instant.fromEpochMilliseconds(2))),
                )
            }

        assertEquals(2L, store.loadStream(id, CounterType)?.version)
        assertEquals(error.result.appendedEvents.map { it.id }, error.eventIds)
    }

    @Test
    fun `create throws persisted delivery failure after the stream exists`() {
        val id = AggregateId("agg-dispatch-create")
        val store = TestEventStore()
        val creator = DefaultAggregateCreator(store, throwingDispatcher())

        assertFailsWith<AggregateDeliveryFailed> {
            creator.create(
                def = definition,
                id = id,
                newEvents = listOf(Incremented(1, Instant.fromEpochMilliseconds(1))),
                metadata = EmptyEventMetadata,
            )
        }
        assertEquals(1L, store.loadStream(id, CounterType)?.version)
    }

    @Test
    fun `dispatch cancellation propagates after the domain write commits`() {
        val id = AggregateId("agg-dispatch-cancel")
        val store = TestEventStore()
        store.createStream(id, CounterType, listOf(encoded(1)), Instant.fromEpochMilliseconds(1))
        val appender =
            buildAggregateAppender(
                store,
                object : EventDispatcher {
                    override fun dispatch(
                        events: List<DispatchedEvent>,
                    ): Unit = throw java.util.concurrent.CancellationException("dispatch cancelled")
                },
            )

        assertFailsWith<java.util.concurrent.CancellationException> {
            appender.append(
                def = definition,
                id = id,
                expectedVersion = 1L,
                newEvents = listOf(Incremented(1, Instant.fromEpochMilliseconds(2))),
            )
        }
        assertEquals(2L, store.loadStream(id, CounterType)?.version)
    }

    @Test
    fun `successful dispatch delivers persisted domain events`() {
        val id = AggregateId("agg-dispatch-ok")
        val store = TestEventStore()
        val seen = mutableListOf<Int>()
        val appender =
            buildAggregateAppender(
                store,
                object : EventDispatcher {
                    override fun dispatch(events: List<DispatchedEvent>) {
                        events.forEach { seen += (it.event as Incremented).delta }
                    }
                },
            )

        DefaultAggregateCreator(
            store,
            object : EventDispatcher {
                override fun dispatch(events: List<DispatchedEvent>) {
                    events.forEach { seen += (it.event as Incremented).delta }
                }
            }
        ).create(definition, id, listOf(Incremented(2, Instant.fromEpochMilliseconds(1))), EmptyEventMetadata)

        appender.append(definition, id, 1L, listOf(Incremented(3, Instant.fromEpochMilliseconds(2))))

        assertEquals(listOf(2, 3), seen)
        assertTrue(store.loadEvents(id, CounterType).isNotEmpty())
    }

    private fun encoded(delta: Int) =
        codec.encode(
            Incremented(delta, Instant.fromEpochMilliseconds(delta.toLong())),
            definition.contextId,
            EmptyEventMetadata,
        )

    private fun throwingDispatcher() =
        object : EventDispatcher {
            override fun dispatch(events: List<DispatchedEvent>) {
                error("handler failed")
            }
        }

    private class TestEventStore : EventStore {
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
