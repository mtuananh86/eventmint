package io.eventmint.es.aggregate.repository

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.aggregate.AggregateAlreadyExists
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateEventCodec
import io.eventmint.domain.aggregate.AggregateNotFound
import io.eventmint.domain.aggregate.AggregateOutOfDate
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.aggregate.InvalidAggregateReplay
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.AggregateLoadStrategy
import io.eventmint.es.aggregate.defaultLoadStrategy
import io.eventmint.es.domain.StreamEventRecord
import io.eventmint.es.domain.StreamRecord
import io.eventmint.es.event.repository.EventAppendResult
import io.eventmint.es.event.repository.EventStore
import io.eventmint.es.util.loadOrNull
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class DefaultAggregateLoaderTest {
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
    fun `full load folds every event`() {
        val store = LoaderEventStore()
        val id = AggregateId("agg-1")
        store.createStream(id, CounterType, listOf(encoded(2), encoded(3)), Clock.System.now())

        val loaded = DefaultAggregateLoader(store).load(definition, id, AggregateLoadStrategy.Full)

        assertEquals(5, loaded.root.value)
        assertEquals(2L, loaded.version)
        assertEquals(AggregateLoadStrategy.Full, loaded.loadStrategy)
        assertTrue(loaded.events.isEmpty())
        assertTrue(loaded.eventRecords.isEmpty())
    }

    @Test
    fun `full load folds across event pages without retaining history`() {
        val store = LoaderEventStore()
        val id = AggregateId("agg-pages")
        val events = (1..EventStore.DEFAULT_LOAD_PAGE_SIZE + 1).map { encoded(1) }
        store.createStream(id, CounterType, events, Clock.System.now())

        val loaded = DefaultAggregateLoader(store).load(definition, id, AggregateLoadStrategy.Full)

        assertEquals(EventStore.DEFAULT_LOAD_PAGE_SIZE + 1, loaded.root.value)
        assertTrue(loaded.events.isEmpty())
        assertTrue(loaded.eventRecords.isEmpty())
    }

    @Test
    fun `default loadEventsPage pages stream history by position`() {
        val store = LoaderEventStore()
        val id = AggregateId("agg-page-read")
        store.createStream(id, CounterType, listOf(encoded(1), encoded(1), encoded(1)), Clock.System.now())

        val page1 = store.loadEventsPage(id, CounterType, limit = 2)
        assertEquals(2, page1.items.size)
        assertEquals(page1.items.last().position, page1.nextCursor)
        val page2 = store.loadEventsPage(id, CounterType, limit = 2, after = page1.nextCursor)
        assertEquals(1, page2.items.size)
        assertNull(page2.nextCursor)
        assertFailsWith<IllegalArgumentException> {
            store.loadEventsPage(id, CounterType, limit = 0)
        }
    }

    @Test
    fun `missing stream is not found`() {
        val loader = DefaultAggregateLoader(LoaderEventStore())
        assertFailsWith<AggregateNotFound> {
            loader.load(definition, AggregateId("missing"), AggregateLoadStrategy.Full)
        }
        assertNull(loader.loadOrNull(definition, AggregateId("missing")))
    }

    @Test
    fun `default load strategy is Full`() {
        assertEquals(AggregateLoadStrategy.Full, definition.defaultLoadStrategy())
    }

    @Test
    fun `empty history is invalid replay`() {
        val store = LoaderEventStore()
        val id = AggregateId("agg-empty")
        store.putEmpty(id)
        assertFailsWith<AggregateNotFound> {
            DefaultAggregateLoader(store).load(definition, id, AggregateLoadStrategy.Full)
        }
    }

    private fun encoded(delta: Int) =
        codec.encode(
            Incremented(delta, Instant.fromEpochMilliseconds(delta.toLong())),
            definition.contextId,
            EmptyEventMetadata,
        )

    private class LoaderEventStore : EventStore {
        private data class State(
            var meta: StreamRecord,
            val events: MutableList<StreamEventRecord> = mutableListOf(),
        )

        private val streams = mutableMapOf<String, State>()

        fun putEmpty(id: AggregateId) {
            val now = Clock.System.now()
            streams[key(id, CounterType)] = State(
                StreamRecord(id, CounterType, 0L, now, now),
            )
        }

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
