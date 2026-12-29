package io.eventmint.es.util

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.MapEventMetadata
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateEventCodec
import io.eventmint.domain.aggregate.AggregateNotFound
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.Aggregate
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.AggregateLoadStrategy
import io.eventmint.es.aggregate.repository.AggregateLoader
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class AggregateLoaderExtensionsTest {
    private data class TestRoot(
        val value: Int,
    ) : AggregateRoot

    private data class TestEvent(
        override val occurredAt: kotlinx.datetime.Instant,
    ) : AggregateEvent

    private object TestType : AggregateType {
        override fun name(): String = "test"
    }

    private val testDefinition = AggregateDefinition<TestRoot, TestEvent>(
        contextId = ContextId("test-context"),
        type = TestType,
        eventCodec = object : AggregateEventCodec<TestEvent> {
            override fun encode(
                event: TestEvent,
                contextId: ContextId,
                metadata: EventMetadata,
            ) = throw UnsupportedOperationException("encode is not used in this test")

            override fun decode(record: io.eventmint.core.event.PersistedEvent): TestEvent =
                throw UnsupportedOperationException("decode is not used in this test")
        },
        create = { TestRoot(0) },
        update = { root, _ -> root },
    )

    @Nested
    inner class LoadOrNull {
        /** Successful load returns aggregate reference. */
        @Test
        fun `loadOrNull returns aggregate when loader succeeds`() {
            val id = AggregateId("agg-1")
            val expected = Aggregate(
                root = TestRoot(7),
                id = id,
                definition = testDefinition,
                version = 3L,
                loadStrategy = AggregateLoadStrategy.Full,
                eventRecords = emptyList(),
                events = emptyList(),
            )
            val loader = object : AggregateLoader {
                override fun <AR : AggregateRoot, E : AggregateEvent> load(
                    def: AggregateDefinition<AR, E>,
                    id: AggregateId,
                    loadStrategy: AggregateLoadStrategy,
                ): Aggregate<AR, E> {
                    @Suppress("UNCHECKED_CAST")
                    return expected as Aggregate<AR, E>
                }
            }

            val loaded: Aggregate<TestRoot, TestEvent>? = loader.loadOrNull(testDefinition, id)

            assertTrue(loaded === expected)
        }

        /** AggregateNotFound maps to null. */
        @Test
        fun `loadOrNull returns null when aggregate not found`() {
            val id = AggregateId("missing")
            val loader = object : AggregateLoader {
                override fun <AR : AggregateRoot, E : AggregateEvent> load(
                    def: AggregateDefinition<AR, E>,
                    id: AggregateId,
                    loadStrategy: AggregateLoadStrategy,
                ): Aggregate<AR, E> = throw AggregateNotFound(id)
            }

            val loaded = loader.loadOrNull(testDefinition, id)

            assertNull(loaded)
        }

        /** Other errors propagate (not swallowed as null). */
        @Test
        fun `loadOrNull rethrows non not found errors`() {
            val loader = object : AggregateLoader {
                override fun <AR : AggregateRoot, E : AggregateEvent> load(
                    def: AggregateDefinition<AR, E>,
                    id: AggregateId,
                    loadStrategy: AggregateLoadStrategy,
                ): Aggregate<AR, E> = error("boom")
            }

            val ex = assertFailsWith<IllegalStateException> {
                loader.loadOrNull(testDefinition, AggregateId("agg-2"))
            }

            assertEquals("boom", ex.message)
        }
    }
}
