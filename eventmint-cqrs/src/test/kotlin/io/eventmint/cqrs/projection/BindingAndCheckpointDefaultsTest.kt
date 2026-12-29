package io.eventmint.cqrs.projection

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.MapEventMetadata
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState
import io.eventmint.cqrs.projection.checkpoint.InMemoryCheckpointStore
import io.eventmint.cqrs.projection.engine.DefaultProjectionEngine
import io.eventmint.cqrs.projection.source.CheckpointedEventSource
import io.eventmint.cqrs.projection.source.EventStream
import io.eventmint.cqrs.types.ids.EventSourceId
import io.eventmint.cqrs.types.ids.ProjectorId
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.datetime.Instant
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Binding and composite parallel catch-up, live delivery types, and checkpoint-store defaults.
 */
class BindingAndCheckpointDefaultsTest {
    private val orders = ContextId("orders")
    private val billing = ContextId("billing")

    @Nested
    inner class ParallelRuns {
        @Test
        fun `binding projector parallel catch-up drains every binding`() = runBlocking {
            // PARALLEL ignores order and runs each binding's full catch-up at once.
            val trace = mutableListOf<String>()
            val ordersLog = log(orders, ProjectorId("orders-read"), listOf(1L, 2L), trace, "orders")
            val billingLog = log(billing, ProjectorId("billing-read"), listOf(1L), trace, "billing")
            val readModel = object : Projector {
                override val definition = ordersLog.projector.definition

                override suspend fun project(events: List<ProjectedEvent>) = Unit
            }
            BindingProjector(
                projector = readModel,
                bindings = listOf(
                    ProjectorSourceBinding(billing, billingLog.source, billingLog, role = ProjectionRole.FOREIGN),
                    ProjectorSourceBinding(
                        orders,
                        ordersLog.source,
                        ordersLog,
                        role = ProjectionRole.PRIMARY,
                        order = 1,
                    ),
                ),
                policy = ProjectorRunPolicy.PARALLEL,
            ).replay()

            assertEquals(setOf("orders:1", "orders:2", "billing:1"), trace.toSet())
        }

        @Test
        fun `composite projector parallel run starts every entry`() = runBlocking {
            val trace = mutableListOf<String>()
            val composite = CompositeProjector(
                definition = ProjectorDefinition(ProjectorId("screen"), orders, name = "screen"),
                entries = listOf(
                    ProjectorEntry(scripted(billing, trace), ProjectionRole.FOREIGN),
                    ProjectorEntry(scripted(orders, trace), ProjectionRole.PRIMARY, order = 1),
                ),
                policy = ProjectorRunPolicy.PARALLEL,
            )
            composite.replay()
            assertEquals(setOf("billing", "orders"), trace.toSet())
        }

        @Test
        fun `empty bindings entries and negative order are rejected`() {
            val projector = object : Projector {
                override val definition = ProjectorDefinition(ProjectorId("p"), orders, name = "p")

                override suspend fun project(events: List<ProjectedEvent>) = Unit
            }
            assertFailsWith<IllegalArgumentException> {
                BindingProjector(projector, emptyList())
            }
            assertFailsWith<IllegalArgumentException> {
                CompositeProjector(projector.definition, emptyList())
            }
            assertFailsWith<IllegalArgumentException> {
                ProjectorEntry(SingleSourceProjector(projector, dummyEngine(projector)), order = -1)
            }
            assertFailsWith<IllegalArgumentException> {
                ProjectorSourceBinding(
                    orders,
                    ListSource(orders, emptyList()),
                    dummyEngine(projector),
                    order = -1,
                )
            }
        }
    }

    @Nested
    inner class DeliveriesAndStore {
        @Test
        fun `live projector delivery carries context and metadata`() {
            val delivery =
                ProjectedEvent(StubEvent, orders, 1L, replay = false, metadata = MapEventMetadata(mapOf("k" to "v")))
            assertEquals(orders, delivery.contextId)
            assertEquals("v", (delivery.metadata as MapEventMetadata).values["k"])
            assertTrue(EventSelector.All.matches("Anything"))
            assertFailsWith<IllegalArgumentException> { EventSelector.Types(emptySet()) }
            assertFailsWith<IllegalArgumentException> { EventSelector.Types(setOf(" ")) }
        }

        @Test
        fun `checkpoint store defaults use shard 1`() = runTest {
            val store:
                io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore<EventLogCheckpointState> =
                InMemoryCheckpointStore()
            val pid = ProjectorId("orders-read")
            val state = EventLogCheckpointState(1L, 1L)
            store.save(pid, orders, state)
            assertEquals(state, store.load(pid, orders))
            store.clear(pid, orders)
            assertNull(store.load(pid, orders))
        }

        @Test
        fun `checkpointed source default metadata overloads replay and sync`() = runBlocking {
            val source = ListSource(orders, listOf(1L, 2L))
            val definition = ProjectorDefinition(ProjectorId("orders-read"), orders, name = "orders")
            val replayed = mutableListOf<Long>()
            source.replay(definition, from = 0L, to = 2L).use { stream ->
                while (true) {
                    val batch = stream.receive() ?: break
                    replayed += batch.map { it.position }
                }
            }
            assertEquals(listOf(1L, 2L), replayed)
            source.sync(definition, cursor = 1L).use { stream ->
                assertEquals(listOf(2L), stream.receive()!!.map { it.position })
            }
            source.close()
        }
    }

    private fun dummyEngine(projector: Projector) =
        DefaultProjectionEngine(
            projector = projector,
            source = ListSource(orders, emptyList()),
            checkpoints = InMemoryCheckpointStore(),
            initialState = EventLogCheckpointState.factory(),
        )

    private fun log(
        contextId: ContextId,
        id: ProjectorId,
        positions: List<Long>,
        trace: MutableList<String>,
        label: String,
    ): BoundLog {
        val projector = object : Projector {
            override val definition = ProjectorDefinition(id, contextId, name = label)

            override suspend fun project(events: List<ProjectedEvent>) {
                events.forEach { trace += "$label:${it.position}" }
            }
        }
        val source = ListSource(contextId, positions)
        return BoundLog(
            projector,
            source,
            DefaultProjectionEngine(
                projector = projector,
                source = source,
                checkpoints = InMemoryCheckpointStore(),
                initialState = EventLogCheckpointState.factory(),
            ),
        )
    }

    private fun scripted(contextId: ContextId, trace: MutableList<String>) =
        object : RunnableProjector {
            override val definition =
                ProjectorDefinition(ProjectorId(contextId.value), contextId, name = contextId.value)

            override suspend fun project(events: List<ProjectedEvent>) = Unit

            override suspend fun replay() {
                trace += contextId.value
            }

            override suspend fun rebuild() {
                trace += contextId.value
            }

            override suspend fun liveSync() {
                trace += contextId.value
            }
        }

    private class BoundLog(
        val projector: Projector,
        val source: ListSource,
        engine: DefaultProjectionEngine<EventLogCheckpointState>,
    ) : io.eventmint.cqrs.projection.engine.ProjectionEngine by engine

    private class ListSource(
        private val contextId: ContextId,
        private val positions: List<Long>,
    ) : CheckpointedEventSource {
        override val id: EventSourceId = EventSourceId(contextId.value)

        override suspend fun firstCursor(definition: ProjectorDefinition): Long = 0L

        override suspend fun lastCursor(definition: ProjectorDefinition): Long = positions.maxOrNull() ?: 0L

        override suspend fun replay(
            definition: ProjectorDefinition,
            from: Long,
            to: Long,
            metadata: EventMetadata,
        ): EventStream {
            val page = positions.filter { it > from && it <= to }
            return pageStream(page)
        }

        override suspend fun sync(
            definition: ProjectorDefinition,
            cursor: Long?,
            metadata: EventMetadata,
        ): EventStream {
            val after = cursor ?: 0L
            return pageStream(positions.filter { it > after })
        }

        private fun pageStream(page: List<Long>) = object : EventStream {
            private var sent = false

            override suspend fun receive(): List<ProjectedEvent>? {
                if (sent || page.isEmpty()) return null
                sent = true
                return page.map { position ->
                    ProjectedEvent(StubEvent, contextId, position, replay = false)
                }
            }
        }
    }

    private object StubEvent : Event {
        override val occurredAt: Instant = Instant.fromEpochMilliseconds(0)
    }
}
