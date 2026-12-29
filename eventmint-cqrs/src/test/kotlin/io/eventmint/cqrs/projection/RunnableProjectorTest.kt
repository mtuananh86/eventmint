package io.eventmint.cqrs.projection

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState
import io.eventmint.cqrs.projection.checkpoint.InMemoryCheckpointStore
import io.eventmint.cqrs.projection.engine.DefaultProjectionEngine
import io.eventmint.cqrs.projection.source.CheckpointedEventSource
import io.eventmint.cqrs.projection.source.EventStream
import io.eventmint.cqrs.types.ids.EventSourceId
import io.eventmint.cqrs.types.ids.ProjectorId
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.milliseconds

class RunnableProjectorTest {
    private val orders = ContextId("orders")
    private val billing = ContextId("billing")

    @Test
    fun `binding projector catch-up runs a lower order before a higher order`() = runBlocking {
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
                ProjectorSourceBinding(
                    contextId = billing,
                    source = billingLog.source,
                    engine = billingLog.engine,
                    role = ProjectionRole.FOREIGN,
                    order = 0,
                ),
                ProjectorSourceBinding(
                    contextId = orders,
                    source = ordersLog.source,
                    engine = ordersLog.engine,
                    role = ProjectionRole.PRIMARY,
                    order = 1,
                ),
            ),
            policy = ProjectorRunPolicy.ORDERED,
        ).replay()

        assertEquals(listOf("billing:1", "orders:1", "orders:2"), trace)
    }

    @Test
    fun `binding projector liveSync starts every binding`() = runBlocking {
        val trace = mutableListOf<String>()
        val ordersLog = log(orders, ProjectorId("orders-read"), listOf(1L), trace, "orders")
        val billingLog = log(billing, ProjectorId("billing-read"), listOf(1L), trace, "billing")
        val readModel = object : Projector {
            override val definition = ordersLog.projector.definition

            override suspend fun project(events: List<ProjectedEvent>) = Unit
        }
        val binding = BindingProjector(
            projector = readModel,
            bindings = listOf(
                ProjectorSourceBinding(
                    contextId = billing,
                    source = billingLog.source,
                    engine = billingLog.engine,
                    role = ProjectionRole.FOREIGN,
                ),
                ProjectorSourceBinding(
                    contextId = orders,
                    source = ordersLog.source,
                    engine = ordersLog.engine,
                    role = ProjectionRole.PRIMARY,
                ),
            ),
        )

        val job = launch { binding.liveSync() }
        withTimeout(1_000) {
            while (trace.size < 2) delay(10)
        }
        ordersLog.engine.stop()
        billingLog.engine.stop()
        job.join()

        assertEquals(setOf("orders:1", "billing:1"), trace.toSet())
    }

    @Test
    fun `composite projector routes project by context and runs ordered catch-up`() = runBlocking {
        val trace = mutableListOf<String>()
        val billingChild = scriptedChild(billing, ProjectorId("billing-read"), trace)
        val ordersChild = scriptedChild(orders, ProjectorId("orders-read"), trace)
        val composite = CompositeProjector(
            definition = ProjectorDefinition(
                id = ProjectorId("order-screen"),
                contextId = orders,
                name = "order screen",
            ),
            entries = listOf(
                ProjectorEntry(projector = billingChild, role = ProjectionRole.FOREIGN, order = 0),
                ProjectorEntry(projector = ordersChild, role = ProjectionRole.PRIMARY, order = 1),
            ),
            policy = ProjectorRunPolicy.ORDERED,
        )

        composite.project(
            listOf(
                delivery(orders, 2L),
                delivery(billing, 1L),
                delivery(orders, 3L),
            ),
        )
        composite.replay()
        composite.liveSync()

        val projected = trace.filter { it.startsWith("project:") }.map { it.removePrefix("project:") }
        assertEquals(setOf("billing:1", "orders:2", "orders:3"), projected.toSet())
        assertEquals(
            listOf("billing:replay", "orders:replay", "billing:live", "orders:live"),
            trace.filter { it.startsWith("run:") }.map { it.removePrefix("run:") },
        )
    }

    @Test
    fun `single source projector forwards project and runs the driver`() = runBlocking {
        val seen = mutableListOf<Long>()
        val inner = object : Projector {
            override val definition = ProjectorDefinition(
                id = ProjectorId("orders-read"),
                contextId = orders,
                name = "orders",
                batchSize = 10,
            )

            override suspend fun project(events: List<ProjectedEvent>) {
                events.forEach { seen += it.position }
            }
        }
        val source = ListSource(orders, listOf(4L, 5L))
        val wrapper = SingleSourceProjector(
            inner,
            DefaultProjectionEngine(
                projector = inner,
                source = source,
                checkpoints = InMemoryCheckpointStore<EventLogCheckpointState>(),
                initialState = EventLogCheckpointState.factory(),
            ),
        )

        wrapper.project(listOf(delivery(orders, 9L)))
        wrapper.replay()

        assertEquals(listOf(9L, 4L, 5L), seen)
    }

    private fun log(
        contextId: ContextId,
        id: ProjectorId,
        positions: List<Long>,
        trace: MutableList<String>,
        label: String,
    ): ListDriver {
        val projector = object : Projector {
            override val definition = ProjectorDefinition(
                id = id,
                contextId = contextId,
                name = label,
                batchSize = 10,
            )

            override suspend fun project(events: List<ProjectedEvent>) {
                events.forEach { trace += "$label:${it.position}" }
            }
        }
        val source = ListSource(contextId, positions)
        val engine = DefaultProjectionEngine(
            projector = projector,
            source = source,
            checkpoints = InMemoryCheckpointStore<EventLogCheckpointState>(),
            initialState = EventLogCheckpointState.factory(),
            pollInterval = 20.milliseconds,
        )
        return ListDriver(projector, source, engine)
    }

    private fun scriptedChild(
        contextId: ContextId,
        id: ProjectorId,
        trace: MutableList<String>,
    ): RunnableProjector =
        object : RunnableProjector {
            override val definition = ProjectorDefinition(id = id, contextId = contextId, name = contextId.value)

            override suspend fun project(events: List<ProjectedEvent>) {
                events.forEach { trace += "project:${contextId.value}:${it.position}" }
            }

            override suspend fun replay() {
                trace += "run:${contextId.value}:replay"
            }

            override suspend fun rebuild() {
                trace += "run:${contextId.value}:rebuild"
            }

            override suspend fun liveSync() {
                trace += "run:${contextId.value}:live"
            }
        }

    private fun delivery(contextId: ContextId, position: Long) =
        ProjectedEvent(
            event = StubEvent,
            contextId = contextId,
            position = position,
            replay = false,
        )

    private class ListDriver(
        val projector: Projector,
        val source: ListSource,
        val engine: DefaultProjectionEngine<EventLogCheckpointState>,
    )

    private class ListSource(
        private val contextId: ContextId,
        private val positions: List<Long>,
    ) : CheckpointedEventSource {
        override val id: EventSourceId = EventSourceId(contextId.value)

        override suspend fun firstCursor(definition: ProjectorDefinition): Long = 0L

        override suspend fun lastCursor(definition: ProjectorDefinition): Long =
            positions.maxOrNull() ?: 0L

        override suspend fun replay(
            definition: ProjectorDefinition,
            from: Long,
            to: Long,
            metadata: EventMetadata,
        ): EventStream {
            val page = positions.filter { it > from && it <= to }.map { delivery(contextId, it) }
            return object : EventStream {
                private var sent = false

                override suspend fun receive(): List<ProjectedEvent>? {
                    if (sent) return null
                    sent = true
                    return page.ifEmpty { null }
                }
            }
        }

        override suspend fun sync(
            definition: ProjectorDefinition,
            cursor: Long?,
            metadata: EventMetadata,
        ): EventStream = replay(definition, cursor ?: 0L, lastCursor(definition), metadata)

        private fun delivery(contextId: ContextId, position: Long) =
            ProjectedEvent(StubEvent, contextId, position, replay = false)
    }

    private object StubEvent : Event {
        override val occurredAt: Instant = Instant.fromEpochMilliseconds(1)
    }
}
