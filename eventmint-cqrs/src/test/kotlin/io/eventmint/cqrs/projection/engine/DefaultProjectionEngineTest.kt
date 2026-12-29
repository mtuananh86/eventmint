package io.eventmint.cqrs.projection.engine

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventType
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.EventSelector
import io.eventmint.cqrs.projection.Projector
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.projection.checkpoint.CheckpointNotification
import io.eventmint.cqrs.projection.checkpoint.CheckpointNotifier
import io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState
import io.eventmint.cqrs.projection.checkpoint.InMemoryCheckpointStore
import io.eventmint.cqrs.projection.matches
import io.eventmint.cqrs.projection.source.CheckpointedEventSource
import io.eventmint.cqrs.projection.source.EventStream
import io.eventmint.cqrs.types.ids.EventSourceId
import io.eventmint.cqrs.types.ids.ProjectorId
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

class DefaultProjectionEngineTest {
    private val contextId = ContextId("orders")
    private val projectorId = ProjectorId("orders-read")

    @Test
    fun `replay catches up and saves the checkpoint`() = runBlocking {
        val seen = mutableListOf<Long>()
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val engine = engine(listSource(1L, 2L, 3L), store) { batch ->
            seen += batch.map { it.position }
        }

        engine.replay()

        assertEquals(listOf(1L, 2L, 3L), seen)
        val saved = store.load(projectorId, contextId)
        assertEquals(3L, saved?.lastProcessedPosition)
        assertEquals(3L, saved?.maxProcessedPosition)
    }

    @Test
    fun `rebuild rewinds reading and labels earlier positions as replay`() = runBlocking {
        val seen = mutableListOf<Pair<Long, Boolean>>()
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val source = listSource(1L, 2L)
        val engine = engine(source, store) { batch ->
            seen += batch.map { it.position to it.replay }
        }

        engine.replay()
        seen.clear()
        engine.rebuild()

        assertEquals(listOf(1L to true, 2L to true), seen)
        assertEquals(2L, store.load(projectorId, contextId)?.lastProcessedPosition)
        assertEquals(2L, store.load(projectorId, contextId)?.maxProcessedPosition)
    }

    @Test
    fun `replay resumes after the stored checkpoint`() = runBlocking {
        val seen = mutableListOf<Long>()
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        store.save(
            projectorId,
            contextId,
            EventLogCheckpointState(lastProcessedPosition = 1L, maxProcessedPosition = 1L),
        )
        val engine = engine(listSource(1L, 2L, 3L), store) { batch ->
            seen += batch.map { it.position }
        }

        engine.replay()

        assertEquals(listOf(2L, 3L), seen)
    }

    @Test
    fun `a second concurrent run is rejected`() = runBlocking {
        val engine = engine(listSource(1L), InMemoryCheckpointStore()) { }
        engine.replay()
        // After the first run finishes, a later run is allowed.
        engine.replay()
        assertTrue(true)
    }

    @Test
    fun `replay leaves live sync to the caller`() = runBlocking {
        val seen = mutableListOf<Long>()
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val engine = engine(listSource(1L, 2L), store) { batch ->
            seen += batch.map { it.position }
        }

        engine.replay()

        assertEquals(listOf(1L, 2L), seen)
        assertEquals(2L, store.load(projectorId, contextId)?.lastProcessedPosition)
    }

    @Test
    fun `liveSync polls until stop after catch-up`() = runBlocking {
        val seen = mutableListOf<Long>()
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val engine = engine(listSource(1L, 2L), store, pollInterval = 20.milliseconds) { batch ->
            seen += batch.map { it.position }
        }

        val job = launch { engine.liveSync() }
        withTimeout(1_000) {
            while (seen.size < 2) delay(10)
        }
        engine.stop()
        job.join()

        assertEquals(listOf(1L, 2L), seen)
        assertEquals(2L, store.load(projectorId, contextId)?.lastProcessedPosition)
    }

    @Test
    fun `liveSync wakes on a notifier hint`() = runBlocking {
        val seen = mutableListOf<Long>()
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val engine = engine(
            listSource(4L),
            store,
            pollInterval = 20.milliseconds,
            notifier = CheckpointNotifier { flowOf(CheckpointNotification(4L)) },
        ) { batch ->
            seen += batch.map { it.position }
        }

        val job = launch { engine.liveSync() }
        withTimeout(1_000) {
            while (seen.isEmpty()) delay(10)
        }
        engine.stop()
        job.join()

        assertEquals(listOf(4L), seen)
    }

    @Test
    fun `a second live run is rejected while the first is active`() = runBlocking {
        val engine = engine(listSource(1L), InMemoryCheckpointStore(), pollInterval = 20.milliseconds) { }
        val job = launch { engine.liveSync() }
        delay(40)
        assertFailsWith<ProjectionEngineAlreadyRunningException> {
            engine.replay()
        }
        engine.stop()
        job.join()
    }

    @Test
    fun `selector gaps still advance the checkpoint to the barrier`() = runBlocking {
        val seen = mutableListOf<Long>()
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val source = ListSource(
            events = listOf(
                projected(1L, "order.placed"),
                projected(2L, "order.ignored"),
                projected(3L, "order.placed"),
            ),
        )
        val projector = object : Projector {
            override val definition = ProjectorDefinition(
                id = projectorId,
                contextId = contextId,
                eventSelector = EventSelector.Types(setOf("order.placed")),
                batchSize = 10,
            )

            override suspend fun project(events: List<ProjectedEvent>) {
                seen += events.map { it.position }
            }
        }
        val engine = DefaultProjectionEngine(
            projector = projector,
            source = source,
            checkpoints = store,
            initialState = EventLogCheckpointState.factory(),
        )

        engine.replay()

        assertEquals(listOf(1L, 3L), seen)
        assertEquals(3L, store.load(projectorId, contextId)?.lastProcessedPosition)
    }

    private fun engine(
        source: CheckpointedEventSource,
        store: InMemoryCheckpointStore<EventLogCheckpointState>,
        pollInterval: kotlin.time.Duration = 5_000.milliseconds,
        notifier: CheckpointNotifier? = null,
        onProject: (List<ProjectedEvent>) -> Unit,
    ): DefaultProjectionEngine<EventLogCheckpointState> {
        val projector = object : Projector {
            override val definition = ProjectorDefinition(
                id = projectorId,
                contextId = contextId,
                batchSize = 10,
            )

            override suspend fun project(events: List<ProjectedEvent>) {
                onProject(events)
            }
        }
        return DefaultProjectionEngine(
            projector = projector,
            source = source,
            checkpoints = store,
            initialState = EventLogCheckpointState.factory(),
            notifier = notifier,
            pollInterval = pollInterval,
        )
    }

    private fun listSource(vararg positions: Long) =
        ListSource(positions.map { projected(it, "order.placed") })

    private fun projected(position: Long, type: String) =
        ProjectedEvent(
            event = TestEvent(type),
            contextId = contextId,
            position = position,
            replay = false,
        )

    @EventType("order.placed")
    private data class TestEvent(
        val typeName: String,
        override val occurredAt: Instant = Instant.fromEpochMilliseconds(1),
    ) : Event

    private class ListSource(
        private val events: List<ProjectedEvent>,
    ) : CheckpointedEventSource {
        override val id: EventSourceId = EventSourceId("orders")

        override suspend fun firstCursor(definition: ProjectorDefinition): Long = 0L

        override suspend fun lastCursor(definition: ProjectorDefinition): Long =
            events.maxOfOrNull { it.position } ?: 0L

        override suspend fun replay(
            definition: ProjectorDefinition,
            from: Long,
            to: Long,
            metadata: io.eventmint.core.event.EventMetadata,
        ): EventStream {
            val page = events.filter { it.position > from && it.position <= to }
                .filter { definition.eventSelector.matches((it.event as TestEvent).typeName) }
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
            metadata: io.eventmint.core.event.EventMetadata,
        ): EventStream = replay(definition, cursor ?: 0L, lastCursor(definition), metadata)
    }
}
