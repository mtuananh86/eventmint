package io.eventmint.cqrs.postgres

import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.EventSelector
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState
import io.eventmint.cqrs.types.ids.ProjectorId
import io.eventmint.eventlog.postgres.TestContext
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Nested
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * Global Postgres flow on Testcontainers. Positions are one shared sequence.
 * Per-context readers stay valid on a globally written log. Global readers see every context.
 */
class PostgresGlobalProjectionFlowTest {
    private val topology = EventLogTopology.Global
    private val driver = PostgresProjectionTestSupport.driver(topology)
    private val order = TestContext.Order
    private val product = TestContext.Product
    private val projectorId = ProjectorId("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0")

    @BeforeTest
    fun clearLog() {
        PostgresProjectionTestSupport.clearLog()
    }

    @Nested
    inner class WriteAndNotify {
        @Test
        fun `a committed global write wakes that context CheckpointNotifier`() = runBlocking {
            // LISTEN starts before either write. Product is written last, so its hint is the shared tail.
            val notifier = driver.notifier(product.topic)
            val received = async(Dispatchers.IO) {
                withTimeout(5.seconds) {
                    notifier.notifications().take(1).toList()
                }
            }
            delayListen()

            PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order", notify = true)
            PostgresProjectionTestSupport.createStream(driver, product, count = 1, suffix = "product", notify = true)
            val hint = received.await().single()
            val tail = driver.source(product.id, EventLogTopology.Global)
                .lastCursor(ProjectorDefinition(projectorId, product.id, name = "products"))

            // Product wrote last, so the payload is the shared sequence tail.
            assertEquals(tail, hint.cursor)
            assertEquals(product.topic, hint.topic)
        }
    }

    @Nested
    inner class CheckpointNotifierApi {
        @Test
        fun `global notifier collect decode and cancel still follow CheckpointNotifier`() = runBlocking {
            // Order listens on its own channel. The Product write must not deliver a hint here.
            val notifier = driver.listenNotifier(order.topic, pollTimeout = 200.milliseconds)
            val cursors = CopyOnWriteArrayList<Long>()
            val collecting = launch(Dispatchers.IO) {
                notifier.notifications().collect { cursors += it.cursor }
            }
            delayListen()
            PostgresProjectionTestSupport.createStream(driver, product, count = 1, suffix = "product", notify = true)
            PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order", notify = true)
            PostgresProjectionTestSupport.waitUntil { cursors.isNotEmpty() }
            collecting.cancel()
            collecting.join()

            assertEquals(listOf(2L), cursors.toList())
        }
    }

    @Nested
    inner class EventSource {
        @Test
        fun `global source reads every context while a per-context source still filters`() = runBlocking {
            // A globally written log can be read with either topology. Per-context still filters by context id.
            PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order")
            PostgresProjectionTestSupport.createStream(driver, product, count = 1, suffix = "product")
            val definition = ProjectorDefinition(projectorId, order.id, name = "orders")
            val global = driver.source(order.id, EventLogTopology.Global)
            val perContext = driver.source(order.id, EventLogTopology.PerContext)

            assertEquals("global", global.id.value)
            assertEquals(2L, global.lastCursor(definition))
            assertEquals(1L, perContext.lastCursor(definition))

            val globalCursors = readCursors(global, definition, to = 2L)
            val contextCursors = readCursors(perContext, definition, to = 1L)
            assertEquals(listOf(1L, 2L), globalCursors)
            assertEquals(listOf(1L), contextCursors)

            val afterFirst = mutableListOf<Long>()
            global.sync(definition, cursor = 1L).use { stream ->
                while (true) {
                    val batch = stream.receive() ?: break
                    afterFirst += batch.map { it.position }
                }
            }
            assertEquals(listOf(2L), afterFirst)
        }
    }

    @Nested
    inner class DefaultProjectionEngineApi {
        @Test
        fun `tail loadState and replayTo use the global tail for an order projector`() = runBlocking {
            // Global readers page the shared sequence. The selector keeps only OrderPlaced.
            PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order")
            PostgresProjectionTestSupport.createStream(driver, product, count = 1, suffix = "product")
            val handled = AtomicInteger(0)
            val projector = orderProjector(handled)
            val engine = driver.eventLogEngine(
                projector,
                order.id,
                topology = EventLogTopology.Global,
            )

            val tail = engine.tail()
            val loaded = engine.loadState(rebuild = false, tail)
            val after = engine.replayTo(tail, loaded)

            assertEquals(2L, tail)
            assertEquals(1, handled.get())
            assertEquals(2L, after.lastProcessedPosition)
            assertEquals(
                EventLogCheckpointState(2L, 2L),
                driver.checkpointStore().load(projectorId, order.id),
            )
        }

        @Test
        fun `replay rebuild and liveSync project global writes and resume from the checkpoint`() = runBlocking {
            // Rebuild replays the first Order event. liveSync then waits for LISTEN and projects the append.
            PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order", notify = true)
            val handled = AtomicInteger(0)
            val engine = driver.eventLogEngine(
                orderProjector(handled),
                order.id,
                topology = EventLogTopology.Global,
                topic = order.topic,
                pollInterval = 5.seconds,
            )

            engine.replay()
            assertEquals(1, handled.get())

            engine.rebuild()
            assertEquals(2, handled.get())

            val live = async(Dispatchers.Default) { engine.liveSync() }
            delayListen()
            PostgresProjectionTestSupport.appendEvents(
                driver,
                order,
                PostgresProjectionTestSupport.streamId(order, "order"),
                count = 1,
                expectedVersion = 1,
                notify = true,
            )
            PostgresProjectionTestSupport.waitUntil { handled.get() == 3 }
            engine.stop()
            live.await()
            val tail = driver.source(order.id, EventLogTopology.Global)
                .lastCursor(orderProjector(AtomicInteger()).definition)
            assertEquals(tail, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)
        }

        @Test
        fun `liveSync on a global log follows later notifies after catch-up`() = runBlocking {
            // Catch-up first so liveSync only sees the later append, not the create backlog.
            PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order", notify = true)
            val handled = AtomicInteger(0)
            val engine = driver.eventLogEngine(
                orderProjector(handled),
                order.id,
                topology = EventLogTopology.Global,
                topic = order.topic,
                pollInterval = 5.seconds,
            )
            engine.replay()
            assertEquals(1, handled.get())

            val running = async(Dispatchers.Default) { engine.liveSync() }
            delayListen()
            assertEquals(1, handled.get())
            PostgresProjectionTestSupport.appendEvents(
                driver,
                order,
                PostgresProjectionTestSupport.streamId(order, "order"),
                count = 1,
                expectedVersion = 1,
                notify = true,
            )
            PostgresProjectionTestSupport.waitUntil { handled.get() == 2 }
            engine.stop()
            running.await()
        }

        @Test
        fun `liveSync on a global log drains a later Order append`() = runBlocking {
            // Global liveSync still keys the checkpoint by the Order context. The selector keeps only Order events.
            PostgresProjectionTestSupport.createStream(driver, order, count = 1, suffix = "order", notify = true)
            val handled = AtomicInteger(0)
            val engine = driver.eventLogEngine(
                orderProjector(handled),
                order.id,
                topology = EventLogTopology.Global,
                topic = order.topic,
                pollInterval = 5.seconds,
            )
            engine.replay()
            val loaded = engine.loadState(rebuild = false, engine.tail())
            val live = async(Dispatchers.Default) { engine.liveSync() }
            delayListen()
            PostgresProjectionTestSupport.appendEvents(
                driver,
                order,
                PostgresProjectionTestSupport.streamId(order, "order"),
                count = 1,
                expectedVersion = 1,
                notify = true,
            )
            PostgresProjectionTestSupport.waitUntil { handled.get() == 2 }
            engine.stop()
            live.await()
        }
    }

    private fun orderProjector(handled: AtomicInteger) =
        object : io.eventmint.cqrs.projection.Projector {
            override val definition = ProjectorDefinition(
                id = projectorId,
                contextId = order.id,
                name = "orders",
                eventSelector = EventSelector.Types(setOf(order.eventType)),
            )

            override suspend fun project(
                events: List<ProjectedEvent>,
            ) {
                handled.addAndGet(events.size)
            }
        }

    private suspend fun readCursors(
        source: io.eventmint.cqrs.projection.source.CheckpointedEventSource,
        definition: ProjectorDefinition,
        to: Long,
    ): List<Long> {
        val cursors = mutableListOf<Long>()
        source.replay(definition, from = 0L, to = to).use { stream ->
            while (true) {
                val batch = stream.receive() ?: break
                cursors += batch.map { it.position }
            }
        }
        return cursors
    }

    private suspend fun delayListen() {
        PostgresProjectionTestSupport.waitUntil {
            PostgresProjectionTestSupport.db.connection.use { connection ->
                connection.createStatement().use { statement ->
                    statement.executeQuery(
                        "SELECT count(*) FROM pg_stat_activity " +
                            "WHERE datname = current_database() AND query ILIKE 'LISTEN %'",
                    ).use { rows ->
                        rows.next()
                        rows.getInt(1) > 0
                    }
                }
            }
        }
    }
}
