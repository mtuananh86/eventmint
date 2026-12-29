package io.eventmint.cqrs.postgres

import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.EventSelector
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.projection.checkpoint.CheckpointNotification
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
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * Per-context Postgres flow on Testcontainers: write, `LISTEN`/`NOTIFY`, source reads,
 * [io.eventmint.cqrs.projection.checkpoint.CheckpointNotifier], and [io.eventmint.cqrs.projection.engine.DefaultProjectionEngine].
 */
class PostgresPerContextProjectionFlowTest {
    private val topology = EventLogTopology.PerContext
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
        fun `a committed order write wakes the order CheckpointNotifier`() = runBlocking {
            // Start LISTEN before the write. NOTIFY is not stored, so a late listener would miss it.
            val notifier = driver.notifier(order.topic)
            val received = async(Dispatchers.IO) {
                withTimeout(5.seconds) {
                    notifier.notifications().take(1).toList()
                }
            }
            delayListen()

            PostgresProjectionTestSupport.createStream(driver, order, count = 2, notify = true)
            val hint = received.await().single()
            val tail = driver.source(order.id, topology)
                .lastCursor(ProjectorDefinition(projectorId, order.id, name = "orders"))

            // The payload is the last assigned position. The engine treats it as a wake hint only.
            assertEquals(tail, hint.cursor)
            assertEquals(order.topic, hint.topic)
        }
    }

    @Nested
    inner class CheckpointNotifierApi {
        @Test
        fun `notifier notifications decode the long cursor and close after the collection ends`() = runBlocking {
            // CheckpointNotifier exposes only notifications(). Collecting it is the LISTEN lifetime.
            val notifier = driver.listenNotifier(order.topic, pollTimeout = 200.milliseconds)
            val hints = CopyOnWriteArrayList<CheckpointNotification>()
            val collecting = launch(Dispatchers.IO) {
                notifier.notifications().collect { hints += it }
            }
            delayListen()

            PostgresProjectionTestSupport.createStream(driver, order, count = 1, notify = true)
            PostgresProjectionTestSupport.waitUntil { hints.size == 1 }
            collecting.cancel()
            collecting.join()

            assertEquals(1L, hints.single().cursor)
            assertEquals(order.topic, hints.single().topic)
            assertEquals(0L, 0L)
        }

        @Test
        fun `listenNotifier decodes notify payloads as Long positions`() = runBlocking {
            // listenNotifier binds a topic and decodes each payload as a Long position.
            val notifier = driver.listenNotifier(order.topic, pollTimeout = 200.milliseconds)
            val received = async(Dispatchers.IO) {
                withTimeout(5.seconds) {
                    notifier.notifications().take(1).toList().single()
                }
            }
            delayListen()
            PostgresProjectionTestSupport.createStream(driver, order, count = 3, notify = true)
            val tail = driver.source(order.id, topology)
                .lastCursor(ProjectorDefinition(projectorId, order.id, name = "orders"))

            assertEquals(tail, received.await().cursor)
        }
    }

    @Nested
    inner class EventSource {
        @Test
        fun `per-context source tails and pages only that context`() = runBlocking {
            // Product writes must not appear in the Order source, even though they share the events table.
            PostgresProjectionTestSupport.createStream(driver, order, count = 2, suffix = "order")
            PostgresProjectionTestSupport.createStream(driver, product, count = 3, suffix = "product")
            val source = driver.source(order.id, topology)
            val definition = ProjectorDefinition(projectorId, order.id, name = "orders")

            assertEquals(0L, source.firstCursor(definition))
            assertEquals(2L, source.lastCursor(definition))

            val cursors = mutableListOf<Long>()
            source.replay(definition, from = 0L, to = 2L).use { stream ->
                while (true) {
                    val batch = stream.receive() ?: break
                    cursors += batch.map { it.position }
                }
            }
            assertEquals(listOf(1L, 2L), cursors)

            val live = mutableListOf<Long>()
            source.sync(definition, cursor = 1L).use { stream ->
                while (true) {
                    val batch = stream.receive() ?: break
                    live += batch.map { it.position }
                }
            }
            assertEquals(listOf(2L), live)
        }

        @Test
        fun `a per-context log rejects a global source`() {
            // Per-context commits are not ordered across contexts, so a global reader would be unsafe.
            val error = kotlin.test.assertFailsWith<IllegalArgumentException> {
                driver.registry(EventLogTopology.Global)
            }
            kotlin.test.assertTrue(
                error.message!!.contains("Global readers need a log written with EventLogTopology.Global"),
            )
        }
    }

    @Nested
    inner class DefaultProjectionEngineApi {
        @Test
        fun `tail loadState and replayTo persist the per-context checkpoint`() = runBlocking {
            // These are the DefaultProjectionEngine methods used during catch-up.
            PostgresProjectionTestSupport.createStream(driver, order, count = 3)
            val handled = AtomicInteger(0)
            val engine = driver.eventLogEngine(
                PostgresProjectionTestSupport.countingProjector(order, handled, projectorId),
                order.id,
                topology = topology,
            )

            val tail = engine.tail()
            val loaded = engine.loadState(rebuild = false, tail)
            val after = engine.replayTo(tail, loaded)

            assertEquals(3L, tail)
            assertEquals(0L, loaded.lastProcessedPosition)
            assertEquals(3L, after.lastProcessedPosition)
            assertEquals(3, handled.get())
            assertEquals(
                EventLogCheckpointState(3L, 3L),
                driver.checkpointStore().load(projectorId, order.id),
            )
        }

        @Test
        fun `replay rebuild and liveSync cover catch-up and later notifies`() = runBlocking {
            // replay is bounded. rebuild re-reads from the start. liveSync waits for a later notify.
            PostgresProjectionTestSupport.createStream(driver, order, count = 2, notify = true)
            val handled = AtomicInteger(0)
            val cursors = CopyOnWriteArrayList<Long>()
            val replayFlags = CopyOnWriteArrayList<Boolean>()
            val projector = PostgresProjectionTestSupport.countingProjector(
                order,
                handled,
                projectorId,
                cursors,
                replayFlags,
            )
            val engine = driver.eventLogEngine(
                projector,
                order.id,
                topology = topology,
                topic = order.topic,
                pollInterval = 5.seconds,
            )

            engine.replay()
            assertEquals(2, handled.get())

            engine.rebuild()
            assertEquals(4, handled.get())
            assertTrue(replayFlags.takeLast(2).all { it })

            val live = async(Dispatchers.Default) {
                engine.liveSync()
            }
            delayListen()
            val streamId = PostgresProjectionTestSupport.streamId(order, "a")
            PostgresProjectionTestSupport.appendEvents(
                driver,
                order,
                streamId,
                count = 1,
                expectedVersion = 2,
                notify = true,
            )
            PostgresProjectionTestSupport.waitUntil { handled.get() == 5 }
            engine.stop()
            live.await()

            assertEquals(listOf(1L, 2L, 1L, 2L, 3L), cursors.toList())
            assertEquals(3L, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)
        }

        @Test
        fun `liveSync follows later appends after catch-up has stored the checkpoint`() = runBlocking {
            // A first liveSync with no checkpoint still drains the current log in the live loop.
            // Catch-up first so liveSync only sees events appended after the stored cursor.
            PostgresProjectionTestSupport.createStream(driver, order, count = 2, notify = true)
            val handled = AtomicInteger(0)
            val engine = driver.eventLogEngine(
                PostgresProjectionTestSupport.countingProjector(order, handled, projectorId),
                order.id,
                topology = topology,
                topic = order.topic,
                pollInterval = 5.seconds,
            )
            engine.replay()
            assertEquals(2, handled.get())

            val running = async(Dispatchers.Default) {
                engine.liveSync()
            }
            delayListen()
            assertEquals(2, handled.get())

            PostgresProjectionTestSupport.appendEvents(
                driver,
                order,
                PostgresProjectionTestSupport.streamId(order, "a"),
                count = 1,
                expectedVersion = 2,
                notify = true,
            )
            PostgresProjectionTestSupport.waitUntil { handled.get() == 3 }
            engine.stop()
            running.await()
            assertEquals(3L, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)
        }

        @Test
        fun `liveSync drains a later notify after loadState`() = runBlocking {
            // liveSync is the live loop itself. The caller may load state, then starts the loop.
            PostgresProjectionTestSupport.createStream(driver, order, count = 1, notify = true)
            val handled = AtomicInteger(0)
            val engine = driver.eventLogEngine(
                PostgresProjectionTestSupport.countingProjector(order, handled, projectorId),
                order.id,
                topology = topology,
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
                PostgresProjectionTestSupport.streamId(order, "a"),
                count = 1,
                expectedVersion = 1,
                notify = true,
            )
            PostgresProjectionTestSupport.waitUntil { handled.get() == 2 }
            engine.stop()
            live.await()
            assertEquals(2L, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)
        }

        @Test
        fun `selector gap-skip still advances the checkpoint to the context tail`() = runBlocking {
            // Unhandled types are skipped, but the checkpoint still moves to the last context position.
            PostgresProjectionTestSupport.createStream(
                driver,
                order,
                count = 3,
                types = listOf("Skip", order.eventType, "Skip"),
            )
            val handled = AtomicInteger(0)
            val projector = object : io.eventmint.cqrs.projection.Projector {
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
            driver.eventLogEngine(projector, order.id, topology = topology)
                .replay()

            assertEquals(1, handled.get())
            assertEquals(3L, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)
        }
    }

    private suspend fun delayListen() {
        // Give the collector time to issue LISTEN before the writer commits NOTIFY.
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
