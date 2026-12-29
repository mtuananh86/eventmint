package io.eventmint.cqrs.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.Projector
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.types.ids.ProjectorId
import io.eventmint.eventlog.postgres.PostgresNewEvent
import io.eventmint.eventlog.postgres.PostgresNewStream
import io.eventmint.eventlog.postgres.PostgresTestDatabase
import io.eventmint.eventlog.postgres.TestContext
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.io.PrintWriter
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.Statement
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

class PostgresListenLifecycleTest {
    private val tracking = ListenTrackingDataSource(PostgresTestDatabase.dataSource)
    private val order = TestContext.Order
    private val projectorId = ProjectorId("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0")
    private val driver = PostgresProjectionDriver(tracking) { row -> StubEvent(row.occurredAt) }

    @BeforeTest
    fun clearLog() {
        tracking.listenCount.set(0)
        PostgresTestDatabase.dataSource.connection.use { connection ->
            connection.createStatement().use {
                it.execute(
                    "TRUNCATE streams, events, audits, event_log_counters, projector_checkpoints; " +
                        "ALTER SEQUENCE events_position_seq RESTART WITH 1",
                )
            }
        }
    }

    @Test
    fun `building an engine with a topic does not LISTEN`() {
        driver.eventLogEngine(
            projector = countingProjector(AtomicInteger()),
            contextId = order.id,
            topic = order.topic,
        )

        assertEquals(0, tracking.listenCount.get())
    }

    @Test
    fun `replay and rebuild do not LISTEN`() = runBlocking {
        writeEvents(1)
        val engine = driver.eventLogEngine(
            projector = countingProjector(AtomicInteger()),
            contextId = order.id,
            topic = order.topic,
        )

        engine.replay()
        assertEquals(0, tracking.listenCount.get())

        engine.rebuild()
        assertEquals(0, tracking.listenCount.get())
    }

    @Test
    fun `liveSync LISTENs after catch-up and closes when live sync ends`() = runBlocking {
        writeEvents(1)
        val inCatchUp = CompletableDeferred<Unit>()
        val releaseCatchUp = CompletableDeferred<Unit>()
        val projector = object : Projector {
            override val definition = ProjectorDefinition(
                id = projectorId,
                contextId = order.id,
                name = "orders",
            )

            override suspend fun project(events: List<ProjectedEvent>) {
                if (!inCatchUp.isCompleted) {
                    inCatchUp.complete(Unit)
                    releaseCatchUp.await()
                }
            }
        }
        val engine = driver.eventLogEngine(
            projector = projector,
            contextId = order.id,
            topic = order.topic,
            pollInterval = 50.milliseconds,
        )

        val running = async(Dispatchers.Default) {
            engine.replay()
            engine.liveSync()
        }
        inCatchUp.await()
        assertEquals(0, tracking.listenCount.get(), "catch-up must not LISTEN")

        releaseCatchUp.complete(Unit)
        waitUntil { tracking.listenCount.get() == 1 }
        assertEquals(1, tracking.listenCount.get())

        engine.stop()
        running.await()
        waitUntil { tracking.listenCount.get() == 0 }
        assertEquals(0, tracking.listenCount.get())
    }

    @Test
    fun `liveSync opens a fresh LISTEN and closes it when live sync ends`() = runBlocking {
        writeEvents(1)
        val engine = driver.eventLogEngine(
            projector = countingProjector(AtomicInteger()),
            contextId = order.id,
            topic = order.topic,
            pollInterval = 50.milliseconds,
        )

        engine.replay()
        assertEquals(0, tracking.listenCount.get())

        val first = async(Dispatchers.Default) { engine.liveSync() }
        waitUntil { tracking.listenCount.get() == 1 }
        engine.stop()
        first.await()
        waitUntil { tracking.listenCount.get() == 0 }

        val second = async(Dispatchers.Default) { engine.liveSync() }
        waitUntil { tracking.listenCount.get() == 1 }
        engine.stop()
        second.await()
        waitUntil { tracking.listenCount.get() == 0 }
        assertEquals(0, tracking.listenCount.get())
    }

    private suspend fun waitUntil(condition: () -> Boolean) {
        repeat(100) {
            if (condition()) return
            delay(20.milliseconds)
        }
        assertTrue(condition(), "condition was not reached")
    }

    private fun writeEvents(count: Int) {
        val streamId = UUID.nameUUIDFromBytes("${order.id.value}-listen".toByteArray()).toString()
        driver.creator().create(
            PostgresNewStream(
                contextId = order.id,
                streamId = streamId,
                streamType = order.streamType,
                events = (1..count).map { index ->
                    PostgresNewEvent(
                        eventId = UUID.randomUUID().toString(),
                        type = order.eventType,
                        occurredAt = Instant.now(),
                        payload = """{"n":$index}""",
                        createdBy = order.createdBy,
                    )
                },
            ),
        )
    }

    private fun countingProjector(handled: AtomicInteger) = object : Projector {
        override val definition = ProjectorDefinition(
            id = projectorId,
            contextId = order.id,
            name = "orders",
        )

        override suspend fun project(events: List<ProjectedEvent>) {
            handled.addAndGet(events.size)
        }
    }

    private class StubEvent(
        override val occurredAt: kotlinx.datetime.Instant,
    ) : Event

    private class ListenTrackingDataSource(
        private val inner: DataSource,
    ) : DataSource by inner {
        val listenCount = AtomicInteger(0)

        override fun getConnection(): Connection = track(inner.connection)

        override fun getConnection(username: String?, password: String?): Connection =
            track(inner.getConnection(username, password))

        private fun track(connection: Connection): Connection {
            var listening = false
            return Proxy.newProxyInstance(
                Connection::class.java.classLoader,
                arrayOf(Connection::class.java),
            ) { _, method, args ->
                when (method.name) {
                    "createStatement" -> {
                        val statement = method.invoke(connection, *(args ?: emptyArray())) as Statement
                        trackStatement(statement) {
                            if (!listening) {
                                listening = true
                                listenCount.incrementAndGet()
                            }
                        }
                    }

                    "close" -> {
                        if (listening) {
                            listening = false
                            listenCount.decrementAndGet()
                        }
                        method.invoke(connection, *(args ?: emptyArray()))
                    }

                    else -> {
                        method.invoke(connection, *(args ?: emptyArray()))
                    }
                }
            } as Connection
        }

        private fun trackStatement(statement: Statement, onListen: () -> Unit): Statement =
            Proxy.newProxyInstance(
                Statement::class.java.classLoader,
                arrayOf(Statement::class.java),
            ) { _, method, args ->
                val sql = args?.getOrNull(0) as? String
                if (method.name == "execute" && sql?.startsWith("LISTEN") == true) {
                    onListen()
                }
                method.invoke(statement, *(args ?: emptyArray()))
            } as Statement

        override fun getLogWriter(): PrintWriter? = inner.logWriter

        override fun setLogWriter(out: PrintWriter?) {
            inner.logWriter = out
        }
    }
}
