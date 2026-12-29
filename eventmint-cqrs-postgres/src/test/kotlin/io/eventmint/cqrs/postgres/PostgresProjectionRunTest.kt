package io.eventmint.cqrs.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.Projector
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.projection.ProjectorDeployment
import io.eventmint.cqrs.projection.ProjectorShard
import io.eventmint.cqrs.projection.ProjectorShards
import io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState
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
import kotlinx.coroutines.supervisorScope
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class PostgresProjectionRunTest {
    private val db = PostgresTestDatabase.dataSource
    private val order = TestContext.Order
    private val business = TestContext.Business
    private val projectorId = ProjectorId("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0")
    private val driver = PostgresProjectionDriver(db) { row -> StubEvent(row.occurredAt) }

    @BeforeTest
    fun clearLog() {
        db.connection.use { connection ->
            connection.createStatement().use {
                it.execute(
                    "TRUNCATE streams, events, audits, event_log_counters, projector_checkpoints; " +
                        "ALTER SEQUENCE events_position_seq RESTART WITH 1",
                )
            }
        }
    }

    @Test
    fun `replay persists the checkpoint and a later run resumes after it`() = runBlocking {
        writeEvents(order, 3)
        val handled = AtomicInteger(0)
        val projector = countingProjector(order.id, handled)

        driver.eventLogEngine(projector, order.id).replay()

        assertEquals(3, handled.get())
        assertEquals(3L, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)

        writeEvents(order, 2, streamSuffix = "b")
        driver.eventLogEngine(projector, order.id).replay()

        assertEquals(5, handled.get())
        assertEquals(5L, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)
    }

    @Test
    fun `rebuild persists the rewind before projecting and replay resumes that rebuild`() = runBlocking {
        writeEvents(order, 3)
        val first = countingProjector(order.id, AtomicInteger())
        driver.eventLogEngine(first, order.id).replay()

        val failing = object : Projector {
            override val definition = first.definition

            override suspend fun project(events: List<ProjectedEvent>) {
                error("rebuild failed")
            }
        }
        assertFailsWith<IllegalStateException> {
            driver.eventLogEngine(failing, order.id).rebuild()
        }
        assertEquals(
            EventLogCheckpointState(lastProcessedPosition = 0L, maxProcessedPosition = 3L),
            driver.checkpointStore().load(projectorId, order.id),
        )

        val resumed = AtomicInteger(0)

        driver.eventLogEngine(countingProjector(order.id, resumed), order.id)
            .replay()

        assertEquals(3, resumed.get())
        assertEquals(3L, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)
    }

    @Test
    fun `second runner for the same projector and context fails while the first holds the lock`() = runBlocking {
        writeEvents(order, 1)
        val started = AtomicInteger(0)
        val projector = object : Projector {
            override val definition = ProjectorDefinition(
                id = projectorId,
                contextId = order.id,
                name = "orders",
            )

            override suspend fun project(events: List<ProjectedEvent>) {
                started.incrementAndGet()
                delay(400.milliseconds)
            }
        }
        val first = driver.eventLogEngine(projector, order.id, pollInterval = 50.milliseconds)
        val second = driver.eventLogEngine(projector, order.id, pollInterval = 50.milliseconds)

        val running = async(Dispatchers.Default) {
            first.replay()
        }
        while (started.get() == 0) {
            delay(20.milliseconds)
        }

        assertFailsWith<PostgresProjectorAlreadyRunningException> {
            second.replay()
        }

        first.stop()
        running.await()

        driver.eventLogEngine(countingProjector(order.id, AtomicInteger()), order.id)
            .replay()
        assertTrue(started.get() >= 1)
    }

    @Test
    fun `runners for different contexts can own their locks together`() = runBlocking {
        writeEvents(order, 1)
        writeEvents(business, 1)
        val orderHandled = AtomicInteger(0)
        val businessHandled = AtomicInteger(0)
        val orderEngine = driver.eventLogEngine(
            countingProjector(order.id, orderHandled),
            order.id,
        )
        val businessEngine = driver.eventLogEngine(
            countingProjector(business.id, businessHandled, projectorId),
            business.id,
        )

        val orderRun = async(Dispatchers.Default) {
            orderEngine.replay()
        }
        val businessRun = async(Dispatchers.Default) {
            businessEngine.replay()
        }
        orderRun.await()
        businessRun.await()

        assertEquals(1, orderHandled.get())
        assertEquals(1, businessHandled.get())
    }

    @Test
    fun `distinct shards of the same projector and context can run together`() = runBlocking {
        val shard1Stream = streamIdFor(ProjectorShard.ONE, shardCount = 2)
        val shard2Stream = streamIdFor(ProjectorShard("2"), shardCount = 2)
        writeStream(order, shard1Stream, 1)
        writeStream(order, shard2Stream, 1)
        val shard1Handled = AtomicInteger(0)
        val shard2Handled = AtomicInteger(0)
        val shard1Engine = driver.eventLogEngine(
            countingProjector(order.id, shard1Handled),
            order.id,
            deployment = ProjectorDeployment(shard = ProjectorShard.ONE, shardCount = 2),
        )
        val shard2Engine = driver.eventLogEngine(
            countingProjector(order.id, shard2Handled),
            order.id,
            deployment = ProjectorDeployment(shard = ProjectorShard("2"), shardCount = 2),
        )

        val shard1Run = async(Dispatchers.Default) {
            shard1Engine.replay()
        }
        val shard2Run = async(Dispatchers.Default) {
            shard2Engine.replay()
        }
        shard1Run.await()
        shard2Run.await()

        assertEquals(1, shard1Handled.get())
        assertEquals(1, shard2Handled.get())
        val store = driver.checkpointStore()
        assertEquals(2L, store.load(projectorId, order.id, ProjectorShard.ONE)!!.lastProcessedPosition)
        assertEquals(2L, store.load(projectorId, order.id, ProjectorShard("2"))!!.lastProcessedPosition)
    }

    @Test
    fun `second runner for the same shard fails while the first holds the lock`() = runBlocking {
        writeStream(order, streamIdFor(ProjectorShard.ONE, shardCount = 2), 1)
        val started = AtomicInteger(0)
        val projector = object : Projector {
            override val definition = ProjectorDefinition(
                id = projectorId,
                contextId = order.id,
                name = "orders",
            )

            override suspend fun project(events: List<ProjectedEvent>) {
                started.incrementAndGet()
                delay(400.milliseconds)
            }
        }
        val deployment = ProjectorDeployment(shard = ProjectorShard.ONE, shardCount = 2)
        val first = driver.eventLogEngine(
            projector,
            order.id,
            pollInterval = 50.milliseconds,
            deployment = deployment,
        )
        val second = driver.eventLogEngine(
            projector,
            order.id,
            pollInterval = 50.milliseconds,
            deployment = deployment,
        )

        val running = async(Dispatchers.Default) {
            first.replay()
        }
        while (started.get() == 0) {
            delay(20.milliseconds)
        }

        assertFailsWith<PostgresProjectorAlreadyRunningException> {
            second.replay()
        }

        first.stop()
        running.await()
        assertTrue(started.get() >= 1)
    }

    @Test
    fun `after the lock connection dies a new instance can run and the first run fails`() = runBlocking {
        supervisorScope {
            writeEvents(order, 1)
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val stalled = object : Projector {
                override val definition = ProjectorDefinition(
                    id = projectorId,
                    contextId = order.id,
                    name = "orders",
                )

                override suspend fun project(events: List<ProjectedEvent>) {
                    entered.complete(Unit)
                    release.await()
                }
            }
            val first = driver.eventLogEngine(stalled, order.id, pollInterval = 50.milliseconds)
            val running = async(Dispatchers.Default) {
                first.replay()
            }
            entered.await()
            terminateProjectorRunLocks()
            // The lock watch checks about once a second.
            delay(2.seconds)

            val resumed = AtomicInteger(0)
            driver.eventLogEngine(countingProjector(order.id, resumed), order.id)
                .replay()
            assertEquals(1, resumed.get())
            assertEquals(1L, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)

            release.complete(Unit)
            val error = runCatching { running.await() }.exceptionOrNull()
            assertTrue(error != null, "the first runner must fail after ownership loss")

            writeEvents(order, 1, streamSuffix = "b")
            val later = AtomicInteger(0)
            driver.eventLogEngine(countingProjector(order.id, later), order.id)
                .replay()
            assertEquals(1, later.get())
            assertEquals(2L, driver.checkpointStore().load(projectorId, order.id)!!.lastProcessedPosition)
        }
    }

    private fun terminateProjectorRunLocks() {
        db.connection.use { connection ->
            val pids = connection.createStatement().use { statement ->
                statement.executeQuery(
                    """
                    SELECT DISTINCT l.pid
                    FROM pg_locks l
                    JOIN pg_stat_activity a ON a.pid = l.pid
                    WHERE l.locktype = 'advisory'
                      AND l.granted
                      AND a.datname = current_database()
                      AND l.pid <> pg_backend_pid()
                    """.trimIndent(),
                ).use { rows ->
                    buildList {
                        while (rows.next()) add(rows.getInt(1))
                    }
                }
            }
            assertTrue(pids.isNotEmpty(), "expected a projector run lock connection")
            pids.forEach { pid ->
                connection.createStatement().use { statement ->
                    statement.execute("SELECT pg_terminate_backend($pid)")
                }
            }
        }
    }

    private fun writeEvents(
        context: TestContext,
        count: Int,
        streamSuffix: String = "a",
    ) {
        val streamId = UUID.nameUUIDFromBytes("${context.id.value}-$streamSuffix".toByteArray()).toString()
        writeStream(context, streamId, count)
    }

    private fun writeStream(
        context: TestContext,
        streamId: String,
        count: Int,
    ) {
        driver.creator().create(
            PostgresNewStream(
                contextId = context.id,
                streamId = streamId,
                streamType = context.streamType,
                events = (1..count).map { index ->
                    PostgresNewEvent(
                        eventId = UUID.randomUUID().toString(),
                        type = context.eventType,
                        occurredAt = Instant.now(),
                        payload = """{"n":$index}""",
                        createdBy = context.createdBy,
                    )
                },
            ),
        )
    }

    private fun streamIdFor(shard: ProjectorShard, shardCount: Int): String {
        var index = 0
        while (true) {
            val streamId = UUID.nameUUIDFromBytes("run-shard-$index".toByteArray()).toString()
            if (ProjectorShards.shardOf(streamId, shardCount) == shard) return streamId
            index++
        }
    }

    private fun countingProjector(
        contextId: ContextId,
        handled: AtomicInteger,
        id: ProjectorId = projectorId,
    ) = object : Projector {
        override val definition = ProjectorDefinition(
            id = id,
            contextId = contextId,
            name = "projection",
        )

        override suspend fun project(events: List<ProjectedEvent>) {
            handled.addAndGet(events.size)
        }
    }

    private class StubEvent(
        override val occurredAt: kotlinx.datetime.Instant,
    ) : Event
}
