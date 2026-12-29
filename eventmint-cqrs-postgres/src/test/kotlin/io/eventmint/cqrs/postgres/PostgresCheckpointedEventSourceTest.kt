package io.eventmint.cqrs.postgres

import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.EventSelector
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.projection.ProjectorDeployment
import io.eventmint.cqrs.projection.ProjectorShard
import io.eventmint.cqrs.projection.ProjectorShards
import io.eventmint.cqrs.projection.source.CheckpointedEventSource
import io.eventmint.cqrs.types.ids.ProjectorId
import io.eventmint.eventlog.postgres.PostgresNewEvent
import io.eventmint.eventlog.postgres.PostgresNewStream
import io.eventmint.eventlog.postgres.PostgresTestDatabase
import io.eventmint.eventlog.postgres.TestContext
import kotlinx.coroutines.runBlocking
import java.time.Instant
import java.util.UUID
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class PostgresCheckpointedEventSourceTest {
    private val db = PostgresTestDatabase.dataSource
    private val order = TestContext.Order
    private val driver = PostgresProjectionDriver(db) { row -> StubEvent(row.occurredAt, row.type) }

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
    fun `replay pages the log with one stream and returns every matching event`() = runBlocking {
        writeEvents(listOf("OrderPlaced", "OrderPlaced", "OrderPlaced", "OrderPlaced", "OrderPlaced"))
        val source = driver.source(order.id, EventLogTopology.PerContext)
        val definition = definition(batchSize = 2)
        val cursors = mutableListOf<Long>()

        source.replay(
            definition,
            from = 0L,
            to = source.lastCursor(definition),
            metadata = EmptyEventMetadata,
        ).use { stream ->
            while (true) {
                val batch = stream.receive() ?: break
                cursors += batch.map { it.position }
            }
            assertNull(stream.receive())
        }

        assertEquals(listOf(1L, 2L, 3L, 4L, 5L), cursors)
    }

    @Test
    fun `replay advances past filtered rows so a later page does not reread them`() = runBlocking {
        writeEvents(listOf("Skip", "Skip", "OrderPlaced", "Skip", "OrderPlaced"))
        val source = driver.source(order.id, EventLogTopology.PerContext)
        val definition = definition(batchSize = 2, types = setOf("OrderPlaced"))
        val deliveries = mutableListOf<ProjectedEvent>()

        source.replay(definition, from = 0L, to = 5L, metadata = EmptyEventMetadata).use { stream ->
            while (true) {
                val batch = stream.receive() ?: break
                deliveries += batch
            }
        }

        assertEquals(listOf(3L, 5L), deliveries.map { it.position })
        assertEquals(listOf("OrderPlaced", "OrderPlaced"), deliveries.map { (it.event as StubEvent).type })
    }

    @Test
    fun `default shard 1 reads every stream`() = runBlocking {
        writeEvents(listOf("OrderPlaced"), streamId = streamIdFor(ProjectorShard.ONE, shardCount = 2))
        writeEvents(listOf("OrderPlaced"), streamId = streamIdFor(ProjectorShard("2"), shardCount = 2))
        val source = driver.source(order.id, EventLogTopology.PerContext)
        val definition = definition(batchSize = 10)

        val deliveries = readAll(source, definition)

        assertEquals(2, deliveries.size)
        assertEquals(ProjectorShard.ONE, ProjectorDeployment.SINGLE.shard)
        assertEquals(1, ProjectorDeployment.SINGLE.shardCount)
    }

    @Test
    fun `each shard reads only streams assigned to it`() = runBlocking {
        val shard1Stream = streamIdFor(ProjectorShard.ONE, shardCount = 2)
        val shard2Stream = streamIdFor(ProjectorShard("2"), shardCount = 2)
        writeEvents(listOf("OrderPlaced"), streamId = shard1Stream)
        writeEvents(listOf("OrderPlaced"), streamId = shard2Stream)
        val definition = definition(batchSize = 10)
        val shard1Source = driver.source(
            order.id,
            EventLogTopology.PerContext,
            ProjectorDeployment(shard = ProjectorShard.ONE, shardCount = 2),
        )
        val shard2Source = driver.source(
            order.id,
            EventLogTopology.PerContext,
            ProjectorDeployment(shard = ProjectorShard("2"), shardCount = 2),
        )

        val shard1Deliveries = readAll(shard1Source, definition)
        val shard2Deliveries = readAll(shard2Source, definition)

        assertEquals(1, shard1Deliveries.size)
        assertEquals(1, shard2Deliveries.size)
        assertEquals(listOf(1L, 2L).sorted(), (shard1Deliveries + shard2Deliveries).map { it.position }.sorted())
        assertEquals(shard1Source.lastCursor(definition), shard2Source.lastCursor(definition))
    }

    private suspend fun readAll(
        source: CheckpointedEventSource,
        definition: ProjectorDefinition,
    ): List<ProjectedEvent> {
        val deliveries = mutableListOf<ProjectedEvent>()
        source.replay(
            definition,
            from = 0L,
            to = source.lastCursor(definition),
            metadata = EmptyEventMetadata,
        ).use { stream ->
            while (true) {
                val batch = stream.receive() ?: break
                deliveries += batch
            }
        }
        return deliveries
    }

    private fun writeEvents(types: List<String>, streamId: String = UUID.randomUUID().toString()) {
        driver.creator().create(
            PostgresNewStream(
                contextId = order.id,
                streamId = streamId,
                streamType = order.streamType,
                events = types.map { type ->
                    PostgresNewEvent(
                        eventId = UUID.randomUUID().toString(),
                        type = type,
                        occurredAt = Instant.now(),
                        payload = """{"n":1}""",
                        createdBy = order.createdBy,
                    )
                },
            ),
        )
    }

    private fun streamIdFor(shard: ProjectorShard, shardCount: Int): String {
        var index = 0
        while (true) {
            val streamId = UUID.nameUUIDFromBytes("shard-stream-$index".toByteArray()).toString()
            if (ProjectorShards.shardOf(streamId, shardCount) == shard) return streamId
            index++
        }
    }

    private fun definition(
        batchSize: Int,
        types: Set<String>? = null,
    ) = ProjectorDefinition(
        id = ProjectorId("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"),
        contextId = order.id,
        name = "orders",
        eventSelector = types?.let { EventSelector.Types(it) } ?: EventSelector.All,
        batchSize = batchSize,
    )

    private class StubEvent(
        override val occurredAt: kotlinx.datetime.Instant,
        val type: String,
    ) : Event
}
