package io.eventmint.cqrs.postgres

import io.eventmint.cqrs.projection.ProjectorShard
import io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState
import io.eventmint.cqrs.types.ids.ProjectorId
import io.eventmint.eventlog.postgres.PostgresTestDatabase
import io.eventmint.eventlog.postgres.TestContext
import kotlinx.coroutines.runBlocking
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class PostgresProjectorCheckpointStoreTest {
    private val db = PostgresTestDatabase.dataSource
    private val store = PostgresProjectorCheckpointStore(db)
    private val projectorId = ProjectorId("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0")
    private val order = TestContext.Order.id
    private val business = TestContext.Business.id

    @BeforeTest
    fun clearCheckpoints() {
        db.connection.use { connection ->
            connection.createStatement().use {
                it.execute("TRUNCATE projector_checkpoints")
            }
        }
    }

    @Test
    fun `load returns null when the projector has never run`() = runBlocking {
        assertNull(store.load(projectorId, order))
    }

    @Test
    fun `save writes both cursors as given and load returns them`() = runBlocking {
        val state = EventLogCheckpointState(lastProcessedPosition = 4L, maxProcessedPosition = 9L)

        store.save(projectorId, order, state, "orders")

        assertEquals(state, store.load(projectorId, order))
    }

    @Test
    fun `save can rewind lastProcessedPosition while keeping the watermark`() = runBlocking {
        store.save(
            projectorId,
            order,
            EventLogCheckpointState(lastProcessedPosition = 9L, maxProcessedPosition = 9L),
            "orders",
        )

        val rewound = EventLogCheckpointState(lastProcessedPosition = 0L, maxProcessedPosition = 9L)
        store.save(projectorId, order, rewound, "orders")

        assertEquals(rewound, store.load(projectorId, order))
    }

    @Test
    fun `clear deletes only that projector and context`() = runBlocking {
        store.save(
            projectorId,
            order,
            EventLogCheckpointState(lastProcessedPosition = 3L, maxProcessedPosition = 3L),
            "orders",
        )
        store.save(
            projectorId,
            business,
            EventLogCheckpointState(lastProcessedPosition = 5L, maxProcessedPosition = 5L),
            "orders",
        )

        store.clear(projectorId, order)

        assertNull(store.load(projectorId, order))
        assertEquals(
            EventLogCheckpointState(lastProcessedPosition = 5L, maxProcessedPosition = 5L),
            store.load(projectorId, business),
        )
    }

    @Test
    fun `default load uses shard 1 and shards stay independent`() = runBlocking {
        val shard2 = ProjectorShard("2")
        store.save(
            projectorId,
            order,
            EventLogCheckpointState(lastProcessedPosition = 3L, maxProcessedPosition = 3L),
            "orders",
        )
        store.save(
            projectorId,
            order,
            EventLogCheckpointState(lastProcessedPosition = 8L, maxProcessedPosition = 8L),
            "orders",
            shard2,
        )

        assertEquals(
            EventLogCheckpointState(lastProcessedPosition = 3L, maxProcessedPosition = 3L),
            store.load(projectorId, order),
        )
        assertEquals(
            EventLogCheckpointState(lastProcessedPosition = 8L, maxProcessedPosition = 8L),
            store.load(projectorId, order, shard2),
        )

        store.clear(projectorId, order)

        assertNull(store.load(projectorId, order))
        assertEquals(
            EventLogCheckpointState(lastProcessedPosition = 8L, maxProcessedPosition = 8L),
            store.load(projectorId, order, shard2),
        )
    }
}
