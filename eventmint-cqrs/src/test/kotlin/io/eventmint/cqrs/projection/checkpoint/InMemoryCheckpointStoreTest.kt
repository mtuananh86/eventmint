package io.eventmint.cqrs.projection.checkpoint

import io.eventmint.core.context.ContextId
import io.eventmint.cqrs.projection.ProjectorShard
import io.eventmint.cqrs.types.ids.ProjectorId
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class InMemoryCheckpointStoreTest {
    @Test
    fun `load returns null for unknown key`() = runTest {
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val pid = ProjectorId("product-indexer")
        val ctx = ContextId("product-ctx")

        assertNull(store.load(pid, ctx))
    }

    @Test
    fun `save round trip and clear removes key`() = runTest {
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val pid = ProjectorId("product-indexer")
        val ctx = ContextId("product-ctx")
        val state = EventLogCheckpointState(lastProcessedPosition = 42L, maxProcessedPosition = 50L)

        store.save(pid, ctx, state)
        assertEquals(state, store.load(pid, ctx))
        store.clear(pid, ctx)
        assertNull(store.load(pid, ctx))
    }

    @Test
    fun `isolates checkpoints per projector and context`() = runTest {
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val p1 = ProjectorId("merchant-reports")
        val p2 = ProjectorId("merchant-risk")
        val c1 = ContextId("merchant-ctx-a")
        val c2 = ContextId("merchant-ctx-b")

        store.save(p1, c1, state(1L))
        store.save(p1, c2, state(2L))
        store.save(p2, c1, state(3L))

        assertEquals(state(1L), store.load(p1, c1))
        assertEquals(state(2L), store.load(p1, c2))
        assertEquals(state(3L), store.load(p2, c1))
        assertNull(store.load(p2, c2))
    }

    @Test
    fun `isolates checkpoints per shard and defaults to shard 1`() = runTest {
        val store = InMemoryCheckpointStore<EventLogCheckpointState>()
        val pid = ProjectorId("orders")
        val ctx = ContextId("order-ctx")
        val shard2 = ProjectorShard("2")

        store.save(pid, ctx, state(1L))
        store.save(pid, ctx, state(8L), shard = shard2)

        assertEquals(state(1L), store.load(pid, ctx))
        assertEquals(state(1L), store.load(pid, ctx, ProjectorShard.ONE))
        assertEquals(state(8L), store.load(pid, ctx, shard2))
        store.clear(pid, ctx)
        assertNull(store.load(pid, ctx))
        assertEquals(state(8L), store.load(pid, ctx, shard2))
    }

    private fun state(cursor: Long) = EventLogCheckpointState(cursor, cursor)
}
