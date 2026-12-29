package io.eventmint.cqrs.projection.checkpoint

import io.eventmint.core.context.ContextId
import io.eventmint.cqrs.projection.ProjectorShard
import io.eventmint.cqrs.types.ids.ProjectorId
import java.util.concurrent.ConcurrentHashMap

/**
 * Persistence for projector [CheckpointState] values keyed
 * by `(projectorId, contextId, shard)`.
 * [projectorId] and [contextId] come from [io.eventmint.cqrs.projection.ProjectorDefinition].
 * [shard] comes from the runner deployment. The default [shard] is [ProjectorShard.ONE].
 * One live runner owns that key.
 *
 * Implementations remain stateless from the caller’s perspective: only [load], [save],
 * and [clear] define behavior. [save] also takes [name], stored by adapters that keep a
 * subscription-style row. Timestamps stay store-private.
 *
 * @param S Checkpoint state this store saves. Each store maps its fields to its own columns or document.
 */
interface ProjectorCheckpointStore<S : CheckpointState<S>> {
    suspend fun load(
        projectorId: ProjectorId,
        contextId: ContextId,
        shard: ProjectorShard = ProjectorShard.ONE,
    ): S?

    suspend fun save(
        projectorId: ProjectorId,
        contextId: ContextId,
        checkpoint: S,
        name: String = projectorId.value,
        shard: ProjectorShard = ProjectorShard.ONE,
    )

    suspend fun clear(
        projectorId: ProjectorId,
        contextId: ContextId,
        shard: ProjectorShard = ProjectorShard.ONE,
    )
}

/** In-memory [ProjectorCheckpointStore] for tests and dev. States are immutable, so they are stored as given. */
class InMemoryCheckpointStore<S : CheckpointState<S>> : ProjectorCheckpointStore<S> {
    private data class Key(
        val projectorId: ProjectorId,
        val contextId: ContextId,
        val shard: ProjectorShard,
    )

    private val map = ConcurrentHashMap<Key, S>()

    override suspend fun load(
        projectorId: ProjectorId,
        contextId: ContextId,
        shard: ProjectorShard,
    ): S? = map[Key(projectorId, contextId, shard)]

    override suspend fun save(
        projectorId: ProjectorId,
        contextId: ContextId,
        checkpoint: S,
        name: String,
        shard: ProjectorShard,
    ) {
        map[Key(projectorId, contextId, shard)] = checkpoint
    }

    /** Saves [checkpoint] and uses [projectorId] as the subscription name. */
    suspend fun save(
        projectorId: ProjectorId,
        contextId: ContextId,
        checkpoint: S,
        shard: ProjectorShard = ProjectorShard.ONE,
    ) {
        save(projectorId, contextId, checkpoint, projectorId.value, shard)
    }

    override suspend fun clear(
        projectorId: ProjectorId,
        contextId: ContextId,
        shard: ProjectorShard,
    ) {
        map.remove(Key(projectorId, contextId, shard))
    }
}
