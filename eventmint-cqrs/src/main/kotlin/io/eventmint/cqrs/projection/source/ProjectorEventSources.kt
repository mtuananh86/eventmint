package io.eventmint.cqrs.projection.source

import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.ProjectorDefinition
import io.eventmint.cqrs.types.ids.EventSourceId

/**
 * Shared root for projection [EventSource] adapters (identity + [close]).
 * Runners own closing instances they open.
 *
 * [id] is a stable [EventSourceId] for this logical stream
 * (same value across restarts for the same backing feed).
 *
 * Authoritative projection checkpoints use [io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore]
 * with `(projectorId, contextId, shard)`. Projector id and context come from [ProjectorDefinition].
 * The shard comes from the runner deployment. That key is independent of this stream [id].
 * The default shard is `1`.
 */
interface EventSource : AutoCloseable {
    val id: EventSourceId

    override fun close() {}
}

/**
 * Async stream of [ProjectedEvent] pages for one open read session.
 * Returns null when exhausted or closed.
 */
interface EventStream : AutoCloseable {
    suspend fun receive(): List<ProjectedEvent>?

    override fun close() {}
}

/**
 * Live / non-checkpointed feed (dispatcher, bus, pub/sub, …).
 *
 * [id] still identifies the adapter instance for logging and symmetry
 * with checkpointed sources; sync-only runners do not persist framework
 * checkpoints for these sources.
 */
interface SyncEventSource : EventSource {
    suspend fun sync(
        definition: ProjectorDefinition,
        metadata: EventMetadata = EmptyEventMetadata,
    ): EventStream
}

/**
 * Durable log read by `Long` position.
 *
 * Checkpoints are saved by the engine in a
 * [io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore] keyed by
 * `(projectorId, contextId, shard)`, not by this source's [id]. The default shard is `1`.
 * The shard comes from the runner deployment. When the source is shard-scoped, it delivers
 * only events assigned to that deployment shard.
 */
interface CheckpointedEventSource : EventSource {
    /** Position before the first event of this log. Usually `0`. */
    suspend fun firstCursor(definition: ProjectorDefinition): Long

    /** Highest position currently in this log. Catch-up snapshots it once as the barrier. */
    suspend fun lastCursor(definition: ProjectorDefinition): Long

    /**
     * Events with a position strictly after [from] and at most [to], in ascending order.
     * Every event matching the projector selector in that range must be returned.
     */
    suspend fun replay(
        definition: ProjectorDefinition,
        from: Long,
        to: Long,
        metadata: EventMetadata = EmptyEventMetadata,
    ): EventStream

    /** Events strictly after [cursor] up to the current tail. A null [cursor] starts at [firstCursor]. */
    suspend fun sync(
        definition: ProjectorDefinition,
        cursor: Long? = null,
        metadata: EventMetadata = EmptyEventMetadata,
    ): EventStream
}
