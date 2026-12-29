package io.eventmint.cqrs.types.ids

import io.eventmint.core.types.ids.Identifier

/**
 * Stable, unique identity for a projector across restarts.
 *
 * Used with [EventSourceId] as the first component of
 * [io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore] keys `(this, contextId, shard)`
 * for authoritative progress. The default shard is `1`.
 */
data class ProjectorId(
    override val value: String,
) : Identifier {
    init {
        require(value.isNotBlank()) { "ProjectorId must not be blank" }
    }
}
