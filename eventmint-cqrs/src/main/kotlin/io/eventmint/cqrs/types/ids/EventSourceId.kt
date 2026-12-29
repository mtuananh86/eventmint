package io.eventmint.cqrs.types.ids

import io.eventmint.core.types.ids.Identifier

/**
 * String-backed identifier for a projection [io.eventmint.cqrs.projection.source.EventSource], same pattern as
 * [io.eventmint.core.types.ids.EventId] / [io.eventmint.core.types.ids.CausationId] via [io.eventmint.core.types.ids.Identifier].
 *
 * Stable for a given logical stream across restarts. Used as [io.eventmint.cqrs.projection.source.EventSource.id].
 * Authoritative projection checkpoints use [io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore] with
 * `(projectorId, contextId, shard)`, not with this stream id.
 * Projector id and context come from [io.eventmint.cqrs.projection.ProjectorDefinition].
 * The shard comes from the runner deployment. The default shard is `1`.
 *
 * Values must be non-blank (enforced in `init`).
 */
data class EventSourceId(
    override val value: String,
) : Identifier {
    init {
        require(value.isNotBlank()) { "EventSourceId must not be blank" }
    }
}
