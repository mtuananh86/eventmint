package io.eventmint.cqrs.projection

import io.eventmint.core.config.Config
import io.eventmint.core.context.ContextId
import io.eventmint.cqrs.types.ids.ProjectorId

/**
 * Static configuration for one projector (identity, bounded context, batching, optional [config]).
 *
 * [id] is the stable technical identifier used as the projector side of checkpoint keys.
 * [name] is the human-readable label displayed in logs, consoles, and DB records.
 * Each [io.eventmint.cqrs.projection.source.EventSource] supplies an
 * [io.eventmint.cqrs.types.ids.EventSourceId] for the stream side.
 * Checkpoints use `(id, contextId, shard)`. The shard comes from [ProjectorDeployment], not from this definition.
 *
 * [config] holds startup adapter settings. Runtime caller data stays in attributes on the request.
 */
data class ProjectorDefinition(
    val id: ProjectorId,
    val contextId: ContextId,
    val name: String = id.value,
    val eventSelector: EventSelector = EventSelector.All,
    val batchSize: Int = 100,
    val config: Config = Config.empty(),
)
