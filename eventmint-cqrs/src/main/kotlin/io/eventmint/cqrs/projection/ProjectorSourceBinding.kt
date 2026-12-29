package io.eventmint.cqrs.projection

import io.eventmint.core.context.ContextId
import io.eventmint.cqrs.projection.checkpoint.CheckpointNotifier
import io.eventmint.cqrs.projection.engine.ProjectionEngine
import io.eventmint.cqrs.projection.source.CheckpointedEventSource

/**
 * One log bound to a projector, plus the engine that drains it.
 *
 * @param contextId Context of this log. The checkpoint row is `(projectorId, contextId, shard)`. The default shard is `1`.
 * @param source Durable log the [engine] pages.
 * @param engine Catch-up and live loop for [source]. It must call the same projector as every other binding on that [BindingProjector].
 * @param notifier Cursor hints for the live loop. Null keeps that loop on polling.
 * @param selector Event types this binding applies.
 * @param role Label for docs and metrics, such as [ProjectionRole.PRIMARY] or [ProjectionRole.FOREIGN].
 * @param order Catch-up wave when the owner uses [ProjectorRunPolicy.ORDERED].
 */
data class ProjectorSourceBinding(
    val contextId: ContextId,
    val source: CheckpointedEventSource,
    val engine: ProjectionEngine,
    val notifier: CheckpointNotifier? = null,
    val selector: EventSelector = EventSelector.All,
    val role: ProjectionRole = ProjectionRole.PRIMARY,
    val order: Int = 0,
) {
    init {
        require(order >= 0) { "order must be >= 0, got $order" }
    }
}
