package io.eventmint.cqrs.projection

import io.eventmint.core.event.ProjectedEvent

/**
 * CQRS event consumer for building and maintaining read models.
 *
 * Unlike a basic [io.eventmint.core.dispatch.EventHandler], a projector participates in
 * replay, checkpointing, batching, and durable projection workflows:
 * - [RunnableProjector.replay] and [RunnableProjector.rebuild] catch up and return.
 *   [RunnableProjector.liveSync] follows the log. The engine pages one log and gap-skips.
 * - Progress is persisted in a [io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore]
 *   keyed by `(projectorId, contextId, shard)`. The default shard is `1`.
 * - [ProjectedEvent] carries the log position and a replay flag so the projector knows
 *   where each event sits and whether it was covered by an earlier run.
 *
 * Implement [project]. Wrap the projector in [SingleSourceProjector] or [BindingProjector],
 * then call [RunnableProjector.replay] or [RunnableProjector.rebuild]. Call
 * [RunnableProjector.liveSync] afterwards when the process should keep following the log.
 *
 * Use [buildEventHandler] to route each delivery to a typed handler method:
 *
 * ```kotlin
 * class OrderProjector : Projector {
 *     private val dispatcher = buildEventHandler {
 *         handle(::onOrderPlaced)
 *         handle(::onOrderCancelled)
 *     }
 *     override val definition = ProjectorDefinition(
 *         id = ProjectorId("orders"),
 *         contextId = ContextId("orders"),
 *         eventSelector = EventSelector.Types(dispatcher.handledEventTypes),
 *     )
 *     override suspend fun project(events: List<ProjectedEvent>) {
 *         dispatcher.dispatch(events)
 *     }
 *     private fun onOrderPlaced(e: OrderPlaced) { ... }
 *     private fun onOrderCancelled(e: OrderCancelled, replay: Boolean) { ... }
 * }
 * ```
 */
interface Projector {
    val definition: ProjectorDefinition

    suspend fun project(events: List<ProjectedEvent>)
}

/** Marker for saga/workflow-style projectors (same contract as [Projector]). */
interface SagaProjector : Projector
