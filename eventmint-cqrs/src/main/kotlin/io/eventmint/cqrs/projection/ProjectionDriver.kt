package io.eventmint.cqrs.projection

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.NotificationTopic
import io.eventmint.cqrs.projection.checkpoint.CheckpointNotifier
import io.eventmint.cqrs.projection.checkpoint.CheckpointState
import io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore
import io.eventmint.cqrs.projection.source.CheckpointedEventSource

/**
 * Plugin contract for one storage system.
 *
 * Every component reads the same `Long` log position. The store saves checkpoint state [S].
 * The app builds a [io.eventmint.cqrs.projection.engine.ProjectionEngine] from these components,
 * then starts catch-up with [RunnableProjector.replay] or [RunnableProjector.rebuild],
 * and starts the live loop with [RunnableProjector.liveSync] when the process should keep following the log.
 *
 * @param S Checkpoint state the store saves. The event-log engine uses [io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState].
 */
interface ProjectionDriver<S : CheckpointState<S>> {
    fun source(contextId: ContextId, topology: EventLogTopology): CheckpointedEventSource

    fun checkpointStore(): ProjectorCheckpointStore<S>

    fun notifier(topic: NotificationTopic): CheckpointNotifier
}
