package io.eventmint.cqrs.projection

import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.engine.ProjectionEngine

/**
 * One [Projector] and one [ProjectionEngine].
 *
 * [project] forwards the batch to [projector].
 * [replay], [rebuild], and [liveSync] start [engine].
 */
class SingleSourceProjector(
    private val projector: Projector,
    private val engine: ProjectionEngine,
) : RunnableProjector {
    override val definition: ProjectorDefinition
        get() = projector.definition

    override suspend fun project(events: List<ProjectedEvent>) {
        projector.project(events)
    }

    override suspend fun replay() {
        engine.replay()
    }

    override suspend fun rebuild() {
        engine.rebuild()
    }

    override suspend fun liveSync() {
        engine.liveSync()
    }
}
