package io.eventmint.cqrs.projection

import io.eventmint.core.event.ProjectedEvent
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope

/**
 * One entry in a [CompositeProjector].
 *
 * @param projector Projector to start and to receive routed batches.
 * @param role Label for docs and metrics.
 * @param order Catch-up wave when the composite uses [ProjectorRunPolicy.ORDERED].
 */
data class ProjectorEntry(
    val projector: RunnableProjector,
    val role: ProjectionRole = ProjectionRole.PRIMARY,
    val order: Int = 0,
) {
    init {
        require(order >= 0) { "order must be >= 0, got $order" }
    }
}

/**
 * Several [RunnableProjector] entries started as one unit.
 *
 * [project] sends each delivery to the entry whose [Projector.definition] context matches
 * [ProjectedEvent.contextId]. A delivery with no matching entry is skipped.
 *
 * [replay] and [rebuild] stop after catch-up. Call [liveSync] afterwards to follow every entry together.
 */
class CompositeProjector(
    override val definition: ProjectorDefinition,
    private val entries: List<ProjectorEntry>,
    private val policy: ProjectorRunPolicy = ProjectorRunPolicy.ORDERED,
) : RunnableProjector {
    init {
        require(entries.isNotEmpty()) { "CompositeProjector requires at least one entry" }
    }

    override suspend fun project(events: List<ProjectedEvent>) {
        val byContext = events.groupBy { it.contextId }
        for ((contextId, deliveries) in byContext) {
            val entry =
                entries.firstOrNull { it.projector.definition.contextId == contextId }
                    ?: continue
            entry.projector.project(deliveries)
        }
    }

    override suspend fun replay() {
        runEntries(rebuild = false)
    }

    override suspend fun rebuild() {
        runEntries(rebuild = true)
    }

    override suspend fun liveSync() {
        coroutineScope {
            entries.map { entry ->
                async { entry.projector.liveSync() }
            }.awaitAll()
        }
    }

    private suspend fun runEntries(rebuild: Boolean) {
        when (policy) {
            ProjectorRunPolicy.PARALLEL -> {
                coroutineScope {
                    entries.map { entry ->
                        async {
                            if (rebuild) entry.projector.rebuild() else entry.projector.replay()
                        }
                    }.awaitAll()
                }
            }

            ProjectorRunPolicy.ORDERED -> {
                for (order in entries.map { it.order }.distinct().sorted()) {
                    val wave = entries.filter { it.order == order }
                    coroutineScope {
                        wave.map { entry ->
                            async {
                                if (rebuild) entry.projector.rebuild() else entry.projector.replay()
                            }
                        }.awaitAll()
                    }
                }
            }
        }
    }
}
