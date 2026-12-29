package io.eventmint.cqrs.projection

import io.eventmint.core.event.ProjectedEvent
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope

/**
 * One [Projector] fed by several logs.
 *
 * [project] forwards every batch to [projector].
 * [replay], [rebuild], and [liveSync] start each binding's engine according to [policy].
 *
 * [ProjectorRunPolicy.ORDERED] catch-up:
 * - Bindings with the same [ProjectorSourceBinding.order] catch up together.
 * - A higher order starts only after every binding in the lower order has finished catch-up.
 *
 * [replay] and [rebuild] stop after catch-up. Call [liveSync] afterwards to follow every binding together.
 * [ProjectorRunPolicy.PARALLEL] ignores [ProjectorSourceBinding.order].
 */
class BindingProjector(
    private val projector: Projector,
    private val bindings: List<ProjectorSourceBinding>,
    private val policy: ProjectorRunPolicy = ProjectorRunPolicy.PARALLEL,
) : RunnableProjector {
    init {
        require(bindings.isNotEmpty()) { "BindingProjector requires at least one binding" }
    }

    override val definition: ProjectorDefinition
        get() = projector.definition

    override suspend fun project(events: List<ProjectedEvent>) {
        projector.project(events)
    }

    override suspend fun replay() {
        runCatchUp(rebuild = false)
    }

    override suspend fun rebuild() {
        runCatchUp(rebuild = true)
    }

    override suspend fun liveSync() {
        coroutineScope {
            bindings.map { binding ->
                async { binding.engine.liveSync() }
            }.awaitAll()
        }
    }

    private suspend fun runCatchUp(rebuild: Boolean) {
        when (policy) {
            ProjectorRunPolicy.PARALLEL -> {
                coroutineScope {
                    bindings.map { binding ->
                        async {
                            if (rebuild) binding.engine.rebuild() else binding.engine.replay()
                        }
                    }.awaitAll()
                }
            }

            ProjectorRunPolicy.ORDERED -> {
                for (order in bindings.map { it.order }.distinct().sorted()) {
                    val wave = bindings.filter { it.order == order }
                    coroutineScope {
                        wave.map { binding ->
                            async {
                                if (rebuild) binding.engine.rebuild() else binding.engine.replay()
                            }
                        }.awaitAll()
                    }
                }
            }
        }
    }
}
