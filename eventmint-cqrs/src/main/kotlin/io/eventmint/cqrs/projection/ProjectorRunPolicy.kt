package io.eventmint.cqrs.projection

/**
 * How a [BindingProjector] or [CompositeProjector] runs its parts.
 *
 * A [SingleSourceProjector] has no policy, because it has one engine.
 *
 * [PARALLEL] runs every part at once. [ProjectorSourceBinding.order] and [ProjectorEntry.order] are ignored.
 *
 * [ORDERED] catch-up:
 * - Parts with the same order catch up together.
 * - A higher order starts only after every part in the lower order has finished catch-up.
 * - Foreign-then-primary: every [ProjectionRole.FOREIGN] part at order 0, every [ProjectionRole.PRIMARY] part at order 1.
 *
 * [RunnableProjector.replay] and [RunnableProjector.rebuild] stop after catch-up.
 * Call [RunnableProjector.liveSync] afterwards to follow every part together.
 */
enum class ProjectorRunPolicy {
    /** Every binding or entry runs at once. Order is ignored. */
    PARALLEL,

    /**
     * Same [ProjectorSourceBinding.order] or [ProjectorEntry.order] catches up together.
     * A higher order waits for the lower one.
     */
    ORDERED,
}
