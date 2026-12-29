package io.eventmint.cqrs.projection

/**
 * Label on a [ProjectorSourceBinding] or [ProjectorEntry].
 *
 * [BindingProjector] and [CompositeProjector] apply [ProjectorRunPolicy] and
 * [ProjectorSourceBinding.order] or [ProjectorEntry.order].
 * To catch up every foreign log first, in parallel, and the primary log after that, assign order 0 to each
 * [FOREIGN] and order 1 to each [PRIMARY], with [ProjectorRunPolicy.ORDERED].
 * Live sync then runs every part together.
 */
enum class ProjectionRole {
    /** Home log or entry for this read model. */
    PRIMARY,

    /** Log or entry copied from elsewhere. */
    FOREIGN,
}
