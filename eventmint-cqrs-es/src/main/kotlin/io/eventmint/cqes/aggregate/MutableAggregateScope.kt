package io.eventmint.cqes.aggregate

import io.eventmint.core.types.ids.Identifier
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot

/**
 * Buffered aggregate scope used by [io.eventmint.cqes.handler.AggregateHandler.create] and
 * [io.eventmint.cqes.handler.AggregateHandler.update].
 *
 * Multiple [emit] calls may participate in one block, and [root] evolves as events are folded
 * in memory. Persistence happens when the block returns.
 *
 * One instance is confined to one execution flow. Concurrent [emit] calls are unsupported.
 */
interface MutableAggregateScope<
    AR : AggregateRoot,
    E : AggregateEvent,
    ID : Identifier,
> :
    AggregateScope<AR, E, ID> {
    /**
     * Root snapshot when the scope opened (before any [emit]). Always `null` in create mode.
     */
    val originalRoot: AR?

    /**
     * Whether this scope instance has staged work.
     */
    val hasChanges: Boolean
}
