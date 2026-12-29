package io.eventmint.domain.aggregate

import io.eventmint.core.types.ids.Identifier

/**
 * Marker for a decision scope whose [root] is the stored current state.
 *
 * Extends [BaseAggregateScope] and adds no operations. The root is not rebuilt from an event log.
 * Extensions declared on [BaseAggregateScope] apply to this type.
 */
interface StateAggregateScope<
    AR : AggregateRoot,
    ID : Identifier,
> : BaseAggregateScope<AR, ID>
