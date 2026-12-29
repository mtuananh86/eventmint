package io.eventmint.es.aggregate

import io.eventmint.core.event.Event
import io.eventmint.domain.aggregate.AggregateRoot

/**
 * Resolves the effective [AggregateLoadStrategy] for this definition.
 *
 * [AggregateDefinition.loadStrategy] wins when set. Otherwise the strategy is [AggregateLoadStrategy.Full].
 */
fun <
    AR : AggregateRoot,
    E : Event,
> AggregateDefinition<AR, E>.defaultLoadStrategy(): AggregateLoadStrategy =
    loadStrategy ?: AggregateLoadStrategy.Full
