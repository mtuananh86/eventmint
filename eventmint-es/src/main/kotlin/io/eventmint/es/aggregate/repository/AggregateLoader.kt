package io.eventmint.es.aggregate.repository

import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.Aggregate
import io.eventmint.es.aggregate.AggregateDefinition
import io.eventmint.es.aggregate.AggregateLoadStrategy

interface AggregateLoader {
    fun <AR : AggregateRoot, E : AggregateEvent> load(
        def: AggregateDefinition<AR, E>,
        id: AggregateId,
        loadStrategy: AggregateLoadStrategy = AggregateLoadStrategy.Full,
    ): Aggregate<AR, E>
}
