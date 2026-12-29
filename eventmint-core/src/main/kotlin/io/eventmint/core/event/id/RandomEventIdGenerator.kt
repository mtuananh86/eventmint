package io.eventmint.core.event.id

import io.eventmint.core.types.ids.EventId

/**
 * Default random [EventIdGenerator].
 */
class RandomEventIdGenerator : EventIdGenerator {
    override fun newId(): EventId = EventId.randomId()
}
