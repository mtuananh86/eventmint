package io.eventmint.core.event.id

import io.eventmint.core.types.ids.EventId

/**
 * Event id generation policy.
 */
interface EventIdGenerator {
    fun newId(): EventId
}
