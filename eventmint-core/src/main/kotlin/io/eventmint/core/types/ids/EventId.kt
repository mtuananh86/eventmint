package io.eventmint.core.types.ids

import java.util.UUID

data class EventId(
    override val value: String,
) : Identifier {
    constructor(uuid: UUID) : this(uuid.toString())

    companion object {
        /**
         * Generates a new, globally unique EventId
         */
        fun randomId() = EventId(UUID.randomUUID())
    }
}

/**
 *
 */
fun Identifier.toEventId(): EventId =
    if (this is EventId) {
        this
    } else {
        EventId(this.value)
    }
