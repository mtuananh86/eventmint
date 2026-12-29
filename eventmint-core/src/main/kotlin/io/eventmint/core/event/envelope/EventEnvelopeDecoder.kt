package io.eventmint.core.event.envelope

import io.eventmint.core.event.Event
import io.eventmint.core.event.PersistedEvent

/**
 * Decodes persisted envelope rows back into domain events.
 */
interface EventEnvelopeDecoder {
    fun decode(record: PersistedEvent): Event
}
