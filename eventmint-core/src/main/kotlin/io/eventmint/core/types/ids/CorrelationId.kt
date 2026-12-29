package io.eventmint.core.types.ids

import java.util.UUID

data class CorrelationId(
    override val value: String,
) : Identifier {
    constructor(uuid: UUID) : this(uuid.toString())

    companion object {
        /**
         * Generates a new, globally unique CorrelationId
         */
        fun randomId() = CorrelationId(UUID.randomUUID())
    }
}
