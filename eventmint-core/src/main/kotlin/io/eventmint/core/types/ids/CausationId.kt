package io.eventmint.core.types.ids

import java.util.UUID

data class CausationId(
    override val value: String,
) : Identifier {
    constructor(uuid: UUID) : this(uuid.toString())

    companion object {
        /**
         * Generates a new, globally unique CausationId
         */
        fun randomId() = CausationId(UUID.randomUUID())
    }
}
