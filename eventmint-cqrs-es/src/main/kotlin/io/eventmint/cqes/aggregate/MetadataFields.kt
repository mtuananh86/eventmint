package io.eventmint.cqes.aggregate

internal object MetadataFields {
    const val CORRELATION_ID = "correlationId"
    const val CAUSATION_ID = "causationId"
    const val ACTOR_ID = "actorId"

    val RESERVED_KEYS: Set<String> = setOf(CORRELATION_ID, CAUSATION_ID, ACTOR_ID)
}
