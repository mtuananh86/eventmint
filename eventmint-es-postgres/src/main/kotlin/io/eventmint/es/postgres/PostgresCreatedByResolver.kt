package io.eventmint.es.postgres

import io.eventmint.core.event.EncodedEvent

/**
 * Supplies `events.created_by` for one encoded event.
 *
 * The shared Postgres schema stores a nullable `uuid` creator. [io.eventmint.es.event.repository.EventStore]
 * does not carry that value, so the adapter asks this resolver.
 */
fun interface PostgresCreatedByResolver {
    /**
     * @param event Encoded event about to be inserted.
     * @return Creator id stored in `events.created_by`, or null when the writer does not record a creator.
     */
    fun createdBy(event: EncodedEvent): String?

    companion object {
        /** Uses [createdBy] for every event. */
        fun constant(createdBy: String?): PostgresCreatedByResolver =
            PostgresCreatedByResolver { createdBy }

        /** Leaves `events.created_by` null. */
        fun none(): PostgresCreatedByResolver = PostgresCreatedByResolver { null }
    }
}
