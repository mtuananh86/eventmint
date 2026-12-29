package io.eventmint.eventlog.postgres

import io.eventmint.core.audit.AuditQuery
import io.eventmint.core.audit.EncodedAudit
import io.eventmint.core.context.ContextId

/**
 * One audit row to insert.
 *
 * [audit] is the core encoded fact. [streamId] is optional and names the aggregate the fact is about.
 * [createdBy] is who recorded the fact. Null when unknown.
 * Core [EncodedAudit] and [io.eventmint.core.audit.AuditStore.write] stay stream-unaware.
 */
data class PostgresNewAudit(
    val audit: EncodedAudit,
    val streamId: String? = null,
    val createdBy: String? = null,
)

/**
 * Maps a core encoded audit onto a Postgres write row.
 *
 * Extra write columns stay on [PostgresNewAudit]. They are not [EncodedAudit] fields
 * and they are not [io.eventmint.core.audit.AuditStore.write] parameters.
 */
fun EncodedAudit.toPostgresNewAudit(
    streamId: String? = null,
    createdBy: String? = null,
): PostgresNewAudit =
    PostgresNewAudit(
        audit = this,
        streamId = streamId,
        createdBy = createdBy,
    )

/**
 * Postgres filters for one audit page.
 *
 * [streamId] is an adapter filter. Core audit queries do not carry stream identity.
 */
data class PostgresAuditQuery(
    val contextId: ContextId? = null,
    val streamId: String? = null,
    val type: String? = null,
    override val limit: Int,
) : AuditQuery {
    init {
        require(limit > 0) { "limit must be greater than 0" }
    }
}
