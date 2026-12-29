package io.eventmint.core.audit

import io.eventmint.core.context.ContextId
import io.eventmint.core.page.Page
import io.eventmint.core.types.ids.AuditId

/**
 * Filters for one [AuditStore.loadPage] call.
 *
 * [limit] must be greater than 0. Time columns are not page keys.
 * Adapter-specific filters belong on the store query type.
 */
interface AuditQuery {
    val limit: Int
}

/**
 * Default core audit query.
 *
 * Filters by context and type. Stream identity is not a core filter.
 */
data class DefaultAuditQuery(
    val contextId: ContextId? = null,
    val type: String? = null,
    override val limit: Int,
) : AuditQuery {
    init {
        require(limit > 0) { "limit must be greater than 0" }
    }
}

/** One audit page. [Page.items] are [AuditRecord] rows. */
typealias AuditPage<C> = Page<AuditRecord, C>

/**
 * Persistence for audit-only facts.
 *
 * Writes do not allocate an event-log position and do not change stream version.
 * Reads are paged. [C] is the store cursor family and [Q] is the query family.
 * [write] accepts the core [EncodedAudit]. Stream identity is not a write parameter.
 */
interface AuditStore<C : AuditCursor, Q : AuditQuery> {
    /**
     * Inserts one audit row.
     *
     * [audit] is the encoded fact. Adapter write columns belong on the store implementation.
     */
    fun write(audit: EncodedAudit)

    fun load(id: AuditId): AuditRecord?

    /**
     * Returns at most [AuditQuery.limit] rows strictly after [after].
     * `after = null` starts at the beginning of the query.
     */
    fun loadPage(
        query: Q,
        after: C? = null,
    ): Page<AuditRecord, C>
}
