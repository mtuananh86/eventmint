package io.eventmint.core.audit

import io.eventmint.core.page.Page
import io.eventmint.core.page.pageFromLookahead
import io.eventmint.core.types.ids.AuditId
import java.util.UUID

internal class InMemoryAuditStore : AuditStore<AuditIdCursor, DefaultAuditQuery> {
    private val rows = mutableListOf<AuditRecord>()

    override fun write(audit: EncodedAudit) {
        rows +=
            AuditRecord(
                id = audit.id,
                type = audit.type,
                contextId = audit.contextId,
                occurredAt = audit.occurredAt,
                payload = audit.payload,
                metadata = audit.metadata,
            )
    }

    override fun load(id: AuditId): AuditRecord? = rows.firstOrNull { it.id == id }

    override fun loadPage(
        query: DefaultAuditQuery,
        after: AuditIdCursor?,
    ): Page<AuditRecord, AuditIdCursor> {
        val filtered =
            rows
                .asSequence()
                .filter { query.contextId == null || it.contextId == query.contextId }
                .filter { query.type == null || it.type == query.type }
                .sortedWith(compareBy { UUID.fromString(it.id.value) })
                .filter { after == null || AuditIdCursor(it.id) > after }
                .take(query.limit + 1)
                .toList()
        return pageFromLookahead(filtered, query.limit) { AuditIdCursor(it.id) }
    }
}
