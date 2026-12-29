package io.eventmint.eventlog.postgres

import io.eventmint.core.audit.AuditIdCursor
import io.eventmint.core.audit.AuditRecord
import io.eventmint.core.audit.AuditStore
import io.eventmint.core.audit.EncodedAudit
import io.eventmint.core.context.ContextId
import io.eventmint.core.page.Page
import io.eventmint.core.page.pageFromLookahead
import io.eventmint.core.types.ids.AuditId
import kotlinx.datetime.Instant
import java.sql.PreparedStatement
import java.sql.ResultSet
import javax.sql.DataSource

/**
 * Postgres [AuditStore] over `audits`.
 *
 * Audit rows are not events. They have no log position, they do not change `streams.version`,
 * and projectors never read them. Pages use [AuditIdCursor]: exclusive `audit_id` order.
 * Timestamp columns are stored and not used as page keys.
 *
 * [write] with [EncodedAudit] stores the core fact and leaves stream and creator null.
 * [write] with [PostgresNewAudit] stores those adapter columns. Page filters live on [PostgresAuditQuery].
 * [payload] and [AuditRecord.metadata] are JSON text stored as `jsonb`.
 */
class PostgresAuditStore(
    private val dataSource: DataSource,
) : AuditStore<AuditIdCursor, PostgresAuditQuery> {
    /**
     * Inserts the core encoded audit without a stream or creator.
     *
     * Use [write] with [PostgresNewAudit] when those columns are known.
     */
    override fun write(audit: EncodedAudit) {
        write(audit.toPostgresNewAudit())
    }

    /** Inserts one Postgres audit row, including optional stream and creator columns. */
    fun write(row: PostgresNewAudit) {
        val audit = row.audit
        dataSource.connection.use { connection ->
            connection.prepareStatement(PostgresEventSql.INSERT_AUDIT).use { statement ->
                statement.setUuid(1, audit.id.value)
                statement.setUuid(2, audit.contextId.value)
                statement.setString(3, audit.type)
                statement.setUtcTimestamp(4, audit.occurredAt.toJavaInstant())
                statement.setJsonb(5, audit.payload)
                statement.setJsonb(6, audit.metadata)
                statement.setUuidOrNull(7, row.streamId)
                statement.setUuidOrNull(8, row.createdBy)
                statement.executeUpdate()
            }
        }
    }

    override fun load(id: AuditId): AuditRecord? {
        dataSource.connection.use { connection ->
            connection.prepareStatement(PostgresEventSql.SELECT_AUDIT).use { statement ->
                statement.setUuid(1, id.value)
                statement.executeQuery().use { rows ->
                    return if (rows.next()) rows.toAuditRecord() else null
                }
            }
        }
    }

    override fun loadPage(
        query: PostgresAuditQuery,
        after: AuditIdCursor?,
    ): Page<AuditRecord, AuditIdCursor> {
        val sql = StringBuilder(PostgresEventSql.SELECT_AUDIT_PAGE_PREFIX)
        val binders = mutableListOf<(PreparedStatement, Int) -> Unit>()
        query.contextId?.let { contextId ->
            sql.append(" AND context_id = ?")
            binders += { statement, index -> statement.setUuid(index, contextId.value) }
        }
        query.streamId?.let { streamId ->
            sql.append(" AND stream_id = ?")
            binders += { statement, index -> statement.setUuid(index, streamId) }
        }
        query.type?.let { type ->
            sql.append(" AND type = ?")
            binders += { statement, index -> statement.setString(index, type) }
        }
        after?.let { cursor ->
            sql.append(" AND audit_id > ?")
            binders += { statement, index -> statement.setUuid(index, cursor.auditId.value) }
        }
        sql.append(" ORDER BY audit_id LIMIT ?")

        dataSource.connection.use { connection ->
            connection.prepareStatement(sql.toString()).use { statement ->
                var index = 1
                for (binder in binders) {
                    binder(statement, index)
                    index += 1
                }
                statement.setInt(index, query.limit + 1)
                statement.executeQuery().use { rows ->
                    val records = mutableListOf<AuditRecord>()
                    while (rows.next()) {
                        records += rows.toAuditRecord()
                    }
                    return pageFromLookahead(records, query.limit) { AuditIdCursor(it.id) }
                }
            }
        }
    }

    private fun ResultSet.toAuditRecord(): AuditRecord =
        AuditRecord(
            id = AuditId(getUuid("audit_id")),
            type = getString("type"),
            contextId = ContextId(getUuid("context_id")),
            occurredAt = getKotlinInstant("occurred_at"),
            payload = getJsonb("payload"),
            metadata = getJsonb("metadata"),
        )
}

private fun Instant.toJavaInstant(): java.time.Instant =
    java.time.Instant.ofEpochSecond(epochSeconds, nanosecondsOfSecond.toLong())
