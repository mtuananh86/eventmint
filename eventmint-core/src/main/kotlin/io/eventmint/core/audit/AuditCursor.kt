package io.eventmint.core.audit

import io.eventmint.core.types.ids.AuditId
import java.util.UUID

/**
 * Store-owned page token for [AuditStore] reads.
 *
 * This is not an event-log position. Each store implementation owns one cursor family.
 */
interface AuditCursor : Comparable<AuditCursor>

/** Default cursor family: the last returned [AuditId]. Page order follows UUID identity. */
data class AuditIdCursor(
    val auditId: AuditId,
) : AuditCursor {
    override fun compareTo(other: AuditCursor): Int {
        val typed =
            other as? AuditIdCursor
                ?: throw UnsupportedAuditCursorException(
                    "Cannot compare AuditIdCursor with ${other::class.qualifiedName}",
                )
        return UUID.fromString(auditId.value).compareTo(UUID.fromString(typed.auditId.value))
    }
}

/** Encodes and decodes audit page cursors. */
interface AuditCursorCodec {
    fun encode(cursor: AuditCursor): String

    fun decode(encoded: String): AuditCursor
}

/** Codec for the default [AuditIdCursor] family. */
class AuditIdCursorCodec : AuditCursorCodec {
    override fun encode(cursor: AuditCursor): String {
        val typed =
            cursor as? AuditIdCursor
                ?: throw UnsupportedAuditCursorException(
                    "AuditIdCursorCodec supports AuditIdCursor but received ${cursor::class.qualifiedName}",
                )
        return typed.auditId.value
    }

    override fun decode(encoded: String): AuditCursor = AuditIdCursor(AuditId(encoded))
}

class UnsupportedAuditCursorException(
    message: String,
) : RuntimeException(message)
