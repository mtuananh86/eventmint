package io.eventmint.core.types.ids

import java.util.UUID

/** Identity of one stored audit fact. */
data class AuditId(
    override val value: String,
) : Identifier {
    constructor(uuid: UUID) : this(uuid.toString())

    companion object {
        fun randomId() = AuditId(UUID.randomUUID())
    }
}

fun Identifier.toAuditId(): AuditId =
    if (this is AuditId) {
        this
    } else {
        AuditId(this.value)
    }
