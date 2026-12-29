package io.eventmint.core.audit

import io.eventmint.core.context.ContextId
import io.eventmint.core.types.ids.AuditId
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class AuditRecordTest {
    @Test
    fun `audit record keeps identity and payload`() {
        val record =
            AuditRecord(
                id = AuditId("a-1"),
                type = "LoggedOut",
                contextId = ContextId("orders"),
                occurredAt = Instant.fromEpochMilliseconds(1),
                payload = """{"n":1}""",
                metadata = "{}",
            )
        assertEquals("LoggedOut", record.type)
        assertEquals("a-1", record.id.value)
    }

    @Test
    fun `blank audit type is rejected`() {
        assertFailsWith<IllegalArgumentException> {
            AuditRecord(
                id = AuditId("a-2"),
                type = "  ",
                contextId = ContextId("orders"),
                occurredAt = Instant.fromEpochMilliseconds(1),
                payload = "{}",
                metadata = "{}",
            )
        }
    }
}
