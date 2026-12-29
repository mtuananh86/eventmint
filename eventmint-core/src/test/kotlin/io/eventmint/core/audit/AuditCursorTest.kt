package io.eventmint.core.audit

import io.eventmint.core.types.ids.AuditId
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class AuditCursorTest {
    @Test
    fun `audit id cursor codec round trips`() {
        val cursor = AuditIdCursor(AuditId("00000000-0000-0000-0000-000000000002"))
        val codec = AuditIdCursorCodec()
        assertEquals(cursor, codec.decode(codec.encode(cursor)))
    }

    @Test
    fun `audit id cursors compare by uuid identity`() {
        val first = AuditIdCursor(AuditId("00000000-0000-0000-0000-000000000001"))
        val second = AuditIdCursor(AuditId("00000000-0000-0000-0000-000000000002"))
        assertTrue(first < second)
    }
}
