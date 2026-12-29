package io.eventmint.core.audit

import io.eventmint.core.context.ContextId
import io.eventmint.core.types.ids.AuditId
import kotlinx.datetime.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class AuditStoreTest {
    private val context = ContextId("00000000-0000-0000-0000-0000000000aa")

    @Test
    fun `load page starts at the first row and stops when exhausted`() {
        val store = InMemoryAuditStore()
        val first = audit(id = "00000000-0000-0000-0000-000000000001", type = "A")
        val second = audit(id = "00000000-0000-0000-0000-000000000002", type = "B")
        val third = audit(id = "00000000-0000-0000-0000-000000000003", type = "C")
        store.write(second)
        store.write(third)
        store.write(first)

        val page1 = store.loadPage(DefaultAuditQuery(limit = 2))
        assertEquals(listOf(first.id, second.id), page1.items.map { it.id })
        val page2 = store.loadPage(DefaultAuditQuery(limit = 2), after = page1.nextCursor)
        assertEquals(listOf(third.id), page2.items.map { it.id })
        assertNull(page2.nextCursor)
    }

    @Test
    fun `load returns the stored record`() {
        val store = InMemoryAuditStore()
        val encoded = audit(id = "00000000-0000-0000-0000-000000000004", type = "LoggedOut")
        store.write(encoded)
        val loaded = store.load(encoded.id)
        assertEquals(encoded.type, loaded?.type)
        assertEquals("""{"n":9}""", loaded?.payload)
    }

    @Test
    fun `limit must be greater than zero`() {
        assertFailsWith<IllegalArgumentException> {
            DefaultAuditQuery(limit = 0)
        }
    }

    @Test
    fun `blank encoded audit type is rejected`() {
        assertFailsWith<IllegalArgumentException> {
            audit(id = "00000000-0000-0000-0000-000000000005", type = " ")
        }
    }

    private fun audit(
        id: String,
        type: String,
    ): EncodedAudit =
        EncodedAudit(
            contextId = context,
            id = AuditId(id),
            type = type,
            occurredAt = Instant.fromEpochMilliseconds(1),
            payload = """{"n":9}""",
            metadata = "{}",
        )
}
