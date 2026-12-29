package io.eventmint.core.page

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class PageTest {
    @Test
    fun `lookahead page keeps the extra row as the next cursor`() {
        val page = pageFromLookahead(listOf("a", "b", "c"), limit = 2) { it }
        assertEquals(listOf("a", "b"), page.items)
        assertEquals("b", page.nextCursor)
    }

    @Test
    fun `exhausted lookahead page has no next cursor`() {
        val page = pageFromLookahead(listOf("a"), limit = 2) { it }
        assertEquals(listOf("a"), page.items)
        assertNull(page.nextCursor)
    }

    @Test
    fun `limit must be greater than zero`() {
        assertFailsWith<IllegalArgumentException> {
            pageFromLookahead(listOf("a"), limit = 0) { it }
        }
    }
}
