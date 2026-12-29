package io.eventmint.cqrs.command

import io.eventmint.core.auth.AuthContext
import io.eventmint.core.auth.UnauthorizedException
import io.eventmint.core.metadata.MetadataKey
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class CommandContextTest {
    @Test
    fun `command context stores typed metadata and requires auth`() {
        val key = MetadataKey.ofString("trace")
        val ctx = CommandContext(auth = AuthContext("user-1"))
        ctx[key] = "abc"
        assertEquals("abc", ctx[key])
        assertEquals("user-1", ctx.requireAuth().principalId)
        assertFailsWith<UnauthorizedException> {
            CommandContext().requireAuth()
        }
    }

    @Test
    fun `missing metadata key returns null`() {
        val key = MetadataKey.ofString("trace")
        assertNull(CommandContext()[key])
    }
}
