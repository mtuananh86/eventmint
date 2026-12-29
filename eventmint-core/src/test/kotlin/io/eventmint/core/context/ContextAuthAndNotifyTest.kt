package io.eventmint.core.context

import io.eventmint.core.auth.AuthContext
import io.eventmint.core.auth.ForbiddenException
import io.eventmint.core.auth.UnauthorizedException
import io.eventmint.core.auth.requireAuthenticated
import io.eventmint.core.auth.requireRole
import io.eventmint.core.config.Config
import io.eventmint.core.config.ConfigKey
import io.eventmint.core.dispatch.CompositeEventHandler
import io.eventmint.core.dispatch.EventHandler
import io.eventmint.core.dispatch.NoopEventDispatcher
import io.eventmint.core.event.DispatchedEvent
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventType
import io.eventmint.core.event.NotificationTopic
import io.eventmint.core.types.ids.CausationId
import io.eventmint.core.types.ids.CorrelationId
import io.eventmint.core.types.ids.EventId
import io.eventmint.core.types.ids.Ids
import io.eventmint.core.types.ids.toEventId
import io.eventmint.core.util.withProps
import kotlinx.datetime.Instant
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Context identity, auth checks, notify channel names, and a few core helpers used by adapters.
 */
class ContextAuthAndNotifyTest {
    @Nested
    inner class Contexts {
        @Test
        fun `context definition keeps id name and typed config`() {
            val region = ConfigKey.ofString("region", "local")
            val definition = ContextId("orders").toDef("Orders").copy(
                config = Config.build { region to "eu" },
            )
            assertEquals("orders", definition.id.value)
            assertEquals("Orders", definition.name)
            assertEquals("eu", definition.config[region])
            assertEquals("orders", ContextId("orders").toDef().name)
        }

        @Test
        fun `blank context id or name is rejected`() {
            assertFailsWith<IllegalArgumentException> { ContextId(" ") }
            assertFailsWith<IllegalArgumentException> {
                ContextDefinition(ContextId("ok"), name = " ")
            }
        }
    }

    @Nested
    inner class Auth {
        @Test
        fun `requireAuthenticated and requireRole accept a matching principal`() {
            val auth = AuthContext("user-1", roles = setOf("order:write"), attributes = mapOf("tenant" to "t1"))
            assertEquals(auth, auth.requireAuthenticated())
            assertEquals(auth, auth.requireRole("order:write"))
            assertTrue(auth.hasRole("order:write"))
            assertEquals("t1", auth.attribute("tenant"))
            assertNull(auth.attribute("missing"))
            assertFalse(auth.hasRole("admin"))
        }

        @Test
        fun `missing auth or role fails with the matching auth error`() {
            assertFailsWith<UnauthorizedException> { null.requireAuthenticated() }
            assertFailsWith<UnauthorizedException> { (null as AuthContext?).requireRole("admin") }
            val auth = AuthContext("user-1")
            assertFailsWith<ForbiddenException> { auth.requireRole("admin") }
        }
    }

    @Nested
    inner class NotifyAndIds {
        @Test
        fun `notification topic accepts a SQL identifier and rejects others`() {
            assertEquals("order_events", NotificationTopic("order_events").channel)
            assertFailsWith<IllegalArgumentException> { NotificationTopic("order-events") }
            assertFailsWith<IllegalArgumentException> { NotificationTopic("1bad") }
        }

        @Test
        fun `ids normalize and wrap string identifiers`() {
            assertEquals("abc", Ids.normalize("  abc  "))
            assertFailsWith<IllegalArgumentException> { Ids.normalize("  ") }
            val eventId = EventId.randomId()
            assertEquals(eventId, eventId.toEventId())
            assertEquals("ext", CorrelationId("ext").toEventId().value)
            assertTrue(CausationId.randomId().value.isNotBlank())
        }
    }

    @Nested
    inner class DispatchAndProps {
        @Test
        fun `composite handler routes by event type and ignores unmatched children`() {
            val seen = mutableListOf<String>()
            val placed = handler(Placed.TYPE) { seen += "placed" }
            val cancelled = handler(Cancelled.TYPE) { seen += "cancelled" }
            val composite = CompositeEventHandler(placed, cancelled)

            composite.handle(DispatchedEvent(Placed()))
            composite.handle(DispatchedEvent(Cancelled()))
            assertEquals(listOf("placed", "cancelled"), seen)
            assertEquals(setOf(Placed.TYPE, Cancelled.TYPE), composite.handledEventTypes)
        }

        @Test
        fun `noop dispatcher and structured props do not throw`() {
            NoopEventDispatcher.dispatch(
                listOf(DispatchedEvent(Placed())),
            )
            val text = "load failed".withProps("id" to "a-1", "n" to 2).toString()
            assertTrue(text.contains("id:a-1"))
            assertTrue("plain".withProps().toString().startsWith("plain|"))
        }
    }

    @EventType(Placed.TYPE)
    private class Placed(
        override val occurredAt: Instant = Instant.fromEpochMilliseconds(1),
    ) : Event {
        companion object {
            const val TYPE = "placed"
        }
    }

    @EventType(Cancelled.TYPE)
    private class Cancelled(
        override val occurredAt: Instant = Instant.fromEpochMilliseconds(2),
    ) : Event {
        companion object {
            const val TYPE = "cancelled"
        }
    }

    private fun handler(type: String, onHandle: () -> Unit) = object : EventHandler {
        override val handledEventTypes: Set<String> = setOf(type)

        override fun handle(delivery: DispatchedEvent) = onHandle()
    }
}
