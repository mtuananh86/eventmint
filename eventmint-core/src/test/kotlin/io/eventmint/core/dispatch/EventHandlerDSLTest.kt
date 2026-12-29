package io.eventmint.core.dispatch

import io.eventmint.core.event.DispatchedEvent
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.EventType
import io.eventmint.core.event.MapEventMetadata
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import org.junit.jupiter.api.Nested
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * [buildEventHandler]: typed DSL that routes [DispatchedEvent] records
 * to per-event-class handler methods.
 *
 * Covers: registration, routing, delivery-access shape, duplicate detection, and integration with
 * [InMemoryEventDispatcher] via [EventSubscriber.subscribe].
 */
class EventHandlerDSLTest {
    @Nested
    inner class Registration {
        @Test
        fun `handledEventTypes contains all registered event types`() {
            val handler = buildEventHandler {
                handle(::onItemAdded)
                handle(::onItemRemoved)
            }

            assertEquals(setOf(ItemAdded.TYPE, ItemRemoved.TYPE), handler.handledEventTypes)
        }

        @Test
        fun `duplicate handler for same event class throws immediately`() {
            assertFailsWith<IllegalStateException> {
                buildEventHandler {
                    handle(::onItemAdded)
                    handle(::onItemAdded)
                }
            }
        }

        @Test
        fun `event class without @EventType annotation throws immediately`() {
            assertFailsWith<Exception> {
                buildEventHandler {
                    handle<NoAnnotationEvent> { }
                }
            }
        }
    }

    @Nested
    inner class Routing {
        @Test
        fun `delivery is routed to the correct handler by event class`() {
            val seen = mutableListOf<String>()
            val handler = buildEventHandler {
                handle<ItemAdded> { e -> seen += "added:${e.name}" }
                handle<ItemRemoved> { e -> seen += "removed:${e.name}" }
            }

            handler.handle(DispatchedEvent(ItemAdded(Clock.System.now(), "apple")))
            handler.handle(DispatchedEvent(ItemRemoved(Clock.System.now(), "apple")))

            assertEquals(listOf("added:apple", "removed:apple"), seen)
        }

        @Test
        fun `delivery with unregistered event type is silently ignored`() {
            val count = AtomicInteger(0)
            val handler = buildEventHandler {
                handle<ItemAdded> { count.incrementAndGet() }
            }

            handler.handle(DispatchedEvent(ItemRemoved(Clock.System.now(), "x")))
            assertEquals(0, count.get())
        }
    }

    @Nested
    inner class DeliveryAccess {
        @Test
        fun `handler with (E, D) shape receives both event and full delivery`() {
            val metadataSeen = mutableListOf<EventMetadata>()
            val handler = buildEventHandler {
                handle<ItemAdded> { _, delivery -> metadataSeen += delivery.metadata }
            }

            val meta = MapEventMetadata(mapOf("source" to "test"))
            handler.handle(DispatchedEvent(ItemAdded(Clock.System.now(), "x"), meta))

            assertEquals(meta, metadataSeen.single())
        }
    }

    @Nested
    inner class DispatcherIntegration {
        @Test
        fun `handler built with DSL can be subscribed to InMemoryEventDispatcher`() {
            val seen = mutableListOf<String>()
            val dispatcher = buildLiveDispatcher()

            val sub = dispatcher.subscribe(
                buildEventHandler {
                    handle<ItemAdded> { e -> seen += e.name }
                    handle<ItemRemoved> { e -> seen += "gone:${e.name}" }
                },
            )

            dispatcher.dispatch(listOf(DispatchedEvent(ItemAdded(Clock.System.now(), "cherry"))))
            dispatcher.dispatch(listOf(DispatchedEvent(ItemRemoved(Clock.System.now(), "cherry"))))

            assertEquals(listOf("cherry", "gone:cherry"), seen)
            sub.close()
        }

        @Test
        fun `handler only receives events matching its handledEventTypes after subscribe`() {
            val count = AtomicInteger(0)
            val dispatcher = buildLiveDispatcher()

            val sub = dispatcher.subscribe(
                buildEventHandler { handle<ItemAdded> { count.incrementAndGet() } },
            )

            dispatcher.dispatch(listOf(DispatchedEvent(ItemAdded(Clock.System.now(), "a"))))
            dispatcher.dispatch(listOf(DispatchedEvent(ItemRemoved(Clock.System.now(), "a"))))
            dispatcher.dispatch(listOf(DispatchedEvent(ItemAdded(Clock.System.now(), "b"))))

            assertEquals(2, count.get())
            sub.close()
        }

        @Test
        fun `after unsubscribe handler no longer receives dispatches`() {
            val count = AtomicInteger(0)
            val dispatcher = buildLiveDispatcher()

            val sub = dispatcher.subscribe(
                buildEventHandler { handle<ItemAdded> { count.incrementAndGet() } },
            )

            dispatcher.dispatch(listOf(DispatchedEvent(ItemAdded(Clock.System.now(), "a"))))
            sub.close()
            dispatcher.dispatch(listOf(DispatchedEvent(ItemAdded(Clock.System.now(), "b"))))

            assertEquals(1, count.get())
        }
    }

    private fun onItemAdded(e: ItemAdded) {}

    private fun onItemRemoved(e: ItemRemoved) {}
}

@EventType("item.added")
private data class ItemAdded(
    override val occurredAt: Instant,
    val name: String,
) : Event {
    companion object {
        const val TYPE = "item.added"
    }
}

@EventType("item.removed")
private data class ItemRemoved(
    override val occurredAt: Instant,
    val name: String,
) : Event {
    companion object {
        const val TYPE = "item.removed"
    }
}

private data class NoAnnotationEvent(
    override val occurredAt: Instant,
) : Event
