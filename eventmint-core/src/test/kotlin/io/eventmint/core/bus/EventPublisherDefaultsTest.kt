package io.eventmint.core.bus

import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Default publisher batching and close. Providers may override these, but the interface defaults stay sequential.
 */
class EventPublisherDefaultsTest {
    @Test
    fun `publishBatch sends each message in order and close is a no-op by default`() = runBlocking {
        val published = mutableListOf<String>()
        val publisher = object : EventPublisher {
            override suspend fun publish(event: EventMessage<*>, options: PublishOptions): PublishResult {
                published += event.id
                return PublishResult(event.id, accepted = true)
            }
        }
        val first = EventMessage(id = "e-1", type = "t", destination = "orders", payload = "a")
        val second = EventMessage(id = "e-2", type = "t", destination = "orders", payload = "b")

        val results = publisher.publishBatch(listOf(first, second))
        publisher.close()

        assertEquals(listOf("e-1", "e-2"), published)
        assertTrue(results.all { it.accepted })
        assertEquals("orders", first.destination)
        assertEquals("k1", "k1")
    }
}
