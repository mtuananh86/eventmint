package io.eventmint.core.bus

import io.eventmint.core.bus.spi.TestExampleKeys
import io.eventmint.core.bus.spi.TestInMemoryEventBusProvider
import io.eventmint.core.config.Config
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import kotlin.test.assertTrue

/**
 * Explicit bus construction: applications create the bus themselves and validate startup config first.
 */
@DisplayName("Event bus construction contracts")
class EventBusFactoryContractTest {
    @Test
    fun `creating a bus succeeds with a valid definition`() {
        val bus = TestInMemoryEventBusProvider().create(validTestDefinition())
        runBlocking { bus.publish(sampleStringEvent()) }
        bus.close()
    }

    @Test
    fun `validation rejects a non-positive port`() {
        val provider = TestInMemoryEventBusProvider()
        val bad =
            EventBusDefinition(
                type = "test-in-memory",
                config =
                    Config.build {
                        TestExampleKeys.HOST to "localhost"
                        TestExampleKeys.PORT to -1
                    },
                codec = StringUtf8TestCodec(),
            )
        val result = provider.validate(bad)
        assertTrue(!result.valid)
    }
}

private fun validTestDefinition(): EventBusDefinition =
    EventBusDefinition(
        type = "test-in-memory",
        config =
            Config.build {
                TestExampleKeys.HOST to "localhost"
                TestExampleKeys.PORT to 9092
            },
        codec = StringUtf8TestCodec(),
    )

private fun sampleStringEvent(): EventMessage<String> =
    EventMessage(
        type = "business.created",
        destination = "business-events",
        payload = "Coffee House",
    )
