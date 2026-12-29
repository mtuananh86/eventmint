/**
 * [CounterEventCodec] for test persistence round-trips.
 */
package io.eventmint.cqes.testing.domain.counter

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.PersistedEvent
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.aggregate.AggregateEventCodec
import kotlinx.datetime.Instant
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonPrimitive

internal object CounterEventCodec : AggregateEventCodec<CounterEvent> {
    override fun encode(
        event: CounterEvent,
        contextId: ContextId,
        metadata: EventMetadata,
    ): EncodedEvent {
        val body = when (event) {
            is CounterCreated -> "C|${event.counterId.value}"
            is CounterIncremented -> "I|${event.delta}"
        }
        return EncodedEvent(
            contextId = contextId,
            id = EventId.randomId(),
            type = event::class.simpleName!!,
            occurredAt = event.occurredAt,
            payload = Json.encodeToString(JsonPrimitive.serializer(), JsonPrimitive(body)),
            metadata = "{}",
        )
    }

    override fun decode(record: PersistedEvent): CounterEvent =
        decodePayload(record.type, record.payload, record.occurredAt)

    private fun decodePayload(
        type: String,
        payload: String,
        occurredAt: Instant,
    ): CounterEvent {
        val text = Json.decodeFromString(JsonPrimitive.serializer(), payload).content
        val parts = text.split('|', limit = 2)
        return when (parts[0]) {
            "C" -> CounterCreated(counterId = CounterId(parts[1]), occurredAt = occurredAt)
            "I" -> CounterIncremented(delta = parts[1].toInt(), occurredAt = occurredAt)
            else -> error("Unknown counter payload: $text (type=$type)")
        }
    }
}
