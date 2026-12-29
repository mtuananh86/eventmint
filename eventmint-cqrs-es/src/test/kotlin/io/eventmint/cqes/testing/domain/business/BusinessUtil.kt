/**
 * Cross-cutting test utilities: [BusinessNamePolicy] and [BusinessEventCodec].
 */
package io.eventmint.cqes.testing.domain.business

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EncodedEvent
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.PersistedEvent
import io.eventmint.core.types.ids.EventId
import io.eventmint.domain.aggregate.AggregateEventCodec
import kotlinx.datetime.Instant
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive

internal fun interface BusinessNamePolicy {
    fun validate(name: String)
}

internal object NonBlankBusinessNamePolicy : BusinessNamePolicy {
    override fun validate(name: String) {
        require(name.isNotBlank()) { "Business name is required" }
    }
}

internal object BusinessEventCodec : AggregateEventCodec<BusinessEvent> {
    override fun encode(
        event: BusinessEvent,
        contextId: ContextId,
        metadata: EventMetadata,
    ): EncodedEvent {
        val body = when (event) {
            is BusinessCreated -> "C|${event.businessId.value}|${event.name}"
            is BusinessRenamed -> "R|${event.name}"
            is BusinessBioUpdated -> "B|${event.bio}"
            is BusinessLogoUpdated -> "L|${event.logoImageId ?: ""}"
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

    override fun decode(record: PersistedEvent): BusinessEvent =
        decodeText(record.payload, record.occurredAt)

    private fun decodeText(payload: String, occurredAt: Instant): BusinessEvent {
        val text = Json.decodeFromString(JsonPrimitive.serializer(), payload).content
        val parts = text.split('|')
        return when (parts[0]) {
            "C" -> BusinessCreated(
                businessId = BusinessId(parts[1]),
                name = parts[2],
                occurredAt = occurredAt,
            )

            "R" -> BusinessRenamed(name = parts[1], occurredAt = occurredAt)

            "B" -> BusinessBioUpdated(bio = parts[1], occurredAt = occurredAt)

            "L" -> BusinessLogoUpdated(
                logoImageId = parts.getOrNull(1)?.takeIf { it.isNotEmpty() },
                occurredAt = occurredAt,
            )

            else -> error("Unknown business payload: $text")
        }
    }
}
